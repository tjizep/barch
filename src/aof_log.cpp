//
// Created by barch on 16-09-2026.
//
#include <set>
#include "aof_log.h"
#include "lzr_log.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <thread>
#include <random>
#include <stdexcept>

namespace barch::aof {

    namespace {
        // a checkpoint's mark travels as its value, eight bytes little endian.
        // one from before TODO 452 has no value and meant "everything before
        // me", which is the sequence just under its own
        std::string encode_covers(uint64_t covers) {
            std::string v(8, '\0');
            for (int i = 0; i < 8; ++i) v[i] = (char) (uint8_t) (covers >> (8 * i));
            return v;
        }
        // the log's identity travels as a checkpoint's key, the same way - TODO 520.
        // A checkpoint from before that has no key
        std::string encode_ident(uint64_t id) {
            return encode_covers(id);
        }
        uint64_t ident_of(const record& r) {
            if (r.key.size() != 8)
                return 0;
            uint64_t c = 0;
            for (int i = 0; i < 8; ++i) c |= (uint64_t) (uint8_t) r.key[i] << (8 * i);
            return c;
        }
        uint64_t covers_of(const record& r) {
            if (r.value.size() != 8)
                return r.sequence ? r.sequence - 1 : 0;
            uint64_t c = 0;
            for (int i = 0; i < 8; ++i) c |= (uint64_t) (uint8_t) r.value[i] << (8 * i);
            return c;
        }
    }

    log::log(const std::string& path, sync_policy sync)
        : queue(std::make_unique<queue_file>(path, sync)) {
        barch::lock_guard lock(mut);    // nothing else has it yet; the analysis wants it held
        // carry on from the highest sequence already in the file. a log whose
        // tail is torn stops the scan, so the sequence continues from the last
        // record that verified rather than from a number read out of rubbish
        const auto s = scan_locked();
        sequence = s.highest_sequence + 1;
        last_added = s.highest_sequence;
        covered = s.found ? s.covers : 0;
        ident = s.ident;
        /*
         * A record that doesn't verify is cut off here, with everything after
         * it - TODO 466. Left in place, it's where every walk of the file stops,
         * so the writes appended after it would never be replayed and the
         * checkpoints after it never seen, which means never trimmed either.
         * What's after it can't be trusted anyway; the replay was already
         * stopping there.
         */
        if (s.stopped_early && s.why == decoded::unknown_type) {
            /*
             * Not torn: a whole record from a newer build - TODO 478. Cutting it
             * would destroy it and everything after it, and appending behind it
             * would hide what's appended, so this log isn't used at all. The
             * space runs without one and says so; the file is left for the build
             * that wrote it.
             */
            throw std::runtime_error("the change log " + queue->name() + " holds a record type"
                                     " this build doesn't know, written by a newer barch -"
                                     " leaving it as it is and not logging this space");
        }
        if (s.stopped_early) {
            opened.stopped_early = true;
            opened.why = s.why;
            opened.at_sequence = s.highest_sequence;
            opened.records = queue->size() - s.count;
            queue->truncate(s.count);
            queue->sync();                  // before anything lands behind it
        }
        // which shards have records in the file, for checkpoint_saved - TODO 484.
        // Only what verified is left by now
        queue->for_each([&](const uint8_t* data, uint32_t size) BARCH_REQUIRES(mut) {
            record r;
            if (decode(data, size, r) != decoded::ok)
                return false;
            note_locked(r);
            return true;
        });
    }

    log::~log() = default;

    thread_local log::reservation* log::active = nullptr;

    log::reservation::reservation(log& owner, uint64_t bytes) : owner(owner) {
        barch::lock_guard lock(owner.mut);
        owner.not_replaying_locked("room reserved");
        owner.queue->reserve(bytes);    // throws holding nothing
        remaining = bytes;
        previous = active;
        active = this;
    }

    log::reservation::~reservation() {
        barch::lock_guard lock(owner.mut);
        owner.queue->release(remaining);
        active = previous;
    }

    void log::not_replaying_locked(const char* what) const {
        if (replaying)
            throw std::logic_error(std::string("the change log ") + queue->name() + " had " + what
                                   + " while it was being replayed");
    }

    uint64_t log::append_locked(record& r) {
        not_replaying_locked("a record appended");
        // taken before the add, so an add that throws leaves a gap rather than
        // handing this number to the next record too - TODO 499
        r.sequence = sequence++;
        std::vector<uint8_t> buffer;
        encode(r, buffer);
        // an append on the thread holding room here draws on it; any other has
        // to leave that room free - TODO 471
        reservation* mine = nullptr;
        for (reservation* at = active; at && !mine; at = at->previous) {
            if (&at->owner == this)
                mine = at;
        }
        const uint64_t from_mine = mine
            ? std::min<uint64_t>(mine->remaining, queue_file::element_header_length + buffer.size())
            : 0;
        queue->add(buffer, from_mine);
        if (mine)
            mine->remaining -= from_mine;
        note_locked(r);
        last_added = r.sequence;
        if (queue->broken() && !said_broken) {
            // this record's own sync failed. It's in the file, like every other
            // since the last sync, so it stands; the next append is refused
            said_broken = true;
            barch::err({"the change log", queue->name(), "can't be synced -", queue->why_broken(),
                        "- so writes since its last good sync may not be on disk, and"
                        " every write from now on is refused until a SAVE covers"
                        " everything in it"});
        }
        return r.sequence;
    }

    void log::note_locked(const record& r) {
        if (is_tx_commit(r)) {
            // A tx commit marker has no shard or shard_count of its own; recording
            // shard_count=0 in last_by_count permanently blocked checkpoint_saved() - TODO 1211.
            last_data = std::max(last_data, r.sequence);
            return;
        }
        switch (r.type) {
            case record_type::set:
            case record_type::erase:
                if (r.shard >= last_by_shard.size())
                    last_by_shard.resize(r.shard + 1, 0);
                last_by_shard[r.shard] = std::max(last_by_shard[r.shard], r.sequence);
                break;
            case record_type::clear:
                last_clear = std::max(last_clear, r.sequence);
                break;
            default:
                return;             // a checkpoint isn't a write
        }
        last_data = std::max(last_data, r.sequence);
        auto& at = last_by_count[r.shard_count];
        at = std::max(at, r.sequence);
    }

    namespace {
        thread_local uint32_t tagged = 0;
    }
    log::tx_tag::tx_tag(uint32_t tx) : previous(tagged) { tagged = tx; }
    log::tx_tag::~tx_tag() { tagged = previous; }

    uint64_t log::append_tx_commit(const std::string& space, const std::string& marker_key, uint32_t tx) {
        record r;
        r.type = record_type::erase;
        r.space = space;
        r.key = marker_key;
        r.value = std::string(tx_commit_value);
        r.tx = tx;
        // test knob, TODO 881: the sync a marker's own append makes fails, as EIO would
        static const bool fail_marker_sync = std::getenv("BARCH_TEST_AOF_FAIL_MARKER_SYNC") != nullptr;
        if (fail_marker_sync)
            queue_file::failing_syncs_for_test = 1;
        barch::lock_guard lock(mut);
        return append_locked(r);
    }

    uint64_t log::append_set(const std::string& space, const std::string& key,
                             const std::string& value, int64_t expiry_ms,
                             uint8_t options, uint32_t shard, uint32_t shard_count,
                             uint8_t routing) {
        record r;
        r.type = record_type::set;
        r.routing = routing;
        r.space = space;
        r.key = key;
        r.value = value;
        r.expiry_ms = expiry_ms;
        r.options = options;
        r.shard = shard;
        r.shard_count = shard_count;
        r.tx = tagged;
        barch::lock_guard lock(mut);
        return append_locked(r);
    }

    uint64_t log::append_erase(const std::string& space, const std::string& key,
                               uint32_t shard, uint32_t shard_count, uint8_t routing) {
        record r;
        r.type = record_type::erase;
        r.routing = routing;
        r.space = space;
        r.key = key;
        r.shard = shard;
        r.shard_count = shard_count;
        r.tx = tagged;
        barch::lock_guard lock(mut);
        return append_locked(r);
    }

    uint64_t log::append_clear(const std::string& space, uint32_t shard_count) {
        record r;
        r.type = record_type::clear;
        r.space = space;
        r.shard_count = shard_count;
        barch::lock_guard lock(mut);
        return append_locked(r);
    }

    uint64_t log::mark() const {
        barch::lock_guard lock(mut);
        return sequence - 1;
    }

    uint64_t log::checkpoint(const std::string& space, uint64_t covers) {
        barch::lock_guard lock(mut);
        return checkpoint_locked(space, covers);
    }

    uint64_t log::checkpoint_locked(const std::string& space, uint64_t covers) {
        not_replaying_locked("a checkpoint written");    // before the reset below
        record r;
        r.type = record_type::checkpoint;
        r.space = space;
        /*
         * It can't cover a write that hasn't been handed a sequence yet. And it
         * never covers less than the last one: the shard files only move forward,
         * so a SAVE that took its mark before a LOAD and finishes after it would
         * otherwise hand the replay the writes the LOAD threw away - TODO 479.
         * Keep `covered` unchanged until the checkpoint is written and synced - TODO 1213.
         */
        const uint64_t next_covered = std::max(covered, std::min(covers, sequence - 1));
        if (queue->broken()) {
            /*
             * The way back from a failed sync - TODO 499. Nothing in the file
             * can be trusted to be on disk, and nothing needs to be once the
             * shard files hold every write it has. Short of that it stays
             * broken: dropping records the shard files don't have would lose
             * them for sure rather than maybe.
             */
            if (next_covered < last_added)
                throw std::runtime_error("the change log " + queue->name() + " is broken ("
                                         + queue->why_broken() + ") and this save doesn't cover"
                                         " all of it, so it stays broken");
            queue->reset();
            said_broken = false;
            barch::log({"the change log", queue->name(), "was emptied after a save covered"
                        " everything in it, and takes writes again"});
        }
        r.value = encode_covers(next_covered);
        r.key = encode_ident(ident);
        const uint64_t at = append_locked(r);
        /*
         * Synced regardless of the durability setting. Every other record is a
         * write that can be lost; this one is a claim about every write before
         * it, so a checkpoint that did not reach the device would have a replay
         * skipping records that are still the only copy of themselves.
         */
        queue->sync();
        covered = next_covered;
        return at;
    }

    uint64_t log::checkpoint(const std::string& space) {
        return checkpoint(space, mark());
    }

    void log::ensure_identity(const std::string& space) {
        barch::lock_guard lock(mut);
        if (ident)
            return;
        while (ident == 0)
            ident = (uint64_t) std::random_device{}() << 32 | std::random_device{}();
        // covers what's covered already and no more, so it claims nothing new
        checkpoint_locked(space, covered);
    }

    void log::advance_past(uint64_t seq) {
        barch::lock_guard lock(mut);
        not_replaying_locked("its sequence moved");
        if (seq >= sequence)
            sequence = seq + 1;
    }

    bool log::checkpoint_saved(const std::string& space, const std::vector<uint64_t>& saved) {
        barch::lock_guard lock(mut);
        // the newest write, not the newest record: a checkpoint is a record
        // too, and covering it would write another one on every call
        uint64_t covers = last_data;
        for (const auto& [count, last] : last_by_count) {
            // a record from another shard count, or with none, past what's covered
            if (count != saved.size() && last > covered)
                return false;
        }
        for (size_t i = 0; i < last_by_shard.size(); ++i) {
            const uint64_t last = std::max(last_by_shard[i], last_clear);
            if (last <= covered)
                continue;
            if (i >= saved.size())
                return false;       // a shard this space doesn't have
            if (last > saved[i])
                covers = std::min(covers, saved[i]);
        }
        // a clear touches every shard, including ones that never had a write
        for (size_t i = last_by_shard.size(); i < saved.size(); ++i) {
            if (last_clear > covered && last_clear > saved[i])
                covers = std::min(covers, saved[i]);
        }
        if (covers <= covered)
            return false;
        checkpoint_locked(space, covers);
        return true;
    }

    log::scan log::scan_locked() const {
        scan out;
        uint32_t index = 0;
        queue->for_each([&](const uint8_t* data, uint32_t size) {
            record r;
            const decoded why = decode(data, size, r);
            if (why != decoded::ok) {
                out.stopped_early = true;
                out.why = why;
                return false;           // and nothing beyond it is trusted
            }
            out.highest_sequence = std::max(out.highest_sequence, r.sequence);
            if (r.type == record_type::checkpoint) {
                out.found = true;
                out.index = index;
                out.covers = covers_of(r);
                out.sequence = r.sequence;
                out.ident = ident_of(r);
            }
            ++index;
            ++out.count;
            return true;
        });
        return out;
    }

    log::outcome log::replay(const std::function<void(const record&)>& apply) const {
        barch::unique_lock lock(mut);
        not_replaying_locked("a second replay");
        // room held means a commit is part way through; nothing should be, see below
        if (queue->held_bytes() != 0)
            throw std::logic_error("the change log " + queue->name()
                                   + " was replayed with room reserved in it");
        const scan s = scan_locked();
        /*
         * The rest without mut - TODO 779. `apply` takes the space's shard latches, and
         * a commit takes mut while it holds one, so holding mut here made a lock order
         * cycle. It couldn't deadlock, since a space replays before anything can reach
         * it, but TSan can't know that, and the cycle was reported for every space that
         * replayed and then committed. `replaying` makes what kept it safe a rule: until
         * it's cleared, anything that would change the file throws instead.
         */
        replaying = true;
        // the file, for the walk below: the pointer never changes once the log is open
        queue_file* const file = queue.get();
        lock.unlock();
        struct replayed {
            const log& l;
            ~replayed() {
                barch::lock_guard relock(l.mut);
                l.replaying = false;
            }
        } done{*this};

        outcome out;
        out.stopped_early = s.stopped_early;
        out.why = s.why;

        /*
         * Everything past what the last checkpoint covers, or everything when
         * there is none. That can include writes from before the checkpoint:
         * the ones made while the save was running, which a shard saved
         * earlier doesn't have - TODO 452.
         */
        const uint64_t covers = s.found ? s.covers : 0;
        /*
         * A transaction's writes only with its commit marker - TODO 450. They're
         * applied where they are in the log, not at the marker, so writes made in
         * between keep their order against them. So two passes: the markers first.
         */
        std::set<uint32_t> committed;
        file->for_each([&](const uint8_t* data, uint32_t size) {
            record r;
            if (decode(data, size, r) != decoded::ok)
                return false;
            if (is_tx_commit(r))
                committed.insert(r.tx);
            return true;
        });
        file->for_each([&](const uint8_t* data, uint32_t size) {
            record r;
            const decoded why = decode(data, size, r);
            if (why != decoded::ok) {
                out.stopped_early = true;
                out.why = why;
                return false;
            }
            if (r.type == record_type::checkpoint || r.sequence <= covers)
                return true;
            if (r.tx != 0 && (is_tx_commit(r) || !committed.count(r.tx)))
                return true;
            apply(r);
            out.at_sequence = r.sequence;
            ++out.records;
            return true;
        });
        return out;
    }

    log::outcome log::trim_to_last_checkpoint() {
        barch::lock_guard lock(mut);
        not_replaying_locked("a trim");
        const scan s = scan_locked();
        outcome out;
        out.stopped_early = s.stopped_early;
        out.why = s.why;
        if (!s.found)
            return out;               // nothing is known to be saved, so nothing goes

        /*
         * The front of the file, for as long as the records are covered.
         * Sequences are handed out and appended under one lock, so file order
         * is sequence order and the covered records are all at the front.
         *
         * The newest checkpoint stays, even when nothing is left before it: it
         * carries the log's identity, and a log that lost it would get a new one
         * at the next open and no longer be the log its shard files name -
         * TODO 520. Older checkpoints go with the records they cover, since the
         * next save's mark is past their own sequence.
         */
        uint32_t drop = 0;
        std::string space;
        queue->for_each([&](const uint8_t* data, uint32_t size) {
            record r;
            if (decode(data, size, r) != decoded::ok)
                return false;
            if (r.type == record_type::checkpoint && r.sequence == s.sequence)
                space = r.space;
            if (r.sequence <= s.covers
                && !(r.type == record_type::checkpoint && r.sequence == s.sequence)) {
                ++drop;
                return true;
            }
            return false;
        });
        if (drop && drop + 1 == queue->size() && s.index == drop && queue->held_bytes() == 0) {
            /*
             * Nothing left but the checkpoint. The file only gives its space
             * back when it's emptied, so empty it and write the checkpoint again,
             * covering the same and carrying the same id. Keeping it where it was
             * would leave a log that once grew holding that size for good.
             * Skip when room is reserved (clear won't shrink then) or broken - TODO 1213.
             */
            queue->usable();
            queue->remove(drop + 1);
            checkpoint_locked(space, covered);
        } else if (drop) {
            queue->remove(drop);
        }
        out.records = drop;
        return out;
    }

    void log::sync_pending() const {
        barch::unique_lock lock(mut);
        // broken is said once, and every write since is refused already
        if (queue->broken() || queue->unsynced_bytes() == 0)
            return;
        sync_locked(lock);
    }

    void log::sync() const {
        barch::unique_lock lock(mut);
        // said once when it broke; a timer asking every tick would only repeat it
        if (queue->broken())
            return;
        sync_locked(lock);
    }

    void log::sync_committed() const {
        barch::unique_lock lock(mut);
        queue->usable();            // throws once it's broken
        sync_locked(lock);
    }

    /*
     * Not checked by the analysis: clang 18 can't follow a scoped lock passed in by
     * reference, and takes lock.unlock() for releasing a lock it never saw taken.
     * Callers are still checked: they must hold mut.
     */
    void log::sync_locked(barch::unique_lock& lock) const BARCH_NO_THREAD_SAFETY_ANALYSIS {
        not_replaying_locked("a sync");
        if (queue->synced_by_adds()) {
            queue->sync();
            return;
        }
        // test knob: each sync this much slower, so callers pile up behind one
        static const long delay_ms = [] {
            const char* v = std::getenv("BARCH_TEST_AOF_SYNC_DELAY_MS");
            return v ? std::atol(v) : 0L;
        }();
        /*
         * A sync running now may have started before this caller's records went in, so
         * it's the next one that covers them. Whoever finds none running starts it, for
         * everyone waiting by then - TODO 775. A sync that fails breaks the file, and
         * the ones waiting on it find it broken and throw too: their records may be
         * lost as well.
         */
        const uint64_t need = syncs_begun + 1;
        while (syncs_done < need) {
            if (syncing) {
                sync_finished.wait(lock.std_lock());
                continue;
            }
            queue->usable();
            syncing = true;
            const uint64_t number = ++syncs_begun;
            const uint64_t covers = queue->unsynced_bytes();
            lock.unlock();
            if (delay_ms > 0)
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
            // only the descriptor, which stays the same while the log is open
            const bool ok = queue->sync_unlocked();
            const int error = errno;
            lock.lock();
            syncing = false;
            ++syncs_run;
            sync_finished.notify_all();
            if (!ok)
                queue->sync_failed(error);
            syncs_done = number;
            queue->synced(covers);
        }
    }
}
