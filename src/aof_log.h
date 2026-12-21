//
// Created by barch on 16-09-2026.
//
#ifndef BARCH_AOF_LOG_H
#define BARCH_AOF_LOG_H

#include "thread_safety.h"
#include "aof_record.h"
#include "queue_file.h"

#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace barch::aof {
    /**
     * A key space's change history - TODO 354.
     *
     * A checkpoint record says which writes are in the shard files: every
     * record up to the sequence it carries (`covers`). That one sentence
     * decides the rest:
     *
     *   - a save notes `mark()` before it starts, and writes a checkpoint
     *     covering that mark after it has completed, never before;
     *   - a replay loads the shard files and then applies every record with a
     *     sequence past the last checkpoint's `covers`;
     *   - every record up to `covers` can be dropped, and dropping it is what
     *     bounds the file - `queue_file` is a ring that doubles and only
     *     shrinks when something removes from it.
     *
     * Why the mark and not "everything before the checkpoint": a hash-sharded
     * space is saved one shard after another while writes carry on. A write to
     * a shard that was already saved lands in the log before the checkpoint but
     * not in any file, so a checkpoint meaning "everything before me" trimmed
     * it and a crash lost it - TODO 452. Writes past the mark are replayed even
     * when a shard file already has them, which is harmless: a `set` of a value
     * already there and an `erase` of a key already gone change nothing.
     *
     * A checkpoint written by an older build carries no mark, and is read as
     * covering everything before it, which is what it meant then.
     *
     * Sequences are found rather than stored: opening walks what is there and
     * carries on from the highest it saw, which is one less thing to keep
     * consistent across a restart.
     *
     * Thread safe, unlike the `queue_file` underneath it, because one log per
     * key space means every shard of that space appends to the same file - and
     * the append happens while the shard's own write latch is held. So there is
     * a mutex here, and it serialises writes across the whole space.
     *
     * That is worth saying plainly rather than discovering: with
     * `aof_durability = each` a write waits for a device round trip inside the
     * shard latch, and every other shard waits behind it. The lighter settings
     * turn the same append into a copy into the page cache. If the serialisation
     * is too expensive the answer is per shard staging flushed here in batches,
     * which keeps the latch short without going to a file per shard - see
     * TODO 355.
     */
    class log {
        mutable barch::mutex mut;
        /*
         * A sync runs outside mut, so appends go on while it waits on the device, and
         * one sync covers everyone who has appended by the time it starts - TODO 775.
         * All under mut: whether one is running, and how many have begun and finished.
         */
        mutable bool syncing BARCH_GUARDED_BY(mut){false};
        mutable uint64_t syncs_begun BARCH_GUARDED_BY(mut){0};
        mutable uint64_t syncs_done BARCH_GUARDED_BY(mut){0};
        mutable std::condition_variable sync_finished;
        void sync_locked(barch::unique_lock& lock) const BARCH_REQUIRES(mut);
        /*
         * A replay walks the file outside mut - TODO 779. Under mut: whether one is
         * walking it, so anything that would change the file meanwhile is refused.
         */
        mutable bool replaying BARCH_GUARDED_BY(mut){false};
        /** throws std::logic_error while a replay runs. Wants mut held */
        void not_replaying_locked(const char* what) const BARCH_REQUIRES(mut);

    public:
        /** syncs run by sync() and sync_pending(), over every log - TODO 775 */
        static inline std::atomic<uint64_t> syncs_run{0};

        /** how a replay or a trim ended */
        struct outcome {
            uint32_t records{0};        // records handed to the callback, or dropped
            bool stopped_early{false};  // true when a record did not verify
            decoded why{decoded::ok};   // and how it failed
            uint64_t at_sequence{0};    // the last good sequence seen
        };

        log(const std::string& path, sync_policy sync);
        ~log();

        log(const log&) = delete;
        log& operator=(const log&) = delete;

        /** append a value for a key. returns the sequence it was given */
        /**
         * Append a value for a key. `options` is the `art::key_options` flags
         * byte the write was made with, and it has to travel: without
         * `flag_is_compressed` a replay would store compressed bytes as a plain
         * value - see the note in aof_record.h.
         */
        uint64_t append_set(const std::string& space, const std::string& key,
                            const std::string& value, int64_t expiry_ms = 0,
                            uint8_t options = 0, uint32_t shard = 0,
                            uint32_t shard_count = 0, uint8_t routing = routing_unsaid);
        /**
         * A transaction's commit - TODO 450: every write before this with its tag is
         * part of it, and a replay applies them only if this is there. Not synced here:
         * the caller syncs, whatever the durability setting says, before it tells the
         * client OK, and can let its other locks go first - TODO 775.
         */
        uint64_t append_tx_commit(const std::string& space, const std::string& marker_key, uint32_t tx);

        /**
         * The transaction this thread's appends are part of, while one lives - TODO 450.
         * The shard appends on the thread that asked for the write, as a reservation's
         * holder does, so the tag goes by thread too.
         */
        class tx_tag {
        public:
            explicit tx_tag(uint32_t tx);
            ~tx_tag();
            tx_tag(const tx_tag&) = delete;
            tx_tag& operator=(const tx_tag&) = delete;
        private:
            uint32_t previous;
        };

        /** append the removal of a key */
        uint64_t append_erase(const std::string& space, const std::string& key,
                              uint32_t shard = 0, uint32_t shard_count = 0,
                              uint8_t routing = routing_unsaid);

        /**
         * What a record with these lengths takes in the file, the queue's own
         * element header included. The key and value are the raw bytes the
         * shard logs, so this is exact for an uncompressed value and an upper
         * bound for a compressed one.
         */
        [[nodiscard]] static uint64_t record_bytes(size_t space, size_t key, size_t value) {
            return queue_file::element_header_length + header_length + space + key + value;
        }

        /**
         * Room in the log held for one caller, for as long as this lives - for
         * a caller about to write several records that belong together and
         * would rather fail before the first than partway (TODO 470).
         *
         * The constructor makes the room or throws, holding nothing. While it
         * lives, the room is kept from every other writer: the log is shared
         * by every shard of the space, and an append from anywhere else has to
         * leave it free, growing the file or failing if it can't - TODO 471.
         *
         * Whose append it is goes by thread. The shard appends on the thread
         * that asked for the write, with no handle to pass along, so appends
         * on the thread that made this draw on it and others don't. What's
         * left when it goes is let go.
         *
         * Not movable: the thread points at it. Several on one thread end in
         * the reverse of the order they were made, which a scope gives for free.
         */
        class reservation {
        public:
            reservation(log& owner, uint64_t bytes);
            ~reservation();
            reservation(const reservation&) = delete;
            reservation& operator=(const reservation&) = delete;

            /** what's still held */
            [[nodiscard]] uint64_t left() const { return remaining; }

        private:
            friend class log;
            log& owner;
            uint64_t remaining{0};
            reservation* previous{nullptr};
        };

        /**
         * Append the clearing of the whole space - TODO 478. FLUSHDB and FLUSHALL
         * write it under every shard's write latch, so it sits between exactly
         * the writes that came before the clear and the ones after.
         */
        uint64_t append_clear(const std::string& space, uint32_t shard_count = 0);

        /**
         * The last sequence handed out so far, 0 when there is none. A save
         * takes this before it starts: every write up to it is in memory by
         * then, so the shard files the save writes will hold it.
         */
        [[nodiscard]] uint64_t mark() const;

        /**
         * Write a checkpoint: every record up to `covers` is in the shard files.
         *
         * Call it after the save has finished, with the mark taken before the
         * save started. A checkpoint that claims more than the save wrote is a
         * lie that survives a crash, and a replay believing it would skip
         * records that never reached a shard file.
         *
         * It syncs, whatever the durability setting says - a checkpoint that has
         * not reached the device is the one record whose loss is not a lost
         * write but a wrong answer about every write before it.
         */
        uint64_t checkpoint(const std::string& space, uint64_t covers);

        /**
         * A checkpoint covering everything written so far. Only right when
         * nothing can have written since the save began - tests, mostly.
         */
        uint64_t checkpoint(const std::string& space);

        /**
         * A checkpoint from shards saved one at a time - TODO 484.
         *
         * `saved[i]` is the mark shard `i` took at its last save's freeze, under
         * its own latch, so every record for that shard up to it is in its files.
         * Every record is for one shard (or, for a clear, all of them), so the
         * log is saved through the lowest `saved[i]` of any shard that has
         * records past its own mark. A shard with none holds nothing back.
         *
         * Writes a checkpoint only when that's past what the newest one already
         * covers, so an idle space doesn't write one per call. Returns whether
         * it wrote one, and the caller trims.
         */
        bool checkpoint_saved(const std::string& space, const std::vector<uint64_t>& saved);

        /**
         * Which log this is - TODO 520. A shard file records it with the mark it
         * was saved at, so a replay can tell "this file already has records up
         * to here" from a number that belongs to some other log. Random, never
         * 0, and carried in every checkpoint's key, which is why a trim keeps
         * the newest checkpoint. 0 until `ensure_identity` has run.
         */
        [[nodiscard]] uint64_t id() const {
            barch::lock_guard lock(mut);
            return ident;
        }
        /**
         * Give a log that has no identity one, in a checkpoint covering no more
         * than is covered already. A new log, or one from before TODO 520.
         */
        void ensure_identity(const std::string& space);
        /**
         * Hand out no sequence at or below `seq` from here on - TODO 520. For a
         * shard file stamped with this log's id and a mark the log no longer
         * has: its tail was lost after the file was saved. Without this the
         * next records would get numbers the file says it already holds.
         */
        void advance_past(uint64_t seq);

        /** what the newest checkpoint covers: every shard file holds that much */
        [[nodiscard]] uint64_t covered_through() const {
            barch::lock_guard lock(mut);
            return covered;
        }

        /**
         * Apply every record past the last checkpoint's `covers`, eldest first.
         * Checkpoints themselves are never handed over.
         *
         * Stops at the first record that does not verify and says so in the
         * outcome: under a weak durability setting a torn record sits at the end
         * of the log, which is exactly where a partial write lands, and anything
         * after it is suspect.
         *
         * `apply` runs without the log's lock, so it can take a space's shard
         * latches, which a commit holds while it appends - TODO 779. So it's only for
         * a log nothing else writes to meanwhile, which is how a space uses it: it
         * replays as it's built, before anything can reach it. A write that comes in
         * during a replay, or a second replay, throws std::logic_error rather than
         * change the file under the walk.
         */
        outcome replay(const std::function<void(const record&)>& apply) const;

        /**
         * Drop every record the last checkpoint covers, and the checkpoint too
         * when nothing was written between its mark and it. Nothing is dropped
         * when there is no checkpoint, since without one nothing is known to be
         * saved.
         */
        outcome trim_to_last_checkpoint();

        /**
         * Push what has been written to the device, whatever the policy says. A caller
         * that comes while another's sync runs waits for it and then for one more,
         * which it shares with everyone else who came meanwhile - TODO 775.
         */
        void sync() const;
        /**
         * A commit's sync - TODO 881: the same, but it throws when the file is
         * broken already. sync() says nothing then, for a timer that asks every
         * tick. A commit whose marker went in just before the file broke has to
         * hear of it, or it tells its client OK for records that may be lost.
         */
        void sync_committed() const;
        /**
         * The same as sync(), and nothing at all when nothing is waiting - TODO 523. A
         * save calls it before its files go in place, so no shard file reaches
         * the disk ahead of the records it holds: a RENAME between shards has a
         * record on each side, and a file with one side and a log that lost
         * the other loses the key. Every shard of a SAVE calls it, and only the
         * first finds anything to sync. Throws when the sync fails.
         */
        void sync_pending() const;

        /**
         * What opening the log cut off - TODO 466. When a record doesn't verify,
         * it and everything after it are dropped as the log opens, before
         * anything can append behind them: a replay, a checkpoint scan and a
         * trim all stop at the first bad record, so a write appended after one
         * would never be read back. `stopped_early` says whether that happened,
         * `why` says what was wrong, `at_sequence` is the last good record and
         * `records` is how many were dropped.
         */
        [[nodiscard]] outcome cut_at_open() const {
            barch::lock_guard lock(mut);
            return opened;
        }

        // these read state an appending thread is changing, so they take the
        // same lock rather than being cheap and wrong
        [[nodiscard]] uint64_t next_sequence() const {
            barch::lock_guard lock(mut);
            return sequence;
        }
        [[nodiscard]] uint32_t records() const {
            barch::lock_guard lock(mut);
            return queue->size();
        }
        [[nodiscard]] uint64_t file_bytes() const {
            barch::lock_guard lock(mut);
            return queue->file_bytes();
        }
        /** room reservations are holding, and room nobody has used yet (held included) */
        [[nodiscard]] uint64_t held_bytes() const {
            barch::lock_guard lock(mut);
            return queue->held_bytes();
        }
        [[nodiscard]] uint64_t free_bytes() const {
            barch::lock_guard lock(mut);
            return queue->file_bytes() - queue->used_bytes();
        }
        [[nodiscard]] uint64_t unsynced_bytes() const {
            barch::lock_guard lock(mut);
            return queue->unsynced_bytes();
        }

    private:
        std::unique_ptr<queue_file> queue BARCH_GUARDED_BY(mut);
        /** the reservation appends on this thread draw on, if any */
        static thread_local reservation* active;
        uint64_t sequence BARCH_GUARDED_BY(mut){1};
        // a broken file is reported once, not on every refused append - TODO 499
        bool said_broken BARCH_GUARDED_BY(mut){false};
        // the newest record in the file. Not sequence - 1: a refused append uses
        // up its number without writing anything - TODO 499
        uint64_t last_added BARCH_GUARDED_BY(mut){0};
        outcome opened BARCH_GUARDED_BY(mut){};
        /** what the newest checkpoint covers; a checkpoint never covers less - TODO 479 */
        uint64_t covered BARCH_GUARDED_BY(mut){0};
        /** see id() - TODO 520 */
        uint64_t ident BARCH_GUARDED_BY(mut){0};

        /**
         * The newest record each shard has in the log, the newest clear (which
         * is every shard's), and the newest record that isn't a checkpoint -
         * TODO 484. Found by walking the file as it opens, then kept as records
         * are appended.
         */
        std::vector<uint64_t> last_by_shard BARCH_GUARDED_BY(mut){};
        uint64_t last_clear BARCH_GUARDED_BY(mut){0};
        uint64_t last_data BARCH_GUARDED_BY(mut){0};
        /**
         * The newest record written at each shard count. A record from another
         * count names a shard by that count's numbering, and a replay routes it
         * by key instead, so its shard number says nothing about which file
         * has it. While one is past the newest checkpoint, checkpoint_saved
         * makes no progress; SAVE still does.
         */
        std::map<uint32_t, uint64_t> last_by_count BARCH_GUARDED_BY(mut){};

        /** all of these want `mut` already held */
        uint64_t append_locked(record& r) BARCH_REQUIRES(mut);
        void note_locked(const record& r) BARCH_REQUIRES(mut);
        uint64_t checkpoint_locked(const std::string& space, uint64_t covers) BARCH_REQUIRES(mut);
        /**
         * The last checkpoint, and how the walk ended.
         *
         * A checkpoint found after a record that did not verify is not
         * reported: it may not be a checkpoint at all, and trusting it would
         * drop records that are still the only copy.
         */
        struct scan {
            bool found{false};
            uint32_t index{0};
            uint64_t covers{0};         // what the last checkpoint says is saved
            uint64_t sequence{0};       // the last checkpoint's own sequence
            uint32_t count{0};
            bool stopped_early{false};
            decoded why{decoded::ok};
            uint64_t highest_sequence{0};
            uint64_t ident{0};          // the last checkpoint's, 0 when it has none
        };
        [[nodiscard]] scan scan_locked() const BARCH_REQUIRES(mut);
    };
}

#endif //BARCH_AOF_LOG_H
