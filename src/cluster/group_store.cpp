//
// One Raft group's durable state, in one file - TODO 610.
//
#include "../antithesis_hooks.h"
#include "group_store.h"

#include "aof_record.h"
#include "lzr_log.h"
#include "replace_file.h"
#include "test_point.h"

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

namespace barch::cluster {
    namespace {
        constexpr char magic[8] = {'b', 'r', 'a', 'f', 't', 'g', '0', '1'};
        // length, type and crc around a payload
        constexpr size_t record_overhead = 4 + 1 + 4;
        // index, term, value type and timestamp ahead of an entry's data
        constexpr size_t entry_head = 8 + 8 + 1 + 8;
        /** NuRaft numbers entries from 1. A file saying another can't be served, and wraps the next one */
        bool real_index(nuraft::ulong i) {
            return i > 0 && i < (1ull << 62);
        }
        // a file this size or under is never worth rewriting
        constexpr uint64_t rewrite_floor = 4ull << 20;

        void put_u32(std::string& out, uint32_t v) {
            for (int i = 0; i < 4; ++i) out.push_back((char) ((v >> (8 * i)) & 0xff));
        }
        void put_u64(std::string& out, uint64_t v) {
            for (int i = 0; i < 8; ++i) out.push_back((char) ((v >> (8 * i)) & 0xff));
        }
        uint32_t get_u32(const uint8_t* p) {
            uint32_t v = 0;
            for (int i = 3; i >= 0; --i) v = (v << 8) | p[i];
            return v;
        }
        uint64_t get_u64(const uint8_t* p) {
            uint64_t v = 0;
            for (int i = 7; i >= 0; --i) v = (v << 8) | p[i];
            return v;
        }

        std::string buffer_bytes(const nuraft::buffer& b) {
            return {(const char*) b.data_begin(), b.size()};
        }
        nuraft::ptr<nuraft::buffer> to_buffer(const uint8_t* p, size_t n) {
            auto b = nuraft::buffer::alloc(n);
            if (n) std::memcpy(b->data_begin(), p, n);
            return b;
        }

        nuraft::ptr<nuraft::log_entry> clone(const nuraft::log_entry& e) {
            return nuraft::cs_new<nuraft::log_entry>(e.get_term(), nuraft::buffer::clone(e.get_buf()),
                                                     e.get_val_type(), e.get_timestamp(),
                                                     e.has_crc32(), e.get_crc32(), false);
        }

        // what last_entry and an index before the start answer with, as NuRaft's own
        // stores do: term 0 and an empty value
        nuraft::ptr<nuraft::log_entry> dummy() {
            return nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(sizeof(uint64_t)));
        }

        uint64_t entry_bytes(const nuraft::log_entry& e) {
            return record_overhead + entry_head + e.get_buf().size();
        }

        // what arena::sync_dir_of does, without the arena code it lives beside
        void sync_dir(const std::string& path) {
            auto dir = std::filesystem::path(path).parent_path().string();
            if (dir.empty()) dir = ".";
            const int d = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
            if (d < 0 || ::fsync(d) != 0)
                barch::err({"could not sync directory", dir, "-", std::strerror(errno)});
            if (d >= 0) ::close(d);
        }

        /** the group in `group_<n>.raft`, for the test points; -1 for another name */
        long group_in(const std::string& path) {
            const auto stem = std::filesystem::path(path).stem().string();
            if (stem.rfind("group_", 0) != 0) return -1;
            return std::strtol(stem.c_str() + 6, nullptr, 10);
        }

        bool write_all(int fd, const void* data, size_t len) {
            const auto* p = (const uint8_t*) data;
            size_t done = 0;
            while (done < len) {
                const ssize_t w = ::write(fd, p + done, len - done);
                if (w < 0) {
                    if (errno == EINTR) continue;
                    return false;
                }
                done += (size_t) w;
            }
            return true;
        }

        [[noreturn]] void die(const char* what) {
            barch::err({"stopping:", what});
            BARCH_UNREACHABLE("raft log store stopped the process", {{"what", what}});
            std::abort();
        }
    }

    group_store::group_store(std::string path) : file(std::move(path)), group(group_in(file)) {
        barch::lock_guard l(m);     // nothing else has it yet; the analysis wants it held
        open_file();
    }

    group_store::~group_store() {
        if (syncer.joinable()) {
            {
                barch::lock_guard l(m);
                stopping = true;
            }
            sync_cv.notify_all();
            syncer.join();
        }
        if (fd >= 0) {
            if (unsynced) ::fdatasync(fd);
            ::close(fd);
        }
    }

    void group_store::open_file() {
        fd = ::open(file.c_str(), O_RDWR | O_CREAT, 0644);
        if (fd < 0)
            throw std::runtime_error("could not open the raft log " + file + ": " + std::strerror(errno));
        struct fd_guard {
            int& fd;
            bool armed{true};
            ~fd_guard() {
                if (armed && fd >= 0) {
                    ::close(fd);
                    fd = -1;
                }
            }
        } guard{fd};

        struct stat st{};
        if (::fstat(fd, &st) != 0)
            throw std::runtime_error("could not stat the raft log " + file + ": " + std::strerror(errno));
        std::string content;
        if (st.st_size > 0) {
            content.resize((size_t) st.st_size);
            size_t got = 0;
            while (got < content.size()) {
                const ssize_t r = ::read(fd, content.data() + got, content.size() - got);
                if (r < 0) {
                    if (errno == EINTR) continue;
                    throw std::runtime_error("could not read the raft log " + file + ": " + std::strerror(errno));
                }
                if (r == 0) {
                    content.resize(got);
                    break;
                }
                got += (size_t) r;
            }
        }

        uint64_t good_end = 0;
        if (content.size() >= sizeof(magic) && std::memcmp(content.data(), magic, sizeof(magic)) == 0) {
            good_end = sizeof(magic);
            replay(content, good_end);
            check_kept();
        } else if (!content.empty()) {
            throw std::runtime_error("the raft log " + file + " isn't one this build writes");
        }

        if (content.empty()) {
            if (!write_all(fd, magic, sizeof(magic)))
                throw std::runtime_error("could not write the raft log " + file + ": " + std::strerror(errno));
            sync_or_die("starting the file");
            sync_dir(file);
            bytes = sizeof(magic);
        } else {
            if (good_end < content.size()) {
                // a write the process died in; everything before it is whole
                barch::warn({"the raft log", file, "ends in a torn record - cutting",
                             (uint64_t) (content.size() - good_end), "bytes off"});
                if (::ftruncate(fd, (off_t) good_end) != 0)
                    throw std::runtime_error("could not cut the raft log " + file + ": " + std::strerror(errno));
                sync_or_die("cutting a torn tail");
                cut_tail = true;
            }
            bytes = good_end;
        }
        if (::lseek(fd, (off_t) bytes, SEEK_SET) < 0)
            throw std::runtime_error("could not seek in the raft log " + file + ": " + std::strerror(errno));
        // what the file held when it was opened is on disk, as far as a restart
        // of this process goes
        durable = start + entries.size() - 1;
        guard.armed = false;
    }

    /*
     * The configuration, the vote and the snapshot are NuRaft's own bytes, read
     * later, some on threads where nothing catches what it throws. A file whose
     * can't be read is refused here, where a caller expects it - TODO 1153.
     */
    void group_store::check_kept() {
        const char* what = "configuration";
        try {
            if (config_bytes)
                nuraft::cluster_config::deserialize(*nuraft::buffer::clone(*config_bytes));
            what = "term and vote";
            if (state_bytes)
                nuraft::srv_state::deserialize(*nuraft::buffer::clone(*state_bytes));
            what = "snapshot";
            if (snapshot_bytes)
                nuraft::snapshot::deserialize(*nuraft::buffer::clone(*snapshot_bytes));
        } catch (const std::exception& e) {
            ::close(fd);
            fd = -1;
            throw std::runtime_error("the raft log " + file + " has a " + what + " that can't be read: " + e.what());
        }
    }

    void group_store::replay(const std::string& content, uint64_t& good_end) {
        const auto* base = (const uint8_t*) content.data();
        uint64_t at = good_end;
        while (at + 4 <= content.size()) {
            const uint32_t n = get_u32(base + at);
            if (n < 1 || at + 4 + n + 4 > content.size())
                break;
            const uint8_t* body = base + at + 4;
            if (get_u32(body + n) != aof::crc32c(body, n))
                break;
            apply_record(body[0], body + 1, n - 1);
            at += 4 + n + 4;
            good_end = at;
        }
    }

    void group_store::apply_record(uint8_t type, const uint8_t* p, size_t n) {
        switch (type) {
            case rec_entry: {
                if (n < entry_head) return;
                const nuraft::ulong index = get_u64(p);
                if (!real_index(index)) return;
                const nuraft::ulong term = get_u64(p + 8);
                const auto vt = (nuraft::log_val_type) p[16];
                const uint64_t ts = get_u64(p + 17);
                auto e = nuraft::cs_new<nuraft::log_entry>(term, to_buffer(p + entry_head, n - entry_head),
                                                           vt, ts);
                if (entries.empty() && index != start)
                    start = index;      // the first entry after a compact past the end
                if (index < start)
                    return;
                const nuraft::ulong next = start + entries.size();
                if (index < next) {
                    // only written after a truncate, but cope if it wasn't
                    while (start + entries.size() > index) {
                        live_bytes -= entry_bytes(*entries.back());
                        entries.pop_back();
                    }
                } else if (index > next) {
                    return;             // a gap can't be served; nothing after it either
                }
                live_bytes += entry_bytes(*e);
                entries.push_back(std::move(e));
                return;
            }
            case rec_truncate: {
                if (n < 8) return;
                const nuraft::ulong from = get_u64(p);
                if (!real_index(from)) return;
                while (!entries.empty() && start + entries.size() > from) {
                    live_bytes -= entry_bytes(*entries.back());
                    entries.pop_back();
                }
                if (entries.empty() && from > start)
                    start = from;
                return;
            }
            case rec_compact: {
                if (n < 8 || !real_index(get_u64(p))) return;
                drop_through(get_u64(p));
                return;
            }
            case rec_state:
                state_bytes = to_buffer(p, n);
                return;
            case rec_config:
                config_bytes = to_buffer(p, n);
                return;
            case rec_range:
                if (n < 16) return;
                range_from = get_u64(p);
                range_to = get_u64(p + 8);
                has_range = true;
                return;
            case rec_handoff:
                if (n < 16) return;
                range_from = get_u64(p);
                range_to = get_u64(p + 8);
                has_range = true;
                handoff_line.assign((const char*) p + 16, n - 16);
                return;
            case rec_snapshot:
                snapshot_bytes = to_buffer(p, n);
                return;
            case rec_install: {
                // the index; then the batches, the snapshot and the configuration, each
                // after its length. No configuration means the one here was newer
                if (n < 8) return;
                const nuraft::ulong upto = get_u64(p);
                if (!real_index(upto)) return;
                size_t at = 8;
                std::string part[3];
                for (auto& s : part) {
                    if (at + 4 > n) return;
                    const uint32_t len = get_u32(p + at);
                    at += 4;
                    if (len > n - at) return;
                    s.assign((const char*) p + at, len);
                    at += len;
                }
                xstate_bytes = part[0];
                snapshot_bytes = to_buffer((const uint8_t*) part[1].data(), part[1].size());
                if (!part[2].empty())
                    config_bytes = to_buffer((const uint8_t*) part[2].data(), part[2].size());
                drop_through(upto);
                return;
            }
            case rec_xstate:
                xstate_bytes.assign((const char*) p, n);
                return;
            case rec_space:
                if (n < 8) return;
                space_shards = get_u64(p);
                space_name.assign((const char*) p + 8, n - 8);
                return;
            case rec_self:
                if (n < 4) return;
                self_id = (int32_t) get_u32(p);
                self_endpoint.assign((const char*) p + 4, n - 4);
                return;
            default:
                return;                 // a later build's record: skip it
        }
    }

    void group_store::drop_through(nuraft::ulong upto) {
        while (!entries.empty() && start <= upto) {
            live_bytes -= entry_bytes(*entries.front());
            entries.pop_front();
            ++start;
        }
        if (start <= upto)
            start = upto + 1;
    }

    void group_store::write_record(uint8_t type, const std::string& payload) {
        std::string body;
        body.reserve(1 + payload.size());
        body.push_back((char) type);
        body.append(payload);
        std::string rec;
        rec.reserve(record_overhead + payload.size());
        put_u32(rec, (uint32_t) body.size());
        rec.append(body);
        put_u32(rec, aof::crc32c((const uint8_t*) body.data(), body.size()));
        const char* torn = type == rec_entry ? "log_entry_torn" : type == rec_install ? "log_install_torn" : nullptr;
        if (torn && barch::test::will_crash(torn, group)) {
            // half a record, as a crash inside the write leaves it - TODO 1152
            [[maybe_unused]] const auto w = ::write(fd, rec.data(), rec.size() / 2);
            barch::test::point(torn, group);
        }
        size_t done = 0;
        while (done < rec.size()) {
            const ssize_t w = ::write(fd, rec.data() + done, rec.size() - done);
            if (w < 0) {
                if (errno == EINTR) continue;
                // the file may now hold part of this record, so nothing appended
                // after it could be trusted either
                barch::err({"could not write the raft log", file, "-", std::strerror(errno)});
                die("raft log write failed");
            }
            done += (size_t) w;
        }
        bytes += rec.size();
        unsynced = true;
    }

    void group_store::write_entry(nuraft::ulong index, const nuraft::log_entry& e) {
        std::string payload;
        payload.reserve(entry_head + e.get_buf().size());
        put_u64(payload, index);
        put_u64(payload, e.get_term());
        payload.push_back((char) e.get_val_type());
        put_u64(payload, e.get_timestamp());
        payload.append(buffer_bytes(e.get_buf()));
        write_record(rec_entry, payload);
    }

    void group_store::sync_or_die(const char* why, bool is_entry_sync) {
        (is_entry_sync ? entry_sync_count : other_sync_count)++;
        if (::fdatasync(fd) != 0) {
            barch::err({"could not sync the raft log", file, "while", why, "-", std::strerror(errno)});
            die("raft log sync failed");
        }
        unsynced = false;
        note_synced();
    }

    void group_store::note_synced() {
        durable = start + entries.size() - 1;
    }

    // ---- background syncing - TODO 625 ---------------------------------------------

    void group_store::sync_in_background(std::function<void()> notify) {
        barch::lock_guard l(m);
        if (background)
            return;
        on_durable = std::move(notify);
        background = true;
        syncer = std::thread([this] { sync_loop(); });
    }

    nuraft::ulong group_store::last_durable_index() {
        barch::lock_guard l(m);
        return background ? durable.load() : start + entries.size() - 1;
    }

    /*
     * One sync at a time, of everything written by the time it starts. Writes that
     * arrive while it runs wait for the next one, and share it. The sync is of a
     * duplicate of the descriptor, outside the lock, so appends go on meanwhile; a
     * rewrite that replaces the file moves the generation, and then this sync
     * claims nothing (the rewrite synced the new file itself).
     */
    void group_store::sync_loop() {
        barch::unique_lock l(m);
        for (;;) {
            while (!stopping && !sync_wanted)
                sync_cv.wait(l.std_lock());
            if (stopping)
                return;
            sync_wanted = false;
            // the test knob: wait while the file's there, or until the store stops
            while (!hold_file.empty() && !stopping) {
                std::error_code ec;
                if (!std::filesystem::exists(hold_file, ec))
                    break;
                if (!stopping)
                    sync_cv.wait_for(l.std_lock(), std::chrono::milliseconds(5));
            }
            if (stopping)
                return;
            if (!unsynced) {
                // a synchronous sync got there first, or there was nothing new
                l.unlock();
                if (on_durable) on_durable();
                l.lock();
                continue;
            }
            const uint64_t gen = generation;
            const nuraft::ulong target = start + entries.size() - 1;
            unsynced = false;           // anything written from here on wants the next sync
            const int d = ::dup(fd);
            const int dup_err = d < 0 ? errno : 0;
            l.unlock();
            ++entry_sync_count;
            if (const long ms = slow_ms.load(); ms > 0)
                std::this_thread::sleep_for(std::chrono::milliseconds(ms));
            const bool ok = d >= 0 && ::fdatasync(d) == 0;
            const int saved = d < 0 ? dup_err : errno;
            if (d >= 0) ::close(d);
            if (!ok) {
                barch::err({"could not sync the raft log", file, "in the background -", std::strerror(saved)});
                die("raft log sync failed");
            }
            barch::test::point("log_synced", group);
            l.lock();
            if (generation == gen && durable.load() < target)
                durable = target;
            l.unlock();
            if (on_durable) on_durable();
            l.lock();
        }
    }

    nuraft::ptr<nuraft::log_entry> group_store::at(nuraft::ulong index) const {
        if (index < start || index >= start + entries.size())
            return nullptr;
        return entries[index - start];
    }

    nuraft::ulong group_store::next_slot() const {
        barch::lock_guard l(m);
        return start + entries.size();
    }

    nuraft::ulong group_store::start_index() const {
        barch::lock_guard l(m);
        return start;
    }

    nuraft::ptr<nuraft::log_entry> group_store::last_entry() const {
        barch::lock_guard l(m);
        if (entries.empty())
            return dummy();
        return clone(*entries.back());
    }

    nuraft::ulong group_store::append(nuraft::ptr<nuraft::log_entry>& entry) {
        barch::lock_guard l(m);
        const nuraft::ulong index = start + entries.size();
        auto e = clone(*entry);
        ++appended_count;
        write_entry(index, *e);
        live_bytes += entry_bytes(*e);
        entries.push_back(std::move(e));
        barch::test::point("log_appended", group);
        return index;
    }

    void group_store::write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) {
        barch::lock_guard l(m);
        // entries from `index` on are being replaced, so whatever was durable there
        // isn't these
        ++generation;
        if (durable.load() >= index)
            durable = index - 1;
        std::string payload;
        put_u64(payload, index);
        write_record(rec_truncate, payload);
        while (!entries.empty() && start + entries.size() > index) {
            live_bytes -= entry_bytes(*entries.back());
            entries.pop_back();
        }
        if (entries.empty() || index > start + entries.size()) {
            if (!entries.empty()) {
                std::string upto;
                put_u64(upto, index - 1);
                write_record(rec_compact, upto);
                entries.clear();
                live_bytes = 0;
            }
            start = index;
        }
        auto e = clone(*entry);
        ++appended_count;
        write_entry(index, *e);
        live_bytes += entry_bytes(*e);
        entries.push_back(std::move(e));
    }

    void group_store::end_of_append_batch(nuraft::ulong, nuraft::ulong) {
        barch::unique_lock l(m);
        if (background) {
            sync_wanted = true;
            l.unlock();
            sync_cv.notify_one();
            return;
        }
        if (unsynced)
            sync_or_die("appending entries", true);
    }

    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>
    group_store::log_entries(nuraft::ulong from, nuraft::ulong to) {
        barch::lock_guard l(m);
        auto out = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
        if (to <= from)
            return out;
        if (from < start || to > start + entries.size())
            return nullptr;             // compacted away, or not there yet
        out->reserve(to - from);
        for (nuraft::ulong i = from; i < to; ++i)
            out->push_back(clone(*entries[i - start]));
        return out;
    }

    nuraft::ptr<nuraft::log_entry> group_store::entry_at(nuraft::ulong index) {
        barch::lock_guard l(m);
        auto e = at(index);
        return e ? clone(*e) : dummy();
    }

    nuraft::ulong group_store::term_at(nuraft::ulong index) {
        barch::lock_guard l(m);
        auto e = at(index);
        return e ? e->get_term() : 0;
    }

    nuraft::ptr<nuraft::buffer> group_store::pack(nuraft::ulong index, nuraft::int32 cnt) {
        std::vector<nuraft::ptr<nuraft::buffer>> parts;
        size_t total = 0;
        {
            barch::lock_guard l(m);
            for (nuraft::ulong i = index; i < index + (nuraft::ulong) cnt; ++i) {
                auto e = at(i);
                if (!e) break;
                auto b = e->serialize();
                total += b->size();
                parts.push_back(std::move(b));
            }
        }
        auto out = nuraft::buffer::alloc(sizeof(nuraft::int32) + parts.size() * sizeof(nuraft::int32) + total);
        out->pos(0);
        out->put((nuraft::int32) parts.size());
        for (auto& b : parts) {
            out->put((nuraft::int32) b->size());
            out->put(*b);
        }
        out->pos(0);
        return out;
    }

    void group_store::apply_pack(nuraft::ulong index, nuraft::buffer& packed) {
        packed.pos(0);
        const nuraft::int32 count = packed.get_int();
        barch::lock_guard l(m);
        ++generation;
        // what NuRaft's own store does: these entries from `index` on, and the log
        // starts wherever they start if it held nothing before them
        std::string payload;
        put_u64(payload, index);
        write_record(rec_truncate, payload);
        while (!entries.empty() && start + entries.size() > index) {
            live_bytes -= entry_bytes(*entries.back());
            entries.pop_back();
        }
        if (entries.empty() || index > start + entries.size()) {
            if (!entries.empty()) {
                std::string upto;
                put_u64(upto, index - 1);
                write_record(rec_compact, upto);
                entries.clear();
                live_bytes = 0;
            }
            start = index;
        }
        for (nuraft::int32 i = 0; i < count; ++i) {
            const nuraft::int32 n = packed.get_int();
            auto b = nuraft::buffer::alloc((size_t) n);
            packed.get(b);
            auto e = nuraft::log_entry::deserialize(*b);
            ++appended_count;
            write_entry(start + entries.size(), *e);
            live_bytes += entry_bytes(*e);
            entries.push_back(std::move(e));
        }
        sync_or_die("applying a log pack");
    }

    static int64_t steady_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    void group_store::hold_for_snapshot(uint64_t snapshot_index) {
        // from the snapshot's own last entry: NuRaft needs its term to send the next
        snapshot_hold_from = snapshot_index;
        snapshot_hold_ms = steady_ms();
    }

    void group_store::compact_async(nuraft::ulong last_log_index,
                                    const nuraft::async_result<bool>::handler_type& when_done) {
        nuraft::ulong upto = last_log_index;
        uint64_t from = hold_from.load();
        // a snapshot sent within the last second: its member needs what comes after it
        if (const uint64_t s = snapshot_hold_from.load();
            s > 0 && steady_ms() - snapshot_hold_ms.load() < 1000 && (from == 0 || s < from))
            from = s;
        if (from > 0 && upto >= from) {
            upto = from - 1;
            const uint64_t cap = hold_cap.load();
            if (last_log_index > cap && upto < last_log_index - cap)
                upto = last_log_index - cap;
            if (upto < last_log_index)
                ++holds;
        }
        bool rc = compact_impl(upto, true);
        nuraft::ptr<std::exception> none;
        when_done(rc, none);
    }

    void group_store::install_next(nuraft::snapshot& snap, const std::string& xstate) {
        auto b = snap.serialize();
        barch::lock_guard l(m);
        std::string conf;
        // NuRaft takes the snapshot's configuration only when it's the newer one
        if (const auto theirs = snap.get_last_config()) {
            const bool newer = !config_bytes
                || nuraft::cluster_config::deserialize(*nuraft::buffer::clone(*config_bytes))->get_log_idx()
                       < theirs->get_log_idx();
            if (newer)
                conf = buffer_bytes(*theirs->serialize());
        }
        installing_at = snap.get_last_log_idx();
        installing_bytes.clear();
        put_u64(installing_bytes, installing_at);
        const std::string snapshot = buffer_bytes(*b);
        for (const std::string* part : std::initializer_list<const std::string*>{&xstate, &snapshot, &conf}) {
            put_u32(installing_bytes, (uint32_t) part->size());
            installing_bytes.append(*part);
        }
    }

    void group_store::clear_install() {
        barch::lock_guard l(m);
        installing_at = 0;
        installing_bytes.clear();
    }

    bool group_store::compact(nuraft::ulong last_log_index) {
        return compact_impl(last_log_index, false);
    }

    bool group_store::compact_impl(nuraft::ulong last_log_index, bool from_async) {
        barch::lock_guard l(m);
        if (!from_async && installing_at > 0 && installing_at == last_log_index) {
            // what the file says after this is what reading it back would say
            const std::string payload = std::move(installing_bytes);
            installing_at = 0;
            installing_bytes.clear();
            ++generation;               // a sync that began before this claims nothing
            write_record(rec_install, payload);
            apply_record(rec_install, (const uint8_t*) payload.data(), payload.size());
        } else {
            // A synchronous non-matching compaction means an earlier install never ran
            // (TODO 1167). An async compaction from a finishing local snapshot must leave
            // an armed leader-snapshot install intact (TODO 1286).
            if (!from_async) {
                installing_at = 0;
                installing_bytes.clear();
            }
            if (last_log_index < start)
                return true;
            std::string payload;
            put_u64(payload, last_log_index);
            write_record(rec_compact, payload);
            drop_through(last_log_index);
        }
        sync_or_die("compacting");
        barch::test::point("log_compacted", group);
        maybe_rewrite();
        return true;
    }

    bool group_store::flush() {
        barch::lock_guard l(m);
        const nuraft::ulong tail = start + entries.size() - 1;
        if (unsynced || (background && durable.load() < tail))
            sync_or_die("flushing");
        return true;
    }

    void group_store::save_state(const nuraft::srv_state& s) {
        auto b = s.serialize();
        barch::lock_guard l(m);
        write_record(rec_state, buffer_bytes(*b));
        state_bytes = nuraft::buffer::clone(*b);
        // a vote that isn't durable can be cast twice after a restart
        sync_or_die("saving the term and vote");
    }

    nuraft::ptr<nuraft::srv_state> group_store::read_state() const {
        barch::lock_guard l(m);
        if (!state_bytes)
            return nullptr;
        auto b = nuraft::buffer::clone(*state_bytes);
        return nuraft::srv_state::deserialize(*b);
    }

    void group_store::save_config(const nuraft::cluster_config& c) {
        auto b = c.serialize();
        barch::lock_guard l(m);
        write_record(rec_config, buffer_bytes(*b));
        config_bytes = nuraft::buffer::clone(*b);
        sync_or_die("saving the configuration");
    }

    nuraft::ptr<nuraft::cluster_config> group_store::load_config() const {
        barch::lock_guard l(m);
        if (!config_bytes)
            return nullptr;
        auto b = nuraft::buffer::clone(*config_bytes);
        return nuraft::cluster_config::deserialize(*b);
    }

    void group_store::save_self(int32_t server_id, const std::string& endpoint) {
        std::string payload;
        put_u32(payload, (uint32_t) server_id);
        payload.append(endpoint);
        barch::lock_guard l(m);
        write_record(rec_self, payload);
        self_id = server_id;
        self_endpoint = endpoint;
        sync_or_die("saving who this node is");
    }

    void group_store::save_snapshot(nuraft::snapshot& snap, const std::string* xstate) {
        auto b = snap.serialize();
        barch::lock_guard l(m);
        // Never regress a newer snapshot already installed on disk (e.g. an async
        // local snapshot finishing after a leader snapshot installed) - TODO 1286.
        if (snapshot_bytes) {
            auto cur = nuraft::snapshot::deserialize(*nuraft::buffer::clone(*snapshot_bytes));
            if (cur && cur->get_last_log_idx() > snap.get_last_log_idx())
                return;
        }
        if (xstate) {
            write_record(rec_xstate, *xstate);
            xstate_bytes = *xstate;
        }
        write_record(rec_snapshot, buffer_bytes(*b));
        snapshot_bytes = nuraft::buffer::clone(*b);
        sync_or_die("saving a snapshot's index");
    }

    void group_store::save_range(uint64_t from, uint64_t to) {
        std::string payload;
        put_u64(payload, from);
        put_u64(payload, to);
        barch::lock_guard l(m);
        write_record(rec_range, payload);
        range_from = from;
        range_to = to;
        has_range = true;
        sync_or_die("saving the group's shards");
    }

    bool group_store::range(uint64_t& from, uint64_t& to) const {
        barch::lock_guard l(m);
        if (!has_range) return false;
        from = range_from;
        to = range_to;
        return true;
    }

    void group_store::save_handoff(uint64_t from, uint64_t to, const std::string& line) {
        std::string payload;
        put_u64(payload, from);
        put_u64(payload, to);
        payload.append(line);
        barch::lock_guard l(m);
        write_record(rec_handoff, payload);
        range_from = from;
        range_to = to;
        has_range = true;
        handoff_line = line;
        sync_or_die("saving a hand-off");
    }

    void group_store::clear_handoff() {
        barch::lock_guard l(m);
        if (handoff_line.empty())
            return;
        std::string payload;
        put_u64(payload, range_from);
        put_u64(payload, range_to);
        write_record(rec_handoff, payload);
        // the run again as a range record, which a build without hand-off records reads
        write_record(rec_range, payload);
        handoff_line.clear();
        sync_or_die("finishing a hand-off");
    }

    std::string group_store::pending_handoff() const {
        barch::lock_guard l(m);
        return handoff_line;
    }

    void group_store::save_space(const std::string& name, uint64_t shards) {
        std::string payload;
        put_u64(payload, shards);
        payload.append(name);
        barch::lock_guard l(m);
        if (name == space_name && shards == space_shards)
            return;
        write_record(rec_space, payload);
        space_name = name;
        space_shards = shards;
        sync_or_die("saving the group's space");
    }

    bool group_store::space(std::string& name, uint64_t& shards) const {
        barch::lock_guard l(m);
        if (space_shards == 0) return false;
        name = space_name;
        shards = space_shards;
        return true;
    }

    std::string group_store::xstate() const {
        barch::lock_guard l(m);
        return xstate_bytes;
    }

    nuraft::ptr<nuraft::snapshot> group_store::last_snapshot() const {
        barch::lock_guard l(m);
        if (!snapshot_bytes)
            return nullptr;
        auto b = nuraft::buffer::clone(*snapshot_bytes);
        return nuraft::snapshot::deserialize(*b);
    }

    bool group_store::self(int32_t& server_id, std::string& endpoint) const {
        barch::lock_guard l(m);
        if (self_id < 0)
            return false;
        server_id = self_id;
        endpoint = self_endpoint;
        return true;
    }

    uint64_t group_store::file_bytes() const {
        barch::lock_guard l(m);
        return bytes;
    }

    uint64_t group_store::rewrites() const {
        barch::lock_guard l(m);
        return rewritten;
    }

    uint64_t group_store::metadata_bytes() const {
        uint64_t meta = sizeof(magic);
        if (self_id >= 0) meta += record_overhead + 4 + self_endpoint.size();
        if (state_bytes) meta += record_overhead + state_bytes->size();
        if (!xstate_bytes.empty()) meta += record_overhead + xstate_bytes.size();
        if (snapshot_bytes) meta += record_overhead + snapshot_bytes->size();
        if (has_range) {
            meta += record_overhead + 16;
            if (!handoff_line.empty()) meta += record_overhead + 16 + handoff_line.size();
        }
        if (space_shards > 0) meta += record_overhead + 8 + space_name.size();
        if (config_bytes) meta += record_overhead + config_bytes->size();
        if (start > 1) meta += record_overhead + 8;
        return meta;
    }

    void group_store::maybe_rewrite() {
        if (bytes > rewrite_floor && bytes > 2 * (live_bytes + metadata_bytes() + 4096))
            rewrite();
    }

    void group_store::rewrite() {
        ++generation;                   // a background sync of the old file claims nothing
        const std::string tmp = file + ".tmp";
        const int old = fd;
        const uint64_t old_bytes = bytes;
        fd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            barch::warn({"could not rewrite the raft log", file, "-", std::strerror(errno), "- keeping it as it is"});
            fd = old;
            return;
        }
        bytes = 0;
        if (!write_all(fd, magic, sizeof(magic))) {
            barch::warn({"could not rewrite the raft log", file, "-", std::strerror(errno), "- keeping it as it is"});
            ::close(fd);
            std::remove(tmp.c_str());
            fd = old;
            bytes = old_bytes;
            return;
        }
        bytes = sizeof(magic);
        if (self_id >= 0) {
            std::string me;
            put_u32(me, (uint32_t) self_id);
            me.append(self_endpoint);
            write_record(rec_self, me);
        }
        if (state_bytes) write_record(rec_state, buffer_bytes(*state_bytes));
        if (!xstate_bytes.empty()) write_record(rec_xstate, xstate_bytes);
        if (snapshot_bytes) write_record(rec_snapshot, buffer_bytes(*snapshot_bytes));
        if (has_range) {
            std::string r;
            put_u64(r, range_from);
            put_u64(r, range_to);
            write_record(rec_range, r);
            if (!handoff_line.empty()) {
                r.append(handoff_line);
                write_record(rec_handoff, r);
            }
        }
        if (space_shards > 0) {
            std::string sp;
            put_u64(sp, space_shards);
            sp.append(space_name);
            write_record(rec_space, sp);
        }
        if (config_bytes) write_record(rec_config, buffer_bytes(*config_bytes));
        if (start > 1) {
            std::string upto;
            put_u64(upto, start - 1);
            write_record(rec_compact, upto);
        }
        for (size_t i = 0; i < entries.size(); ++i)
            write_entry(start + i, *entries[i]);
        sync_or_die("rewriting");
        barch::test::point("log_rewrite_synced", group);
        if (barch::replace_file(tmp.c_str(), file.c_str()) != 0) {
            barch::warn({"could not rename the rewritten raft log over", file, "-", std::strerror(errno)});
            ::close(fd);
            std::remove(tmp.c_str());
            fd = old;
            bytes = old_bytes;
            return;
        }
        barch::test::point("log_rewrite_renamed", group);
        sync_dir(file);
        ::close(old);
        ++rewritten;
    }
}
