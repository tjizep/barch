//
// Created by linuxlite on 3/27/25.
//
#include <algorithm>
#include "hash_arena.h"
#include "replace_file.h"
#include "data_dir.h"

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <iterator>
#include <sstream>
#include <unistd.h>

#include "art/art.h"
#include "rpc/server.h"
#include "module.h"

void append(std::ostream &out, size_t page, const storage &s, const uint8_t *data) {
    if (out.fail()) {
        barch::err({std::runtime_error("out of disk space or device error").what(), __FILE__, __LINE__});
        return;
    }

    uint32_t size = 0;
    if (s.fragmentation > s.write_position) {
        abort_with("invalid write position or fragmentation");
    }
    writep(out, page); //8
    writep(out, s.fragmentation); //4
    writep(out, (uint32_t)0);//4
    writep(out, s.size);//4
    writep(out, s.ticker);//8
    writep(out, s.write_position);//4
    size = 0;
    writep(out, size);//4
    size = page_size; //8+4+4+4+8+4+4+page_size
    writep(out, size);
    //if (size)
    writep(out, data, size);
}


/// file io

bool arena::sync_file(const std::string &path) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        barch::err({"could not open", path, "to sync it:", std::strerror(errno)});
        return false;
    }
    const bool ok = ::fsync(fd) == 0;
    if (!ok)
        barch::err({"could not sync", path, ":", std::strerror(errno)});
    ::close(fd);
    return ok;
}

bool arena::sync_dir_of(const std::string &path) {
#ifdef _WIN32
    // NTFS journals the rename itself, and a directory can't be opened through
    // the crt to flush it anyway. MoveFileEx with MOVEFILE_WRITE_THROUGH, which
    // replace_file uses there, is the windows version of this step
    (void) path;
    return true;
#else
    auto dir = std::filesystem::path(path).parent_path().string();
    if (dir.empty())
        dir = ".";
    const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        barch::err({"could not open directory", dir, "to sync it:", std::strerror(errno)});
        return false;
    }
    const bool ok = ::fsync(fd) == 0;
    if (!ok)
        barch::err({"could not sync directory", dir, ":", std::strerror(errno)});
    ::close(fd);
    return ok;
#endif
}

bool arena::commit_wal(const std::string &file) {
    const std::string wal = file + ".wal";
    if (barch::replace_file(wal.c_str(), file.c_str()) != 0) {
        barch::err({"could not rename", wal, "into place:", std::strerror(errno)});
        return false;
    }
    return true;
}

namespace {
    /** a wal the save finished writing: it stamps the front last */
    bool wal_complete(const std::string &wal) {
        // not readp: that throws, and a wal that can't be read is only "not whole"
        const int fd = ::open(wal.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0)
            return false;
        uint64_t completed = 0;
        const bool read = ::pread(fd, &completed, sizeof(completed), 0) == (ssize_t) sizeof(completed);
        ::close(fd);
        return read && readable_storage_version(completed);
    }
    bool exists(const std::string &path) {
        std::error_code ec;
        return std::filesystem::exists(path, ec);
    }
}

void arena::recover_pair(const std::string &first, const std::string &second) {
    // the wals could be another process's save in progress, if it holds the
    // directory and this one doesn't - TODO 571
    if (std::string why; !barch::data_dir_held(why))
        return;
    const std::string first_wal = first + ".wal", second_wal = second + ".wal";
    const bool have_first = exists(first_wal), have_second = exists(second_wal);
    if (!have_first && !have_second)
        return;
    if (!have_first && wal_complete(second_wal)) {
        if (commit_wal(second))
            barch::log({"finished a save that stopped between its renames:", second});
    } else {
        // a save that didn't get to a rename. The pair on disk is the last whole one
        std::remove(first_wal.c_str());
        std::remove(second_wal.c_str());
    }
    sync_dir_of(first);
}

bool arena::base_hash_arena::write_wal(const std::string &filename,
                                       const std::function<void(std::ostream &)> &extra) const {
    if (log_saving_messages == 1)
        barch::log({"writing to " + filename});
    const std::string wal_filename = filename + ".wal";
    std::remove(wal_filename.c_str()); // remove wal if its existing
    std::ofstream out{wal_filename, std::ios::out | std::ios::binary}; // the wal file is truncated if it exists
    if (!out.is_open()) {
        barch::err({"could not open", wal_filename, __FILE__, __LINE__});
        return false;
    }

    if (!send(out, extra, false)) {
        out.close();
        std::remove(wal_filename.c_str());
        return false;
    }
    out.seekp(0);
    uint64_t completed = storage_version;
    writep(out, completed);
    out.flush();
    out.close();
    // the stamp says "whole", so it has to be on the device before anything
    // renames the file on the strength of it
    if (out.fail() || !sync_file(wal_filename)) {
        barch::err({"could not write", wal_filename, __FILE__, __LINE__});
        std::remove(wal_filename.c_str());
        return false;
    }
    return true;
}

bool arena::base_hash_arena::save(const std::string &filename,
                                  const std::function<void(std::ostream &)> &extra) const {
    // the rename replaces the old file in one step, so there's no backup to keep
    if (!write_wal(filename, extra) || !commit_wal(filename) || !sync_dir_of(filename))
        return false;
    if (log_saving_messages == 1)
        barch::log({"completed writing to " + filename});
    return true;
}


bool arena::base_hash_arena::send(std::ostream &out, const std::function<void(std::ostream &)> &extra, bool write_version) const {
    uint64_t completed = write_version ? (int)storage_version : 0;
    size_t size = hidden_arena.size();
    writep(out, completed);
    writep(out, max_accessible_page());
    writep(out, last_allocated);
    writep(out, free_pages);
    writep(out, top);
    extra(out);
    writep(out, size);
    if (out.fail()) {
        return false;
    }
    size_t record_pos = 0;
    iterate_arena([&](size_t page, const size_t &) {
        if (free_address_list.contains(page)) {
            abort_with("free page accounting error");
        }
        const storage& s = *(const storage*)get_page_data({page, page_size - sizeof(storage), nullptr},false);
        append(out, page, s, get_page_data({page, 0, nullptr},false));
        ++record_pos;
    });
    if (log_loading_messages == 1) {
        barch::log({"saved [",record_pos,"] out of [",size,"] pages"});
        barch::log({"memory used by data",(double)statistics::logical_allocated()/(1024.0*1024.0),"MB"});
    }
    if (out.fail()) {
        barch::err({std::runtime_error("out of disk space or device error").what(), __FILE__, __LINE__});
        return false; // usually disk full at this stage
    }

    return true;
}

void arena::base_hash_arena::write_layout(std::ostream &out,
                                         const std::function<void(std::ostream &)> &middle) const {
    uint64_t completed = (int) storage_version;
    writep(out, completed);
    write_header(out);
    middle(out);
    heap::vector<size_t> pages;
    pages.reserve(hidden_arena.size());
    for (const auto &kv : hidden_arena)
        pages.push_back(kv.first);
    std::sort(pages.begin(), pages.end());
    size_t size = pages.size();
    writep(out, size);
    for (size_t page : pages) {
        const storage& s = *(const storage*)get_page_data({page, page_size - sizeof(storage), nullptr}, false);
        // append()'s record, up to where the bytes would start
        writep(out, page);
        writep(out, s.fragmentation);
        writep(out, (uint32_t)0);
        writep(out, s.size);
        writep(out, s.ticker);
        writep(out, s.write_position);
    }
}

void arena::base_hash_arena::write_header(std::ostream &out) const {
    writep(out, max_accessible_page());
    writep(out, last_allocated);
    writep(out, free_pages);
    writep(out, top);
}

bool arena::base_hash_arena::stream_retrieve(base_hash_arena &arena, std::istream &in,
                                             const std::function<void(std::istream &)> &extra) {
    size_t max_address_accessed = 0;
    readp(in, max_address_accessed);
    readp(in, arena.last_allocated);
    readp(in, arena.free_pages);
    readp(in, arena.top);
    if (in.fail()) {
        barch::err({"streamed arena header could not be read"});
        return false;
    }
    extra(in);
    uint64_t count = 0;
    readp(in, count);
    if (in.fail()) {
        barch::err({"streamed arena state could not be read"});
        return false;
    }
    for (uint64_t i = 0; i < count; ++i) {
        uint64_t page = 0, ticker = 0, physical = 0, logical = 0;
        uint32_t wp = 0, size = 0, fragmentation = 0;
        readp(in, page);
        readp(in, wp);
        readp(in, size);
        readp(in, fragmentation);
        readp(in, ticker);
        readp(in, physical);
        readp(in, logical);
        if (in.fail() || page > max_address_accessed || arena.hidden_arena.contains(page) ||
            wp > (uint32_t) (page_size - sizeof(storage)) || fragmentation > wp) {
            barch::err({"streamed page record is not valid", page});
            return false;
        }
        // a fresh mapping is zeros, so only what was written needs copying
        uint8_t* data = arena.get_alloc_page_data({page, 0, nullptr}, page_size);
        if (wp)
            readp(in, data, wp);
        if (in.fail()) {
            barch::err({"streamed page could not be read", page});
            return false;
        }
        storage& ps = *(storage*) arena.get_page_data({page, page_size - sizeof(storage), nullptr}, true);
        ps.clear();
        ps.write_position = wp;
        ps.size = size;
        ps.fragmentation = fragmentation;
        ps.ticker = ticker;
        ps.physical = physical;
        ps.logical = logical;
        arena.hidden_arena[page] = page;
        arena.max_allocated_page = std::max<size_t>(arena.max_allocated_page, page);
    }
    arena.reconcile_free_list();
    return true;
}

bool arena::base_hash_arena::stream_load(std::istream &in, const std::function<void(std::istream &)> &extra) {
    // Stage into a separate arena so a failed load never truncates a live
    // file-backed mapping or clears this->backing_path - TODO 1222.
    base_hash_arena anew_one;
    anew_one.set_check_mem(this->is_check_mem());
    anew_one.set_backing_space(this->get_backing_space());
    const bool staged = this->is_file_backed();
    const std::string live_name = this->get_backing_name();
    const std::string live_path = this->get_backing_path();
#ifdef _WIN32
    anew_one.set_backing_name(staged ? std::string{} : live_name);
#else
    anew_one.set_backing_name(staged ? live_name + ".load" : live_name);
#endif
    if (stream_retrieve(anew_one, in, extra)) {
#ifndef _WIN32
        if (staged && !anew_one.backing_path.empty()) {
            const std::string stage_path = anew_one.backing_path;
            if (barch::replace_file(stage_path.c_str(), live_path.c_str()) != 0) {
                barch::err({"could not move staged arena file into place:", stage_path, std::strerror(errno)});
                std::remove(stage_path.c_str());
                return false;
            }
            anew_one.backing_name = live_name;
            anew_one.backing_path = live_path;
        } else if (staged) {
            anew_one.backing_name = live_name;
        }
#else
        if (staged) {
            anew_one.backing_name = live_name;
        }
#endif
        *this = std::move(anew_one);
        return true;
    }
#ifndef _WIN32
    if (staged && !anew_one.backing_path.empty()) {
        std::remove(anew_one.backing_path.c_str());
    }
#endif
    return false;
}

bool arena::base_hash_arena::arena_read(base_hash_arena &arena, const std::function<void(std::istream &)> &extra,
                                        const std::string &filename) {
    std::ifstream in{filename, std::ios::in | std::ios::binary};
    if (!in.is_open()) {
        if (log_loading_messages == 1)
            barch::err({std::runtime_error("file could not be opened").what(), __FILE__, __LINE__});
        return false;
    }
    if (log_loading_messages == 1)
        barch::log({"reading from", filename});
    in.seekg(0, std::ios::end);
    //uint64_t eof = in.tellg();
    in.seekg(0, std::ios::beg);
    // a file that fails its own checks is not loaded, and the caller keeps the
    // arena it had. This used to be ignored, so a half read arena replaced it
    // and the load said it worked - TODO 476
    if (!arena_retrieve(arena, in, extra))
        return false;
    if (log_loading_messages == 1)
        barch::log({"complete reading from", filename});
    return true;
}

bool arena::base_hash_arena::arena_retrieve(base_hash_arena &arena, std::istream& in, const std::function<void(std::istream &)> &extra) {
    uint64_t completed = 0;
    size_t size = 0;
    readp(in, completed);
    if (!readable_storage_version(completed)) {
        barch::err({std::runtime_error("data format is invalid").what(), __FILE__, __LINE__});

        return false;
    }
    size_t max_address_accessed;
    readp(in, max_address_accessed);
    if (in.fail()) {
        barch::err({std::runtime_error("data could not be accessed").what(), __FILE__, __LINE__});
        return false;
    }
    readp(in, arena.last_allocated);
    // TODO: the free page list is never recovered - although the count is correct
    readp(in, arena.free_pages);
    readp(in, arena.top);
    extra(in);
    //uint64_t where = 0;

    size = 0;
    readp(in, size);
    // TODO: the free page list is never recovered
    bool oom = false;
    for (size_t i = 0; i < size; i++) {
        storage s{};
        size_t page = 0;
        if (arena.is_check_mem() && (statistics::logical_allocated() > barch::get_max_module_memory() || heap::get_physical_memory_ratio() > 0.99)) {
            //arena.clear();
            //return false;
            oom = true;
        }
        uint32_t bsize = 0;

        readp(in, page);
        if (page > max_address_accessed) {
            barch::err({"invalid page"});
            return false;
        }
        if (arena.hidden_arena.contains(page)) {
            barch::err({"invalid page - already loaded"});
            return false;
        }
        readp(in, s.fragmentation);
        uint32_t mods = 0;
        readp(in, mods);
        readp(in, s.size);
        readp(in, s.ticker);
        readp(in, s.write_position);
        readp(in, bsize);
        if (in.fail() || bsize != 0) {
            barch::err({"invalid shard file page header"});
            return false;
        }
        if (s.write_position > (uint32_t) (page_size - sizeof(storage)) || s.fragmentation > s.write_position) {
            barch::err({"invalid write position or fragmentation in shard file"});
            return false;
        }

        readp(in, bsize);
        if (in.fail() || bsize != page_size) {
            barch::err({"invalid page size in shard file"});
            return false;
        }
        uint8_t* data = arena.get_alloc_page_data({page, 0, nullptr}, bsize);
        readp(in, data, bsize);
        arena.hidden_arena[page] = page;
        arena.max_allocated_page = std::max<size_t>(arena.max_allocated_page, page);
        if (in.fail()) {
            barch::err({std::runtime_error("file could not be accessed").what(), __FILE__, __LINE__});
            return false;
        }
        storage& ps = *(storage*)arena.get_page_data({page,LPageSize,nullptr}, false);
        ps.lru = lru_list::iterator();
    };

    if (!in.eof() && in.fail()) {
        barch::err({std::runtime_error("data could not be accessed").what(), __FILE__, __LINE__});
        return false;
    }
    arena.reconcile_free_list();
    if (log_loading_messages == 1) {
        barch::log({"loaded [",size,"] pages"});
        barch::log({"complete reading from stream"});
        if (oom) {
            barch::log({"loading module or server out of memory"});
        }
    }
    return true;
}


bool arena::base_hash_arena::load(const std::string &filename, const std::function<void(std::istream &)> &extra) {
    // Stage into a separate arena so a failed load never truncates a live
    // file-backed mapping or clears this->backing_path - TODO 1222.
    base_hash_arena anew_one;
    anew_one.set_check_mem(this->is_check_mem());
    anew_one.set_backing_space(this->get_backing_space());
    const bool staged = this->is_file_backed();
    const std::string live_name = this->get_backing_name();
    const std::string live_path = this->get_backing_path();
#ifdef _WIN32
    anew_one.set_backing_name(staged ? std::string{} : live_name);
#else
    anew_one.set_backing_name(staged ? live_name + ".load" : live_name);
#endif
    if (arena_read(anew_one, extra, filename)) {
#ifndef _WIN32
        if (staged && !anew_one.backing_path.empty()) {
            const std::string stage_path = anew_one.backing_path;
            if (barch::replace_file(stage_path.c_str(), live_path.c_str()) != 0) {
                barch::err({"could not move staged arena file into place:", stage_path, std::strerror(errno)});
                std::remove(stage_path.c_str());
                return false;
            }
            anew_one.backing_name = live_name;
            anew_one.backing_path = live_path;
        } else if (staged) {
            anew_one.backing_name = live_name;
        }
#else
        if (staged) {
            anew_one.backing_name = live_name;
        }
#endif
        *this = std::move(anew_one); // only update if successful
        return true;
    }
#ifndef _WIN32
    if (staged && !anew_one.backing_path.empty()) {
        std::remove(anew_one.backing_path.c_str());
    }
#endif
    return false;
}

/*
 * The snapshot beside a mapped arena - TODO 262. See hash_arena.h for what it is
 * for; this is the format.
 *
 * The completion stamp is written last and to the front, the way `save` already
 * does it: a file that was cut short still has a zero there and is refused rather
 * than half believed. Written to a temporary and renamed, so a reader never sees a
 * partial one at all.
 */
std::atomic<uint64_t>& arena::mapped_count() {
    static std::atomic<uint64_t> n{0};
    return n;
}

namespace {
    // "BARCHT". It was "BARCHS" before the pair token - TODO 510. A snapshot
    // from then has no token, so it's refused and the shard file is loaded
    constexpr uint64_t snapshot_stamp = 0x424152434854ull;

    std::string snapshot_path_of(const std::string& arena_path) {
        return arena_path + ".meta";
    }
}

bool arena::base_hash_arena::save_snapshot(const std::function<void(std::ostream &)> &extra,
                                           uint64_t pair) const {
    if (backing_path.empty() || page_data == nullptr)
        return false;
    const std::string path = snapshot_path_of(backing_path);
    const std::string tmp = path + ".wal";
    std::remove(tmp.c_str());
    /*
     * The pages first - TODO 510. They're a MAP_SHARED mapping nothing else
     * syncs, and the kernel writes dirty pages back in whatever order it likes.
     * A `.meta` on disk ahead of them would map stale pages back as current.
     */
    if (::msync(page_data, page_data_size, MS_SYNC) != 0) {
        barch::err({"could not sync the arena", backing_path, "before its snapshot:",
                    std::strerror(errno)});
        return false;
    }
    std::ofstream out{tmp, std::ios::out | std::ios::binary};
    if (!out.is_open()) {
        barch::err({"could not write the arena snapshot", tmp});
        return false;
    }
    uint64_t completed = 0;
    writep(out, completed);
    uint64_t version = storage_version;
    uint64_t psize = page_size;
    uint64_t bytes = page_data_size;
    writep(out, version);
    writep(out, psize);
    writep(out, bytes);
    writep(out, pair);
    uint64_t w_top = top, w_free = free_pages, w_max = max_allocated_page, w_last = last_allocated;
    writep(out, w_top);
    writep(out, w_free);
    writep(out, w_max);
    writep(out, w_last);
    // the same allocator state the shard file carries, through the same writer
    extra(out);
    uint64_t count = hidden_arena.size();
    writep(out, count);
    for (const auto& [at, value] : hidden_arena) {
        uint64_t a = at, v = value;
        writep(out, a);
        writep(out, v);
    }
    if (out.fail()) {
        barch::err({"could not write the arena snapshot", tmp});
        out.close();
        std::remove(tmp.c_str());
        return false;
    }
    out.seekp(0);
    completed = snapshot_stamp;
    writep(out, completed);
    out.flush();
    out.close();
    if (out.fail()) {
        barch::err({"could not write the arena snapshot", tmp});
        std::remove(tmp.c_str());
        return false;
    }
    // synced before the rename, and the rename replaces rather than following a
    // remove: a crash can't leave a name pointing at bytes that never got there
    if (!sync_file(tmp) || barch::replace_file(tmp.c_str(), path.c_str()) != 0 || !sync_dir_of(path)) {
        barch::err({"could not put the arena snapshot", path, "in place"});
        std::remove(tmp.c_str());
        return false;
    }
    return true;
}

bool arena::base_hash_arena::load_snapshot(const std::function<void(std::istream &)> &extra) {
    if (!wants_backing())
        return false;
    auto dir = barch::get_arena_dir(backing_space);
    const std::string arena_file = dir + "/" + backing_name + ".arena";
    const std::string path = snapshot_path_of(arena_file);

    std::ifstream file{path, std::ios::in | std::ios::binary};
    if (!file.is_open())
        return false;
    /*
     * Read once. Whatever happens next - mapped, refused, or a crash a second
     * later - this file has had its one chance, and start-up after a crash finds
     * nothing to trust.
     *
     * Read into memory and close before removing it: windows won't delete a file
     * that is still open, and mingw's ifstream doesn't ask for FILE_SHARE_DELETE,
     * so removing it while the stream lived would leave the .meta on disk - TODO 599
     */
    std::string blob((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    file.close();
    std::remove(path.c_str());
    std::istringstream in{blob, std::ios::in | std::ios::binary};

    uint64_t completed = 0, version = 0, psize = 0, bytes = 0, pair = 0;
    readp(in, completed);
    if (completed != snapshot_stamp)
        return false;                            // cut short, or not one of ours
    readp(in, version);
    readp(in, psize);
    readp(in, bytes);
    readp(in, pair);
    if (version != (uint64_t) storage_version || psize != (uint64_t) page_size || bytes == 0 || bytes % page_size != 0)
        return false;                            // a different build wrote it or corrupt size

    struct stat st{};
    if (::stat(arena_file.c_str(), &st) != 0 || (uint64_t) st.st_size < bytes)
        return false;                            // the pages it describes are not there

    uint64_t w_top = 0, w_free = 0, w_max = 0, w_last = 0;
    readp(in, w_top);
    readp(in, w_free);
    readp(in, w_max);
    readp(in, w_last);
    extra(in);
    uint64_t count = 0;
    readp(in, count);
    if (in.fail())
        return false;
    const auto pos = in.tellg();
    if (pos < 0 || (size_t) pos > blob.size())
        return false;
    const size_t remaining = blob.size() - (size_t) pos;
    if (count > remaining / (sizeof(uint64_t) * 2))
        return false;
    hash_type restored;
    restored.reserve(count);
    for (uint64_t i = 0; i < count; ++i) {
        uint64_t a = 0, v = 0;
        readp(in, a);
        readp(in, v);
        restored[a] = v;
    }
    if (in.fail())
        return false;

    // nothing has been changed until here, so a refusal above costs only the load
    // that was going to happen anyway
    // clear() drops the mapping and the path but keeps the name, which is
    // configuration rather than state
    clear();
    if (!prepare_backing(false)) {
        return false;
    }
    int fd = ::open(backing_path.c_str(), O_RDWR);
    if (fd < 0) {
        close_backing();
        return false;
    }
    auto* mapped = (uint8_t*) mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ::close(fd);
    if (mapped == MAP_FAILED) {
        close_backing();
        return false;
    }
    page_data = mapped;
    page_data_size = bytes;
    page_data_named = true;                  // MAP_SHARED on the arena file, and it
    update_usage_stats((int64_t) bytes);     // stays that whatever config says later
    top = w_top;
    free_pages = w_free;
    max_allocated_page = w_max;
    last_allocated = w_last;
    hidden_arena = std::move(restored);
    snapshot_pair = pair;
    // derived, so it is rebuilt rather than stored
    reconcile_free_list();
    page_modifications::inc_all_tickers();
    ++mapped_count();
    return true;
}
