//
// Created by linuxlite on 3/27/25.
//

#ifndef HASH_ARENA_H
#define HASH_ARENA_H
#include "logical_address.h"
#include <fstream>
#include <stdexcept>
#include <utility>
#include <page_modifications.h>
#include <unordered_set>
#include <ankerl/unordered_dense.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstdlib>
#include <cstring>
#include <atomic>
#include <memory>
#include <mutex>
#include "configuration.h"
#include "lzr_log.h"
#include "sastam.h"

namespace arena {
    /**
     * How many arenas mapped their pages back instead of loading them - TODO 262.
     * Counted rather than logged per arena: a default server is 694 of them, and a
     * line each is 694 lines into whatever start-up's stdout happens to be. When
     * that is a pipe nobody is draining yet, the writer blocks and the server never
     * finishes starting, which is exactly what happened.
     */
    std::atomic<uint64_t>& mapped_count();

#if defined(__SANITIZE_THREAD__)
#  define BARCH_ARENA_TSAN 1
#elif defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define BARCH_ARENA_TSAN 1
#  endif
#endif
    /*
     * mremap(MREMAP_MAYMOVE) for an anonymous mapping - TODO 638. TSan doesn't see
     * mremap (libtsan.so.2 intercepts mmap and munmap only), so a mapping the kernel
     * moves keeps whatever TSan last saw at its new address, such as a finished
     * thread's stack, and the arena's writes there get reported as races with that
     * thread. Under TSan the move is made with calls it does see.
     */
    /*
     * memcpy into a fresh anonymous mapping, leaving out the system pages that are all
     * zero - TODO 824. The new mapping reads as zeros already, and writing them makes
     * the pages resident again. Pages the sweeps gave back with MADV_DONTNEED read as
     * zeros, so a plain copy would take back all the RAM they freed. Reading such a
     * page maps the kernel's zero page and costs no RAM.
     */
    inline void copy_into_fresh(uint8_t* to, const uint8_t* from, size_t n) {
        const auto sys_page = (size_t) ::sysconf(_SC_PAGESIZE);
        for (size_t at = 0; at < n; at += sys_page) {
            const size_t len = std::min(sys_page, n - at);
            const uint8_t* q = from + at;
            if (q[0] == 0 && (len == 1 || memcmp(q, q + 1, len - 1) == 0)) continue;
            memcpy(to + at, q, len);
        }
    }

    inline void* remap_anonymous(void* old, size_t old_size, size_t new_size) {
#ifndef BARCH_ARENA_TSAN
        // test knob, TODO 644: move every time, the way Windows' mremap does, so a
        // pointer kept across a remap fails here too
        static const bool always_move = std::getenv("BARCH_TEST_REMAP_MOVES") != nullptr;
        if (!always_move)
            return mremap(old, old_size, new_size, MREMAP_MAYMOVE);
#endif
        void* p = mmap(nullptr, new_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) return p;
        copy_into_fresh((uint8_t*) p, (const uint8_t*) old, std::min(old_size, new_size));
        munmap(old, old_size);
        return p;
    }

    /*
     * Saving a file so it survives a power cut, not just a crash - TODO 464.
     *
     * A save is written to `<file>.wal`, synced, and renamed over `<file>`. The
     * rename is only durable once the directory holding it is synced too, so
     * that's a separate step the caller takes at the point it needs it.
     */
    /** fsync `path`'s own data. false and a logged error when it can't */
    bool sync_file(const std::string& path);
    /** fsync the directory `path` is in, so names made or changed there stay */
    bool sync_dir_of(const std::string& path);
    /** rename `<file>.wal` over `file`. false and a logged error when it can't */
    bool commit_wal(const std::string& file);
    /**
     * Put a shard's two files back into one save before they're read or written
     * again - TODO 464. `first` is the file a save renames first. A save writes
     * and syncs both wal files before it renames either, and syncs the directory
     * after every step, so the one state where the pair on disk is split is a
     * missing `first` wal beside a whole `second` wal: the crash came between
     * the two renames, and renaming `second` finishes the save. Any other wal
     * is from a save that never got as far as a rename, and is deleted.
     */
    void recover_pair(const std::string& first, const std::string& second);

    typedef std::unordered_set<size_t> address_set;
    typedef heap::allocator<std::pair<size_t, size_t> > allocator_type;
    typedef ankerl::unordered_dense::map<
            size_t
            , size_t
            , ankerl::unordered_dense::hash<size_t>
            , std::equal_to<size_t>
            , allocator_type> hash_type;
    /*
     * Page data is always mapped - TODO 347.
     *
     * There used to be a second mode where `page_data` came from malloc and
     * realloc, chosen by `use_vmm_memory`. It is gone, along with the setting:
     * the two modes shared every release path, so `clear()` had to know which
     * kind of block it held, `reallocate()` existed only to convert between
     * them, and both conversions called `free()` or `realloc()` on a pointer
     * that could have come from `mmap` once arena files arrived. Three of the
     * counter bugs in TODO 345 and 346 were in those branches, and none of them
     * was reachable in the mode anybody runs.
     */
    /**
     * Which pages the CoW map holds a copy of - TODO 416.
     *
     * It was a std::vector<bool>, written from the read path under a shared
     * latch. Two readers touching pages whose bits share a word lost each
     * other's stores, and the bit was set before the page was copied, so a
     * second reader could see it and read a page that was still zeros. Each
     * page gets its own atomic now, set only once the copy is done, and the
     * copy itself runs under `copying` so two first touches of one page
     * don't both write it.
     *
     * Resizing is only done by a writer - begin, or an allocation that grows
     * the CoW map - and a writer holds the shard latch exclusively, so no
     * reader is looking at the array while it is replaced.
     */
    struct cow_flags {
        cow_flags() = default;
        cow_flags(const cow_flags &other) { *this = other; }
        cow_flags(cow_flags &&other) noexcept { *this = std::move(other); }
        cow_flags &operator=(const cow_flags &other) {
            if (this == &other) return *this;
            clear();
            resize(other.n);
            for (size_t i = 0; i < n; ++i)
                if (other.test(i)) set(i);
            return *this;
        }
        cow_flags &operator=(cow_flags &&other) noexcept {
            if (this == &other) return *this;
            flags = std::move(other.flags);
            n = other.n;
            other.n = 0;
            return *this;
        }
        [[nodiscard]] size_t size() const { return n; }
        [[nodiscard]] bool test(size_t i) const {
            return flags[i].load(std::memory_order_acquire) != 0;
        }
        void set(size_t i) const { flags[i].store(1, std::memory_order_release); }
        /** keeps what is already set */
        void resize(size_t to) {
            if (to <= n) return;
            std::unique_ptr<std::atomic<uint8_t>[]> grown(new std::atomic<uint8_t>[to]);
            for (size_t i = 0; i < to; ++i)
                grown[i].store(i < n ? flags[i].load(std::memory_order_relaxed) : 0,
                               std::memory_order_relaxed);
            flags = std::move(grown);
            n = to;
        }
        void clear() {
            flags.reset();
            n = 0;
        }
        std::mutex &copying() const { return copy_mutex; }
    private:
        std::unique_ptr<std::atomic<uint8_t>[]> flags{};
        size_t n{0};
        mutable std::mutex copy_mutex{};
    };

    struct base_hash_arena {
    protected:

        hash_type hidden_arena{};
        address_set free_address_list{};
        /*
         * Pages freed since the last `release_free_pages` - TODO 824. A hint, not
         * state: a rollback can put a page back in use without taking it out of
         * here, so the release checks each page is still free before dropping it.
         */
        address_set unreleased{};
        heap::std_vector<size_t> buffered_free{};
        size_t top = max_top;
        size_t free_pages = top;
        size_t max_allocated_page = 0;
        size_t last_allocated = 0;
        uint8_t *page_data{nullptr};
        /*
         * Whether `page_data` is the arena file's mapping - TODO 345.
         *
         * `heap::named_vmm_allocated` has to move with the mapping it describes,
         * and `is_file_backed()` cannot decide that: it asks whether a backing
         * path exists, while `wants_backing()` re-reads `arena_map` from the live
         * configuration on every allocation. `CONFIG SET arena_map off` is
         * allowed at runtime, so an arena can hold a file mapping and then take
         * an anonymous branch, or the reverse. This says what was actually
         * mapped, set where the mapping is made and cleared where it is given up.
         */
        bool page_data_named{false};
        /**
         * The token of the snapshot this arena was mapped back from, or 0 when it
         * came from anywhere else - TODO 510. A shard's two arenas are only a pair
         * when this matches, so a shard checks it after loading both.
         */
        uint64_t snapshot_pair{0};

        /**
         * Every change to what this arena holds goes through here - TODO 346.
         *
         * The three counters move together or they drift apart, and they had:
         * the realloc branch of `alloc_main` decremented `heap::allocated`
         * alone and then incremented both it and `heap::vmm_allocated`, so vmm
         * gained the old size on every grow, and `clear()` gave a malloc'd
         * block back to `allocated` only, so vmm kept it. One place to change
         * all three is the only way that stays true as paths are added.
         *
         * `delta` is signed because half the callers are giving memory back.
         * The named subtotal follows `page_data_named`, so set that flag before
         * calling when a mapping becomes the file's and clear it before calling
         * when it stops being - the overload taking `named` is for the CoW
         * mappings, which are always anonymous whatever `page_data` happens to
         * be.
         *
         * Worth knowing: `vmm_allocated` counts malloc'd page data too, because
         * the realloc path has always added it there. That is not changed here -
         * it is only made symmetric, so what goes in comes back out.
         */
        void update_usage_stats(int64_t delta, bool named) {
            if (delta >= 0) {
                const auto d = (uint64_t) delta;
                heap::resize_accounting(0, d);
                heap::vmm_allocated += d;
                if (named)
                    heap::named_vmm_allocated += d;
            } else {
                const auto d = (uint64_t) -delta;
                heap::resize_accounting(d, 0);
                heap::vmm_allocated -= d;
                if (named)
                    heap::named_vmm_allocated -= d;
            }
        }
        void update_usage_stats(int64_t delta) {
            update_usage_stats(delta, page_data_named);
        }

        size_t cow_size{0};
        mutable uint8_t *cow{nullptr};
        size_t page_data_size{0};
        mutable cow_flags modified{};
        /*
         * The page table as it stood at begin, put back by rollback - TODO 417.
         * Pages allocated or freed inside a transaction change these, and a
         * rollback that only dropped the CoW map left them changed: a page freed
         * in the transaction stayed free while the restored tree still used it.
         * page_data needs nothing, since nothing writes it until commit.
         */
        struct table_state {
            hash_type hidden_arena{};
            address_set free_address_list{};
            heap::std_vector<size_t> buffered_free{};
            size_t top{0};
            size_t free_pages{0};
            size_t max_allocated_page{0};
            size_t last_allocated{0};
        };
        std::unique_ptr<table_state> at_begin{};
        mutable size_t cow_alllocated{};
        bool borrowed{false};
        bool opt_check_mem = true;
        /*
         * Backing this arena's pages with a named file rather than anonymous memory
         * - TODO 239. `backing_name` is what the file is called; it is configuration
         * and survives a clear, so re-allocating maps the same file again. The fd is
         * state and does not: it is closed with the mapping.
         *
         * The file is where the pages live while running and is not read back
         * afterwards - the shard file is what an arena is rebuilt from, and it is
         * the one with a version, a completion stamp and an atomic rename behind it.
         * TODO 262 is what it would take to trust this one.
         */
        std::string backing_name{};
        std::string backing_path{};
        /** decorated space name, so this arena can ask what its own space wants */
        std::string backing_space{};

        void reconcile_free_list() {
            free_address_list.clear();
            if (empty()) return;
            for (size_t p = 1; p <= max_accessible_page(); ++p) {
                if (!hidden_arena.contains(p)) {
                    free_address_list.insert(p);
                }
            }
        }
        void recover_free(size_t at) {
            if (!is_free(at)) {
                throw std::runtime_error("page not free");
            }
            if (at > max_logical_address()) {
                free_pages += at - max_logical_address();
                top = at;
            }
            if (!has_free()) {
                throw std::runtime_error("no free pages available");
            }
            hidden_arena[at] = {};
            unreleased.erase(at);
            max_allocated_page = std::max<size_t>(at, max_allocated_page);
            --free_pages;
        }
        /*
         * Whether page_data may be dropped now - TODO 824. Not while a CoW map is
         * up: a BEGIN-time view and a save's frozen view read page_data itself,
         * and a page or a value freed since is still in theirs. Not for a borrowed
         * mapping either, which belongs to the lender.
         */
        [[nodiscard]] bool may_release() const {
            return page_data != nullptr && cow == nullptr && !borrowed;
        }
        /** MADV_DONTNEED on the whole system pages inside [pos, pos + len) of page_data */
        size_t release_bytes(size_t pos, size_t len) {
            if (pos >= page_data_size) return 0;
            len = std::min(len, page_data_size - pos);
            const auto sys_page = (uintptr_t) ::sysconf(_SC_PAGESIZE);
            if (sys_page == 0) return 0;
            const auto from = ((uintptr_t) page_data + pos + sys_page - 1) / sys_page * sys_page;
            const auto to = ((uintptr_t) page_data + pos + len) / sys_page * sys_page;
            if (to <= from) return 0;
            if (::madvise((void *) from, to - from, MADV_DONTNEED) != 0) return 0;
            statistics::vmm_bytes_released += to - from;
            return to - from;
        }

    public:
        base_hash_arena(const base_hash_arena &other) {
            *this = other;
        };

        base_hash_arena(base_hash_arena &&other) noexcept {
            *this = std::move(other);
        };

        base_hash_arena &operator=(base_hash_arena &&other) {
            if (this != &other) {
                this->clear();
                hidden_arena = std::move(other.hidden_arena);
                free_address_list = std::move(other.free_address_list);
                unreleased = std::move(other.unreleased);
                buffered_free = std::move(other.buffered_free);
                top = other.top;
                free_pages = other.free_pages;
                max_allocated_page = other.max_allocated_page;
                last_allocated = other.last_allocated;
                page_data = other.page_data;
                page_data_size = other.page_data_size;
                page_data_named = other.page_data_named;
                snapshot_pair = other.snapshot_pair;
                modified = std::move(other.modified);
                cow = other.cow;
                cow_size = other.cow_size;
                cow_alllocated = other.cow_alllocated;
                at_begin = std::move(other.at_begin);
                borrowed = other.borrowed;
                opt_check_mem = other.opt_check_mem;
                backing_name = std::move(other.backing_name);
                backing_path = std::move(other.backing_path);
                backing_space = std::move(other.backing_space);
                other.backing_name.clear();
                other.backing_path.clear();
                other.backing_space.clear();
                other.page_data = nullptr;
                other.page_data_size = 0;
                other.page_data_named = false;
                // Clear cow and borrowed on source before other.clear() so it
                // does not munmap the transferred mappings - TODO 1226.
                other.cow = nullptr;
                other.cow_size = 0;
                other.cow_alllocated = 0;
                other.borrowed = false;

                other.clear();

            }
            return *this;
        };

        base_hash_arena &operator=(const base_hash_arena &other) {
            if (this != &other) {
                this->clear();
                backing_name = other.backing_name;
                backing_space = other.backing_space;
                opt_check_mem = other.opt_check_mem;
                if (other.page_data_size) {
                    if (!alloc_page_data(other.page_data_size)) {
                        throw_exception<std::runtime_error>("could not allocate arena copy");
                    }
                    memcpy(page_data, other.page_data, other.page_data_size);
                }
                if (other.cow_size) {
                    alloc_cow(other.cow_size);
                    memcpy(cow, other.cow, other.cow_size);
                    modified = other.modified;
                    cow_alllocated = other.cow_alllocated;
                }
                top = other.top;
                free_pages = other.free_pages;
                max_allocated_page = other.max_allocated_page;
                last_allocated = other.last_allocated;
                hidden_arena = other.hidden_arena;
                free_address_list = other.free_address_list;
                unreleased = other.unreleased;
                buffered_free = other.buffered_free;
            }
            return *this;
        };

        ~base_hash_arena() {
            clear();
        }
        size_t reusable_free_pages() const {
            return free_address_list.size();
        }
        float fragmentation_ratio() const {
            size_t hasize = hidden_arena.size();
            if (!hasize) return free_address_list.size();
            return (float) free_address_list.size() / (float)hasize;
        }
        bool empty() const {
            return page_data == nullptr;
        }
        size_t max_accessible_page() const {
            if (page_data_size == 0) {
                return 0;
            }
            if (page_data_size % page_size != 0) {
                abort_with("page data size mismatch");
            }
            return (page_data_size / page_size) - 1;
        }
        // function attempts to pop the last page if possible
        heap::vector<size_t> pop_last() {

            heap::vector<size_t> r;

            if (page_data_size <= physical_page_size) {
                return r;
            }
            // not while a CoW map is up - TODO 644. A BEGIN-time view and a save's
            // frozen view borrow page_data itself, and a save writes from its view
            // with no latch held. Popping remaps page_data: on Linux in place, so only
            // the trailing free page goes, which neither view reads; on Windows the
            // remap always moves and frees the whole old range, and a save that
            // defrag shrank under crashed reading it
            if (cow != nullptr) {
                return r;
            }

            // max_accessible_page() is already the 0-indexed top page; pop and
            // erase that exact page rather than last_page - 1 - TODO 1225.
            // Keep the single spare extension page past max_allocated_page unless
            // it was freed, so growing shards do not shrink-and-regrow - TODO 1232.
            const size_t last_page = max_accessible_page();
            if (last_page == 0 || hidden_arena.contains(last_page)) {
                return r;
            }
            if (!free_address_list.contains(last_page)
                && last_page <= max_allocated_page + page_extension_on_allocation) {
                return r;
            }
            auto new_size = page_data_size - physical_page_size;
            if (!new_size) {
                return r;
            }

            uint8_t* shrunk = (uint8_t*) (page_data_named
                                    ? mremap(page_data, page_data_size, new_size, MREMAP_MAYMOVE)
                                    : remap_anonymous(page_data, page_data_size, new_size));
            if (shrunk == MAP_FAILED) {
                abort_with("failed to allocate virtual page data");
            }
            page_data = shrunk;
            update_usage_stats(-(int64_t) physical_page_size);
            page_data_size = new_size;
            if (page_data_named && !backing_path.empty()) {
                size_backing(new_size);
            }
            page_modifications::inc_all_tickers();
            r.push_back(last_page);
            free_address_list.erase(last_page);
            unreleased.erase(last_page);
            if (last_allocated >= last_page) {
                last_allocated = max_allocated_page;
            }
            ++statistics::vmm_pages_popped;
            return r;
        }
        void clear() {
            drop_cow();
            at_begin.reset();
            hidden_arena = hash_type{};
            free_address_list = address_set{};
            unreleased = address_set{};
            buffered_free = heap::std_vector<size_t>{};
            top = max_top;
            free_pages = top;
            max_allocated_page = 0;
            last_allocated = 0;
            if (!borrowed) {
                if (page_data != nullptr) {
                    munmap(page_data, page_data_size);
                    update_usage_stats(-(int64_t) page_data_size);
                }
            }
            borrowed = false;
            page_data = nullptr;
            page_data_size = 0;
            page_data_named = false;
            snapshot_pair = 0;
            close_backing();
        }
        [[nodiscard]] bool can_reset_keeping_pages() const {
            return cow == nullptr && !borrowed;
        }
        /** Reset page table metadata while keeping page_data and any backing file mapped. */
        bool reset_keeping_pages() {
            if (!can_reset_keeping_pages())
                return false;
            at_begin.reset();
            hidden_arena.clear();
            free_address_list.clear();
            unreleased.clear();
            buffered_free.clear();
            top = max_top;
            free_pages = top;
            max_allocated_page = 0;
            last_allocated = 0;
            snapshot_pair = 0;
            page_modifications::inc_all_tickers();
            return true;
        }
        void borrow(base_hash_arena &other) {
            // Release any prior owned mapping before borrowing - TODO 1226.
            clear();
            if (!other.cow) {
                abort_with("transaction not started. cow is missing");
            }
            hidden_arena = other.hidden_arena;
            free_address_list = other.free_address_list;
            buffered_free = other.buffered_free;
            top = other.top;
            free_pages = other.free_pages;
            max_allocated_page = other.max_allocated_page;
            last_allocated = other.last_allocated;
            page_data = other.page_data;
            page_data_size = other.page_data_size;
            // the lender keeps the accounting: clear() skips a borrowed mapping
            page_data_named = false;
            borrowed = true;
        }
        base_hash_arena() = default;

        /** what the mapping covers, resident or not */
        [[nodiscard]] size_t mapped_bytes() const {
            return page_data_size;
        }

        /** true once this arena's pages come from a file rather than anonymous memory */
        [[nodiscard]] bool is_file_backed() const {
            return !backing_path.empty();
        }

        [[nodiscard]] const std::string& backing_file() const {
            return backing_path;
        }

        /**
         * How much of this arena the kernel actually has in RAM, asked with
         * mincore() - TODO 340.
         *
         * For an anonymous arena this is nearly all of mapped_bytes(), and the
         * number is dull. For a file backed one the two come apart, which is the
         * whole point of mapping from a file: the kernel writes pages out and drops
         * them, so the arena is bounded by the device and this says how much of it
         * is costing RAM right now. That is the number a per space budget would have
         * to be chosen against, since the kernel offers no per mapping limit of its
         * own - RLIMIT_RSS has been a no-op since 2.4, no mmap flag or madvise op is
         * a cap, and a memory cgroup cannot be narrower than a thread group.
         *
         * What "resident" means here, because it is not the process's Rss and the
         * difference is the interesting part. mincore reports a page as resident if
         * referencing it would not cause a *disk* access, so for a shared file
         * mapping it counts pages sitting in the page cache even when they are not
         * mapped into this process. `/proc/<pid>/smaps` counts only the mapped ones,
         * so this number is the larger of the two. Measured: a 51MB file backed
         * space read 17.9MB here against 10.3MB of smaps Rss, and after the arena
         * files were fsync'd and dropped with FADV_DONTNEED both read 10.3MB - the
         * 7.6MB gap was exactly the cached-but-unmapped part.
         *
         * That makes this the right number for a budget. It is the RAM the arena
         * actually costs, cache the kernel holds on its behalf included, and the gap
         * to smaps Rss is how much of it can be given back for a minor fault instead
         * of a major one.
         *
         * Two things about the cost. mincore() answers a byte per system page, so it
         * is asked in chunks instead of with one buffer the size of the arena over
         * the page size. And it walks page tables, so this belongs in an explicit
         * report and not on a request path or in anything polled per second.
         *
         * Returns 0 when there is nothing to ask about, and also for an arena whose
         * pages came from realloc rather than mmap - that memory is mapped, but not
         * at a page boundary, and mincore refuses a misaligned address.
         */
        [[nodiscard]] size_t resident_bytes() const {
            if (page_data == nullptr || page_data_size == 0)
                return 0;
            const auto sys_page = (size_t) ::sysconf(_SC_PAGESIZE);
            if (sys_page == 0)
                return 0;
            if ((uintptr_t) page_data % sys_page != 0)
                return 0;
            unsigned char seen[4096];
            const size_t chunk = sizeof(seen) * sys_page;
            size_t resident = 0;
            for (size_t off = 0; off < page_data_size; off += chunk) {
                const size_t len = std::min(chunk, page_data_size - off);
                if (::mincore(page_data + off, len, seen) != 0)
                    return resident;            // say what was counted, not nothing
                const size_t pages = (len + sys_page - 1) / sys_page;
                for (size_t i = 0; i < pages; ++i) {
                    if (seen[i] & 1u)
                        resident += sys_page;
                }
            }
            return resident;
        }

        // arena virtualization functions
        [[nodiscard]] size_t page_count_no_source() const {
            return hidden_arena.size();
        }
        [[nodiscard]] size_t max_allocated_page_num() const {
            return max_allocated_page;
        }
        [[nodiscard]] size_t find_max_allocated_page_num() const {
            size_t pmax = 0;
            for (auto &[at,str]: hidden_arena) {
                pmax = std::max(pmax, at);
            }
            return pmax;
        }
        [[nodiscard]] size_t page_count() const {
            return page_count_no_source();
        }

        [[nodiscard]] size_t max_logical_address() const {
            return top;
        }

        void free_page(size_t at) {
            if (hidden_arena.empty()) {
                throw std::runtime_error("no pages left to free");
            }
            auto pi = hidden_arena.find(at);
            if (pi == hidden_arena.end()) {
                throw std::runtime_error("page already free");
            }

            hidden_arena.erase(pi);
            if (at == max_allocated_page) {
                max_allocated_page = find_max_allocated_page_num();
            }
            ++free_pages;
            free_address_list.insert(at);
            unreleased.insert(at);
        }

        /**
         * Give the RAM behind freed pages back to the kernel - TODO 824.
         *
         * MADV_DONTNEED keeps the mapping and its size, so no address moves and
         * the usage counters stay as they are; only RSS drops. An anonymous page
         * reads as zeros on its next touch. A file backed one is read back from
         * the file, which is fine, since nothing reads a free page.
         *
         * At most `max_pages` at a time, so a pass holding the write latch stays
         * short. What is left goes next pass. Returns the bytes released.
         */
        size_t release_free_pages(size_t max_pages) {
            if (!may_release()) return 0;
            size_t released = 0, seen = 0;
            for (auto it = unreleased.begin(); it != unreleased.end() && seen < max_pages; ++seen) {
                const size_t p = *it;
                it = unreleased.erase(it);
                if (hidden_arena.contains(p)) continue;
                released += release_bytes(p * physical_page_size, physical_page_size);
            }
            return released;
        }
        /**
         * Release the system pages inside `len` bytes at `offset` of page `page`,
         * which the caller says nothing reads - TODO 824. The page must be in use.
         */
        size_t release_span(size_t page, size_t offset, size_t len) {
            if (!may_release() || !hidden_arena.contains(page)) return 0;
            if (offset + len > physical_page_size) return 0;
            return release_bytes(page * physical_page_size + offset, len);
        }

        [[nodiscard]] bool is_free_no_source(size_t at) const {
            bool contained = hidden_arena.contains(at);
            return !contained;
        }

        [[nodiscard]] bool is_free(size_t at) const {
            return is_free_no_source(at);
        }

        [[nodiscard]] bool has_free_no_source() const {
            return free_pages > 1;
        }

        [[nodiscard]] bool has_free() const {
            return has_free_no_source();
        }
        // creates allocation index entry but does not physically allocate space
        size_t allocate() {
            if (!has_free()) {
                throw std::runtime_error("no free pages available");
            }
            if (!free_address_list.empty()) {
                size_t at = *free_address_list.begin();
                free_address_list.erase(at);
                recover_free(at);
                return at;
            }
            if (last_allocated > 0) {
                if (is_free(last_allocated + 1)) {
                    ++last_allocated;
                    recover_free(last_allocated);
                    return last_allocated;
                }
            }
            for (size_t to = 1; to < top; ++to) {
                if (is_free(to) && !logical_address::is_null_base(to)) {
                    last_allocated = to;
                    recover_free(to);
                    return to;
                }
            }
            throw std::runtime_error("no free pages found");
        }

        [[nodiscard]] bool has_page_no_source(size_t at) const {
            return hidden_arena.contains(at);
        }

        [[nodiscard]] bool has_page(size_t at) const {
            return has_page_no_source(at);
        }

        size_t &modify(size_t at) {
            if (at > top) {
                throw std::runtime_error("invalid page");
            }
            auto pi = hidden_arena.find(at);
            if (pi == hidden_arena.end()) {
                barch::err({"page [",at,"] is missing"});
                abort_with("missing page");
            }

            return pi->second;
        }

        [[nodiscard]] const size_t &read(size_t at) const {
            if (at > top) {
                throw std::runtime_error("invalid page");
            }

            auto pi = hidden_arena.find(at);
            if (pi == hidden_arena.end()) {
                barch::err({"page [",at,"] is missing"});
                abort_with("page not found");

            }
            return pi->second;
        }

        [[nodiscard]] size_t &read(size_t at) {
            if (at > top) {
                throw std::runtime_error("invalid page");
            }
            auto pi = hidden_arena.find(at);
            if (pi == hidden_arena.end()) {
                barch::err({"page [",at,"] is missing"});
                abort_with("page not found");
            }
            return pi->second;
        }

        [[nodiscard]] size_t &read_no_source(size_t at) {
            if (at > top) {
                throw std::runtime_error("invalid page");
            }
            auto pi = hidden_arena.find(at);
            if (pi == hidden_arena.end()) {
                barch::err({"page [",at,"] is missing"});
                abort_with("page not found");
            }
            return pi->second;
        }


        void iterate_arena(const std::function<bool(size_t, size_t &)> &iter) {
            for (auto &[at,str]: hidden_arena) {
                if (!iter(at, str)) {
                    return;
                }
            }
        }

        void iterate_arena(const std::function<void(size_t, size_t &)> &iter) {
            for (auto &[at,str]: hidden_arena) {
                iter(at, str);
            }
        }

        void iterate_arena(const hash_type& arena, const std::function<void(size_t,  size_t)> &iter) const {
            for (auto &[at,str]: arena) {
                iter(at, str);
            }
        }

        void iterate_arena(const std::function<void(size_t, const size_t &)> &iter) const {
            for (auto &[at,str]: hidden_arena) {
                if (free_address_list.contains(at)) {
                    abort_with("trying to access free page");
                }
                iter(at, str);
            }
        }
        [[nodiscard]] const hash_type &get_arena() const {
            return hidden_arena;
        }
        [[nodiscard]] size_t get_bytes_allocated() const {
            return page_data_size;
        }

        [[nodiscard]] uint64_t get_max_accessible_page() const {
            return max_accessible_page();
        }

        size_t first_page() const {
            return next_page(0);
        }

        size_t next_page(size_t start) const {
            if (hidden_arena.empty()) return 0;
            for (size_t to = start+1; to <= max_allocated_page; ++to) {
                if (!is_free(to) && !logical_address::is_null_base(to)) {
                    return to;
                }
            }
            return 0;
        }

        void set_source(base_hash_arena *) {
        }

        [[nodiscard]] bool has_source() const {
            return false;
        }

        void move_to_source() {
        }
        /** the file this arena maps, when it has one to map */
        bool wants_backing() const {
            if (backing_name.empty() || barch::get_arena_dir(backing_space).empty())
                return false;
            // matched on the name an arena already has - `leaves_<space><shard>`
            const auto which = barch::get_arena_map(backing_space);
            if (which == "all")
                return true;
            if (which == "off")
                return false;
            return backing_name.compare(0, which.size(), which) == 0;
        }

        /**
         * Create the file once, and after that only name it.
         *
         * The descriptor is not kept: an mmap holds its own reference, so the file
         * stays alive without one, and a default server is 347 shards times two
         * allocators - 696 open files before a single client connects, which a
         * 1024 descriptor limit does not survive. It is opened again for the moment
         * it takes to grow the file and closed again straight away.
         */
        bool prepare_backing(bool truncate = true) {
            if (!backing_path.empty())
                return true;
            auto dir = barch::get_arena_dir(backing_space);
            if (dir.empty() || backing_name.empty())
                return false;
            ::mkdir(dir.c_str(), 0755);                 // already there is fine
            std::string path = dir + "/" + backing_name + ".arena";
            /*
             * Truncated on creation. The file holds the pages of the process that is
             * running, not of the one that ran before - nothing reads it back, so
             * starting from what a previous run left would only mean mapping bytes
             * that are about to be overwritten. TODO 262 is what changes that.
             */
            int fd = ::open(path.c_str(), O_RDWR | O_CREAT | (truncate ? O_TRUNC : 0), 0644);
            if (fd < 0) {
                barch::err({"could not open arena file", path, strerror(errno)});
                return false;
            }
            ::close(fd);
            backing_path = path;
            return true;
        }

        /** grow the file to `size`; false says why in the log */
        bool size_backing(size_t size) {
            int fd = ::open(backing_path.c_str(), O_RDWR);
            if (fd < 0) {
                barch::err({"could not open arena file", backing_path, strerror(errno)});
                return false;
            }
            bool ok = ::ftruncate(fd, (off_t) size) == 0;
            if (!ok)
                barch::err({"could not size the arena file", backing_path, strerror(errno)});
            ::close(fd);
            return ok;
        }

        void close_backing() {
            backing_path.clear();
        }

        static size_t round_arena_size(size_t n) {
            if (n <= physical_page_size) {
                return physical_page_size;
            }
            const size_t rem = n % physical_page_size;
            return rem ? n + (physical_page_size - rem) : n;
        }

        void alloc_cow(size_t new_size) {
            new_size = round_arena_size(new_size);
            if (cow != nullptr) {
                cow = (uint8_t*) remap_anonymous(cow, cow_size, new_size);
                if (cow == MAP_FAILED) {
                    abort_with("failed to allocate virtual page data");
                }
                update_usage_stats((int64_t) new_size - (int64_t) cow_size, false);
                cow_size = new_size;
            } else {
                cow = (uint8_t *) mmap(nullptr, new_size, PROT_READ | PROT_WRITE,
                                             MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
                if (cow == MAP_FAILED) {
                    abort_with("failed to allocate virtual page data");
                }
                update_usage_stats((int64_t) new_size, false);
                cow_size = new_size;
                barch::log({"allocated ", cow_size, "virtual memory as CoW"});
            }
            const size_t cow_pages = cow_size / physical_page_size;
            modified.resize(cow_pages);
            page_modifications::inc_all_tickers();
        }

        bool alloc_main(size_t new_size) {
            new_size = round_arena_size(new_size);
            /*
             * File backed when already mapped from a file (even if arena_map was
             * later turned off, so the file always grows before mremap - TODO 1222)
             * or when creating a new mapping and wants_backing() is true.
             */
            const bool use_file = page_data_named || (page_data == nullptr && wants_backing());
            if (use_file) {
                bool ready = !backing_path.empty();
                if (!ready && !page_data_named) {
                    ready = prepare_backing();
                    if (!ready) {
                        backing_name.clear(); // said why; carry on anonymously
                    }
                }
                if (page_data_named && !ready) {
                    barch::err({"missing backing path for file-backed arena"});
                    return false;
                }
                if (ready) {
                    if (!size_backing(new_size)) {
                        return false;
                    }
                    uint8_t* mapped;
#ifndef BARCH_ARENA_TSAN
                    if (page_data_size > 0) {
                        mapped = (uint8_t*) mremap(page_data, page_data_size, new_size,
                                                   MREMAP_MAYMOVE);
                    } else
#endif
                    {
                        // under TSan the file is mapped again rather than moved, which
                        // TSan sees (see remap_anonymous); the pages are in the file
                        if (page_data_size > 0)
                            munmap(page_data, page_data_size);
                        int fd = ::open(backing_path.c_str(), O_RDWR);
                        if (fd < 0)
                            abort_with("failed to open the arena file");
                        mapped = (uint8_t*) mmap(nullptr, new_size, PROT_READ | PROT_WRITE,
                                                 MAP_SHARED, fd, 0);
                        ::close(fd); // the mapping holds the file
                    }
                    if (mapped == MAP_FAILED) {
                        abort_with("failed to map the arena file");
                    }
                    const auto grew = (int64_t) new_size - (int64_t) page_data_size;
                    page_data = mapped;
                    page_data_size = new_size;
                    page_data_named = true; // set first: the subtotal follows it
                    update_usage_stats(grew); // the one place named mappings grow
                    page_modifications::inc_all_tickers();
                    return true;
                }
            }
            if (page_data_size > 0) {
                page_data = (uint8_t*) remap_anonymous(page_data, page_data_size, new_size);
                if (page_data == MAP_FAILED) {
                    abort_with("failed to allocate virtual page data");
                }
                update_usage_stats((int64_t) new_size - (int64_t) page_data_size);
                page_data_size = new_size;
                page_modifications::inc_all_tickers();
            } else {
                page_data = (uint8_t *) mmap(nullptr, new_size, PROT_READ | PROT_WRITE,
                                             MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
                if (page_data == MAP_FAILED) {
                    abort_with("failed to allocate virtual page data");
                }
                page_data_named = false;
                update_usage_stats((int64_t) new_size);
                page_data_size = new_size;
                page_modifications::inc_all_tickers();
            }

            return true;
        }

        bool alloc_page_data(size_t new_size) {
            if (cow != nullptr) {
                alloc_cow(new_size);
                return true;
            }
            return alloc_main(new_size);
        }
        /**
         * A page inside a transaction - TODO 416.
         *
         * A write copies the page into the CoW map the first time and works on
         * the copy from then on. A read of a page nobody has written yet reads
         * `page_data` where it is, rather than copying it: copying on every read
         * doubled the memory of whatever got read during a transaction, and a
         * commit then copied all of it back unchanged. Once a page is in the
         * CoW map, reads go there too, and the ticker bump on the copy is what
         * sends a reader that cached the `page_data` pointer to the copy.
         */
        uint8_t * get_cow_page(size_t page, size_t offset, bool modify) const {
            size_t page_pos = page * physical_page_size;
            if (offset >= physical_page_size || page_pos + physical_page_size > cow_size) {
                abort_with("invalid CoW page address");
            }
            if (modified.size() <= page) {
                abort_with("invalid modified page address");
            }
            if (!modified.test(page)) {
                if (!modify && page_pos + physical_page_size <= page_data_size) {
                    return page_data + page_pos + offset;
                }
                std::lock_guard<std::mutex> g(modified.copying());
                if (!modified.test(page)) {
                    // the whole page when it lies inside page_data, the part
                    // that does when it's the partial last one. `<` used to
                    // leave out a page ending exactly at page_data_size
                    if (page_pos < page_data_size) {
                        size_t n = std::min<size_t>(physical_page_size, page_data_size - page_pos);
                        memcpy(cow + page_pos, page_data + page_pos, n);
                    }
                    modified.set(page);
                    page_modifications::inc_ticker(page);
                }
            }

            return cow + page_pos + offset;
        }
        uint8_t *get_alloc_page_data(logical_address r, size_t size) {
            // page size must be a power of two

            size_t page_pos = r.page() * physical_page_size;
            size_t offset = r.offset();
            if (cow == nullptr && cow_size > 0) {
                abort_with("invalid CoW page data");
            }
            if (std::max(page_data_size, cow_size) < page_pos + offset + size) {
                if (!alloc_page_data((r.page() + page_extension_on_allocation) * physical_page_size + size)) {
                    throw_exception<std::runtime_error>("could not grow arena");
                }
            }
            if (std::max(page_data_size, cow_size) < page_pos + offset + size) {
                abort_with("position not allocated");
            }
            if (cow != nullptr) {
                return get_cow_page(r.page(), r.offset(), true);
            }


            return page_data + page_pos + r.offset();
        }
        [[nodiscard]] bool is_from(const uint8_t* add) const {
            return page_data != nullptr && add >= page_data && add < (page_data + page_data_size);
        }
        [[nodiscard]] [[gnu::noinline]] uint8_t *get_page_data_slow(logical_address r, bool modify) const {
            size_t page_pos = r.page() * physical_page_size;
            size_t offset = r.offset();
            if (cow == nullptr && cow_size > 0) {
                throw_exception<std::runtime_error>("invalid CoW page data");
            }
            if (page_pos + offset >= std::max(cow_size, page_data_size)) {
                throw_exception<std::runtime_error>("invalid page address");
            }
            if (cow != nullptr) {
                return get_cow_page(r.page(), r.offset(), modify);
            }
            return page_data + page_pos + offset;
        }
        [[nodiscard]] inline uint8_t *get_page_data(logical_address r, bool modify) const {
            static_assert(physical_page_size == page_size, "physical_page_size must equal page_size");
            const size_t pos = r.address();
            if (cow == nullptr && cow_size == 0 && pos < page_data_size) [[likely]] {
                return page_data + pos;
            }
            return get_page_data_slow(r, modify);
        }
        void begin() {
            drop_cow();
            alloc_cow(page_data_size);
            at_begin = std::make_unique<table_state>(table_state{
                hidden_arena, free_address_list, buffered_free,
                top, free_pages, max_allocated_page, last_allocated});
        }

        void commit() {
            if (cow == nullptr) {
                at_begin.reset();
                return;
            }
            // a write or a growth sets a flag; with none set, main needs no
            // change and must not grow to the CoW size - TODO 1108
            bool written = false;
            for (size_t i = 0; i < modified.size() && !written; i++) {
                written = modified.test(i);
            }
            if (!written) {
                at_begin.reset();
                drop_cow();
                return;
            }
            if (cow_size > page_data_size && !alloc_main(cow_size)) {
                throw_exception<std::runtime_error>("could not grow arena for commit");
            }
            at_begin.reset();
            for (size_t i = 0; i < modified.size(); i++) {
                if (modified.test(i)) {
                    memcpy(page_data + physical_page_size * i, cow + physical_page_size * i, physical_page_size);
                    page_modifications::inc_ticker(i);
                }
            }
            drop_cow();
        }

        /** back to begin: the CoW pages go, and the page table is put back */
        void rollback() {
            drop_cow();
            if (!at_begin)
                return;
            hidden_arena = std::move(at_begin->hidden_arena);
            free_address_list = std::move(at_begin->free_address_list);
            buffered_free = std::move(at_begin->buffered_free);
            top = at_begin->top;
            free_pages = at_begin->free_pages;
            max_allocated_page = at_begin->max_allocated_page;
            last_allocated = at_begin->last_allocated;
            at_begin.reset();
        }

        void drop_cow() {
            modified.clear();
            if (cow) {
                munmap(cow, cow_size);
                update_usage_stats(-(int64_t) cow_size, false);
                // anything that cached a pointer into the CoW map has to look
                // again, or it reads memory that is no longer mapped. commit
                // bumped the pages it copied back, but a rollback copies
                // nothing and bumped nothing - TODO 416
                page_modifications::inc_all_tickers();
            }
            cow = nullptr;
            cow_size = 0;
        }
        /** name the file this arena maps, when `arena_dir` says to map one */
        void set_backing_name(const std::string& name) {
            backing_name = name;
        }
        /**
         * The space this arena belongs to, decorated - `node`, `auth`, `shop_`. Only
         * used to ask whether that space has its own `arena_dir`/`arena_map`; empty
         * means the global answer, which is what an arena with no space gets. TODO 268.
         */
        void set_backing_space(const std::string& space) {
            backing_space = space;
        }
        const std::string& get_backing_space() const {
            return backing_space;
        }
        const std::string& get_backing_name() const {
            return backing_name;
        }
        void close_backing_file() {
            close_backing();
        }
        const std::string& get_backing_path() const {
            return backing_path;
        }
        void set_check_mem(bool check) {
            opt_check_mem = check;
        }
        bool is_check_mem() const {
            return opt_check_mem;
        }
        bool save(const std::string &filename, const std::function<void(std::ostream &)> &extra) const;
        /**
         * The first half of save(): `<filename>.wal`, written whole, stamped
         * complete and synced, and nothing renamed - TODO 464. A caller saving two
         * files as a pair writes both of these before committing either.
         */
        bool write_wal(const std::string &filename, const std::function<void(std::ostream &)> &extra) const;

        /**
         * The snapshot beside a mapped arena - TODO 262.
         *
         * The pages are already in the `.arena` file; what a load also needs is the
         * metadata that says which of them are live - `hidden_arena`, `top`,
         * `last_allocated` - and the allocator state the shard file carries in its
         * `extra` block. So this is the save file minus the page data, written to
         * `<arena>.arena.meta`.
         *
         * Written only during an orderly shutdown, because that is the only moment
         * it can be true: the mapping goes on changing after any other save, and a
         * snapshot describing a state the file has moved past is worse than none.
         * Read once and unlinked, so a crash after start-up leaves nothing to trust.
         *
         * `pair` is the token the shard hands both of its arenas when it snapshots
         * them, kept in `snapshot_pair` when this one is mapped back - TODO 510.
         * The pages are msynced before the `.meta` is written, and the `.meta` is
         * synced before it's renamed in, so it can't reach the disk ahead of them.
         */
        bool save_snapshot(const std::function<void(std::ostream &)> &extra, uint64_t pair) const;
        bool load_snapshot(const std::function<void(std::istream &)> &extra);
        [[nodiscard]] uint64_t mapped_pair() const { return snapshot_pair; }

        bool load(const std::string &filename, const std::function<void(std::istream &)> &extra);


        bool send(std::ostream &out, const std::function<void(std::ostream &)> &extra, bool write_version) const ;

        /**
         * Everything send() writes except the page bytes - TODO 416. The version,
         * the arena header, `middle`, the page count, and each page's record header
         * (page, fragmentation, size, ticker, write position) in page order. A page
         * walk has the bytes, so the two together are the file.
         */
        void write_layout(std::ostream &out, const std::function<void(std::ostream &)> &middle) const;

        /** the arena's header fields, the ones after the version in send() */
        void write_header(std::ostream &out) const;

        /**
         * Read one arena of a streamed shard - TODO 418. The header, `extra` (the
         * allocator's state, and the shard's stats for the leaf arena), the page
         * count, then per page its storage fields and only the bytes up to its
         * write position. The page tail is rebuilt from the storage fields, which
         * the file format carries as well but reads back from the page instead.
         * Replaces this arena only when the whole section reads.
         */
        bool stream_load(std::istream &in, const std::function<void(std::istream &)> &extra);
        static bool stream_retrieve(base_hash_arena &arena, std::istream &in,
                                    const std::function<void(std::istream &)> &extra);

        static bool arena_read(base_hash_arena &arena, const std::function<void(std::istream &)> &extra,
                               const std::string &filename);
        static bool arena_retrieve(base_hash_arena &arena, std::istream& in, const std::function<void(std::istream &)> &exre);
        //static bool arena_send(base_hash_arena &arena, std::istream& in);
    };

    struct hash_arena {
        std::string name;
        base_hash_arena main{};
        hash_arena(const hash_arena &) = default;
        hash_arena& operator=(const hash_arena &) = default;
        hash_arena(hash_arena &&) = default;
        hash_arena& operator=(hash_arena &&) = default;
        explicit hash_arena(std::string name, std::string space = {}) : name(std::move(name)) {
            // the arena's own name is what its file is called, and it is already
            // unique per space and shard - `nodes_<space><shard>` - TODO 239
            main.set_backing_name(this->name);
            main.set_backing_space(space);
        }
        // arena virtualization functions

        bool save_snapshot(const std::function<void(std::ostream &)> &extra, uint64_t pair) const {
            return main.save_snapshot(extra, pair);
        }
        [[nodiscard]] uint64_t snapshot_pair() const {
            return main.mapped_pair();
        }
        bool load_snapshot(const std::function<void(std::istream &)> &extra) {
            return main.load_snapshot(extra);
        }
        [[nodiscard]] float fragmentation() const {
            return main.fragmentation_ratio();
        }
        [[nodiscard]] size_t page_count() const {
            return main.page_count();
        }
        /* address space and RAM this arena costs - see base_hash_arena, TODO 340 */
        [[nodiscard]] size_t mapped_bytes() const {
            return main.mapped_bytes();
        }
        [[nodiscard]] size_t resident_bytes() const {
            return main.resident_bytes();
        }
        [[nodiscard]] bool is_file_backed() const {
            return main.is_file_backed();
        }
        [[nodiscard]] const std::string& get_backing_space() const {
            return main.get_backing_space();
        }
        [[nodiscard]] size_t max_allocated_page_num() const {
            return main.max_allocated_page_num();
        }

        [[nodiscard]] size_t max_logical_address() const {
            return main.max_logical_address();
        }

        void free_page(size_t at) {
            main.free_page(at);
        }

        [[nodiscard]] bool is_free(size_t at) const {
            return main.is_free(at);
        }

        [[nodiscard]] bool has_free() const {
            return main.has_free();
        }
        size_t reusable_free_pages() const {
            return main.reusable_free_pages();
        }
        heap::vector<size_t> shrinkLast() {
            return main.pop_last();
        }
        size_t release_free_pages(size_t max_pages) {
            return main.release_free_pages(max_pages);
        }
        size_t release_span(size_t page, size_t offset, size_t len) {
            return main.release_span(page, offset, len);
        }
        size_t allocate() {
            return main.allocate();
        }

        [[nodiscard]] bool has_page(size_t at) const {
            return main.has_page(at);
        }

        size_t &modify(size_t at) {
            return main.modify(at);
        }

        [[nodiscard]] const size_t &read(size_t at) const {
            return main.read(at);
        }

        [[nodiscard]] size_t &read(size_t at) {
            return main.read(at);
        }

        [[nodiscard]] const size_t &retrieve_page(size_t at) const {
            return main.read(at);
        }

        void iterate_arena(const std::function<bool(size_t, size_t &)> &iter) {
            main.iterate_arena(iter);
        }

        void iterate_arena(const hash_type& arena, const std::function<void(size_t, size_t)> &iter) const {
            main.iterate_arena(arena, iter);
        }

        void iterate_arena(const std::function<void(size_t, size_t &)> &iter) {
            main.iterate_arena(iter);
        }
        const hash_type& get_arena() const {
            return main.get_arena();
        }

        void iterate_arena(const std::function<void(size_t, const size_t &)> &iter) const {
            main.iterate_arena(iter);
        }

        size_t first_page() const {
            return main.first_page();
        }

        size_t next_page(size_t start) const {
            return main.next_page(start);
        }

        [[nodiscard]] uint64_t get_max_accessible_page() const {
            return main.get_max_accessible_page();
        }

        void begin() {
            main.begin();
        }
        [[nodiscard]] bool can_reset_keeping_pages() const {
            return main.can_reset_keeping_pages();
        }
        bool reset_keeping_pages() {
            return main.reset_keeping_pages();
        }

        void commit() {
            main.commit();
        }

        void rollback() {
            main.rollback();
        }

        void borrow(hash_arena &other) {
            main.borrow(other.main);
        }

        bool save(const std::string &filename, const std::function<void(std::ostream &)> &extra) const {
            return main.save(filename, extra);
        };
        bool write_wal(const std::string &filename, const std::function<void(std::ostream &)> &extra) const {
            return main.write_wal(filename, extra);
        }
        void write_layout(std::ostream& out, const std::function<void(std::ostream &)> &middle) const {
            main.write_layout(out, middle);
        }
        void write_header(std::ostream& out) const {
            main.write_header(out);
        }
        bool stream_load(std::istream& in, const std::function<void(std::istream &)> &extra) {
            return main.stream_load(in, extra);
        }
        bool send(std::ostream& out, const std::function<void(std::ostream &)> &extra) const {
            return main.send(out, extra, true);
        };

        bool load(const std::string &filename, const std::function<void(std::istream &)> &extra) {
            return main.load(filename, extra);
        };


        uint8_t *get_alloc_page_data(logical_address r, size_t size) {
            return main.get_alloc_page_data(r, size);
        }

        [[nodiscard]] uint8_t *get_page_data(logical_address r, bool modify) const {
            return main.get_page_data(r, modify);
        }

        void set_check_mem(bool check) {
            main.set_check_mem(check);
        }
        [[nodiscard]] size_t get_bytes_allocated() const {
            return main.get_bytes_allocated();
        }
        bool empty() const {
            return main.empty();
        }
        [[nodiscard]] bool is_from(const uint8_t* add) const {
            return main.is_from(add);
        }
    };
}

#endif //HASH_ARENA_H
