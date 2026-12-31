//
// Created by linuxlite on 2/7/25.
//

#ifndef COMPRESS_H
#define COMPRESS_H
#include <array>
#include <atomic>
#include <iostream>
#include "sastam.h"
#include "memory_measurement.h"
#include <ostream>
#include <statistics.h>
#include <stdexcept>
#include <thread>
#include <vector>
#include <functional>
#include <list>
#include <lzr_log.h>
#include "data_dir.h"

#include "ioutil.h"
#include "configuration.h"
#include "logical_address.h"
#include "constants.h"
#include "storage.h"
#include "hash_arena.h"
#include "page_modifications.h"
#include "value_type.h"

typedef uint32_t PageSizeType;
typedef heap::unordered_set<size_t> address_set;
enum {
    LPageSize = page_size - sizeof(storage)

};
struct alloc_pair;

struct size_offset {
    PageSizeType size{};
    PageSizeType offset{};
};

struct free_page {
    free_page() = delete;
    free_page& operator=(const free_page&) = default;
    free_page(const free_page&) = default;
    explicit free_page(logical_address p) : ap(&p.get_ap<abstract_alloc_pair>()), page(p.page()) {
    };
    abstract_alloc_pair *ap{nullptr};
    heap::vector<PageSizeType> offsets{}; // within page
    uint64_t page{0};

    [[nodiscard]] bool empty() const {
        return offsets.empty();
    }

    logical_address pop() {
        if (empty()) {
            return logical_address{0,ap};
        }
        PageSizeType r = offsets.back();
        if (r >= LPageSize) {
            abort_with("invalid offset");
        }
        offsets.pop_back();
        return {page, r, ap};
    }

    void clear() {
        offsets.clear();
    }

    void push(PageSizeType offset) {
        offsets.push_back(offset);
    }

    [[nodiscard]] size_t size() const {
        return offsets.size();
    }
};
struct free_bin {

    free_bin() = default;

    free_bin(unsigned size, abstract_leaf_pair* alloc) : alloc(alloc), size(size) {
    }
    free_bin(const free_bin& other) = default; //: alloc(other.alloc),size(other.size) {};
    free_bin& operator=(const free_bin& other) = default;
    // moved, not copied, when free_list's bins grow or one takes another's slot - TODO 910
    free_bin(free_bin&& other) noexcept = default;
    free_bin& operator=(free_bin&& other) noexcept = default;

    abstract_leaf_pair * alloc = nullptr;
    unsigned size = 0;
    size_t bytes = 0;
    heap::vector<uint32_t> page_index{};
    heap::vector<free_page> pages{};

    struct page_max_t {
        size_t page{};
        size_t size{};
    };
    void clear() {
        heap::vector<free_page> e{};
        pages.swap(e);
        heap::vector<uint32_t> pi;
        page_index.swap(pi);
        bytes = 0;
    }
    [[nodiscard]] page_max_t page_max() const {
        size_t sz = 0, pmax = 0;
        for (auto &p: pages) {
            if (p.size() > sz) {
                pmax = p.page;
                sz = p.size();
            }
        }
        return {pmax, sz};
    }

    [[nodiscard]] bool empty() const {

        return bytes == 0;
    }

    template<typename  TF>
    void get(size_t page, const TF &&f) {
        if (page < page_index.size()) {
            size_t at = page_index.at(page);
            if (at != 0) {
                auto &p = pages.at(at - 1);
                f(p);
            }
        }
    }
    template<typename  TF>
    void cget(size_t page, const TF &&f) const {
        if (page < page_index.size()) {
            size_t at = page_index.at(page);
            if (at != 0) {
                auto &p = pages.at(at - 1);
                f(p);
            }
        }
    }

    [[nodiscard]] bool available() const {
        return !empty();
    }
    void each(const std::function<void (size_t, uint32_t, uint32_t)>& f) const {
        for (auto& page: pages) {
            if (!page.empty()) {
                for (auto o: page.offsets) {
                    f(page.page, size, o);
                }
            }
        }
    }
    void each(size_t page, const std::function<void (size_t, uint32_t, uint32_t)>& f) const {
        cget(page, [&](const free_page &p) -> void {
            if (p.page != page) {
                abort_with("page does not match");
            }
            for (auto o: p.offsets) {
                f(p.page, size, o);
            }
        });

    }
    void get_addresses(heap::vector<size_t>& r,size_t page) {
        if (page < page_index.size()) {
            size_t at = page_index.at(page);
            if (at != 0) {
                auto &p = pages.at(at - 1);
                for (auto o: p.offsets) {
                    logical_address ad{page, o, alloc};
                    r.push_back(ad.address());
                }
            }
        }
    }

    unsigned erase(size_t page) {
        if (page >= page_index.size()) {
            return 0;
        }
        const size_t at = page_index[page];
        if (at == 0) {
            return 0;
        }
        const size_t slot = at - 1;
        auto &p = pages.at(slot);
        if (p.page != page) {
            abort_with("page does not match");
        }
        const unsigned r = (unsigned) (p.offsets.size() * size);
        page_index[page] = 0;
        // Swap-and-pop so dead empty pages never sit at pages.back() and stall pop() - TODO 1224.
        if (slot + 1 != pages.size()) {
            pages[slot] = std::move(pages.back());
            page_index[pages[slot].page] = (uint32_t) (slot + 1);
        }
        pages.pop_back();
        if (bytes < r) {
            abort_with("invalid free size");
        }

        bytes -= r;
        return r;
    }

    void add(logical_address address, unsigned s) {
        if (s != size) {
            abort_with("invalid size match");
        }
        if (page_index.size() <= address.page()) {
            page_index.resize(address.page() + 1);
        }
        size_t addr_page = address.page();
        if (page_index[addr_page] == 0) {
            pages.emplace_back(alloc);
            pages.back().page = address.page();
            page_index[address.page()] = pages.size();
        }
        size_t page = page_index[addr_page] - 1;

        pages[page].push(address.offset());
        bytes += s;

    }

    logical_address pop(unsigned s) {
        if (s != size) {
            abort_with("invalid free list size");
        }
        while (!pages.empty() && (pages.back().empty() || page_index[pages.back().page] == 0)) {
            page_index[pages.back().page] = 0;
            pages.pop_back();
        }
        if (pages.empty()) {
            return logical_address(0, alloc);
        }
        auto &p = pages.back();
        logical_address address = p.pop();
        if (p.empty()) {
            page_index[p.page] = 0;
            pages.pop_back();
        }
        if (bytes < s) {
            abort_with("invalid free size");
        }
        bytes -= s;

        return address;
    }
};
struct free_list {
    abstract_leaf_pair * alloc = nullptr;
    uint64_t added_ = 0;
    bool live_stats = false;
    size_t min_bin = LPageSize;
    size_t max_bin = 0;
    address_set addresses{};
    /*
     * Bins by size, only the ones in use - TODO 910. `bin_at[size]` is the bin's slot
     * plus one, 0 for none, and `bins` holds them packed; an emptied bin's slot takes
     * the last one. It was a dense vector of bins: freeing one 128 KiB leaf made
     * 131072 of them, 9 MB, copied again by rollback's at_begin, and 72% of a big
     * COMMITTX. A map fixed that but cost a third more per free and allocation. The
     * slot index is 4 bytes a size and no hashing.
     */
    heap::vector<uint32_t> bin_at{};
    heap::vector<free_bin> bins{};
    heap::vector<size_t> tobe{};
    free_list(free_list&& other) = delete;
    free_list &operator=(free_list&& other) = delete;
    free_list(const free_list& other)
        : alloc(other.alloc), added_(other.added_), live_stats(false),
          min_bin(other.min_bin), max_bin(other.max_bin),
          addresses(other.addresses), bin_at(other.bin_at), bins(other.bins) {}
    free_list& operator=(const free_list& other) {
        if (this == &other) return *this;
        if (live_stats) {
            if (other.added_ > added_)
                statistics::bytes_in_free_lists += other.added_ - added_;
            else if (added_ > other.added_)
                statistics::bytes_in_free_lists -= added_ - other.added_;
        }
        alloc = other.alloc;
        added_ = other.added_;
        min_bin = other.min_bin;
        max_bin = other.max_bin;
        addresses = other.addresses;
        bin_at = other.bin_at;
        bins = other.bins;
        return *this;
    }
    explicit free_list(abstract_leaf_pair* alloc, bool live = false)
        : alloc(alloc), live_stats(live) {}
    ~free_list() {
        if (live_stats && added_) {
            statistics::bytes_in_free_lists -= added_;
        }
    }
    [[nodiscard]] uint64_t get_added() const {
        return added_;
    }

    void remove_added(uint64_t by) {
        if (by > added_) {
            abort_with("invalid allocation size");
        }
        added_ -= by;
        if (live_stats)
            statistics::bytes_in_free_lists -= by;
    }
    void add_added(uint64_t by) {
        added_ += by;
        if (live_stats)
            statistics::bytes_in_free_lists += by;
    }
    void clear() {
        remove_added(get_added());
        addresses.clear();
        max_bin = 0;
        min_bin = LPageSize;
        bin_at.clear();
        bins.clear();
    }

    [[nodiscard]] free_bin* bin_of(unsigned size) {
        if (size >= bin_at.size() || bin_at[size] == 0)
            return nullptr;
        return &bins[bin_at[size] - 1];
    }

    // an emptied bin goes; the last one takes its slot
    void drop_bin(size_t slot) {
        bin_at[bins[slot].size] = 0;
        if (slot + 1 != bins.size()) {
            bins[slot] = std::move(bins.back());
            bin_at[bins[slot].size] = (uint32_t) slot + 1;
        }
        bins.pop_back();
    }

    void inner_add(logical_address address, unsigned size) {

        if (LPageSize < size) {
            abort_with("invalid allocation size");
        }

        if (address.is_null_base()) {
            return;
        }

        if (fl_test_memory == 1) {
            if (addresses.count(address.address()) > 0) {
                abort_with("address already freed");
            }
            addresses.insert(address.address());
        }
        if (size >= bin_at.size())
            bin_at.resize(std::max<size_t>(size + 1, bin_at.size() * 2), 0);
        if (bin_at[size] == 0) {
            bins.emplace_back(size, alloc);
            bin_at[size] = (uint32_t) bins.size();
        }
        bins[bin_at[size] - 1].add(address, size);
        min_bin = std::min(min_bin, (size_t) size);
        max_bin = std::max(max_bin, (size_t) size);

        add_added(size);
    }

    void add(logical_address address, unsigned size) {
        inner_add(address, size);
    }


    void erase(size_t page) {
        for (size_t b = 0; b < bins.size();) {
            auto &f = bins[b];

            if (fl_test_memory == 1) {
                tobe.clear();
                f.get_addresses(tobe, page);
                for (auto o: tobe) {
                    if (addresses.count(o) == 0) {
                        abort_with("cannot erase pages which are allocated");
                    }
                    addresses.erase(o);
                }
            }
            unsigned r = f.erase(page);

            remove_added(r);

            if (f.empty())
                drop_bin(b);     // the last bin is in slot b now, so b again
            else
                ++b;
        }
    }

    logical_address get(unsigned size) {
        if (!get_added()) return logical_address{0,alloc};
        free_bin* bin = bin_of(size);
        if (!bin) {
            return logical_address{0,alloc};
        }

        logical_address r = bin->pop(size);
        if (bin->empty())
            drop_bin(bin_at[size] - 1);
        if (!r.null()) {
            if (fl_test_memory == 1) {
                auto& tap = r.get_ap<abstract_leaf_pair>();
                if (&tap != this->alloc) {
                    abort_with("allocation pair from different tree");
                }
                if (addresses.count(r.address()) == 0) {
                    abort_with("memory test failed: no such free address");
                }

                addresses.erase(r.address());
            }
            remove_added(size);
        }

        return r;
    }
    void each(const std::function<void (size_t, uint32_t, uint32_t)>& f) const {
        for (const auto& b: bins) {
            b.each(f);
        }
    }
    void each(size_t page, const std::function<void (size_t, uint32_t, uint32_t)>& f) const {
        for (const auto& b: bins) {
            b.each(page, f);
        }
    }
};

// the clock allocator that logically skips every null-base pages
// it uses an accounting scheme to transact clock allocations without
// paying for them.
// further it handles fragmentation information and other allocation meta data for
// optimization space use.
// it also emits page modification notifications
struct logical_allocator {

    logical_allocator(abstract_leaf_pair* ap,std::string name,std::string space = {})
        : ap(ap), main(std::move(name), std::move(space)), emancipated(ap, true) {}

    logical_allocator(const logical_allocator &) = delete;
    logical_allocator &operator=(const logical_allocator &t) = delete;

    ~logical_allocator() = default;

private:

    mutable abstract_leaf_pair * ap = nullptr;
    arena::hash_arena main;
    bool opt_page_trace = barch::get_log_page_access_trace();
    /**
     * Keep freed addresses in `erased` and refuse a read of one - TODO 812. Read once,
     * here, so the set is either kept for the allocator's whole life or not at all.
     * The check byte test_memory adds is kept either way: it's in the file format.
     */
    const bool opt_check_freed = barch::get_use_after_free_check();
    bool opt_enable_lfu = false;
    bool opt_validate_addresses = false;
    bool opt_move_decompressed_pages = false;
    unsigned opt_iterate_workers = 1;

    size_t last_page_allocated{0};
    logical_address highest_reserve_address{0,ap};
    uint64_t last_heap_bytes = 0;
    uint64_t ticker = 1;
    uint64_t allocated = 0;
    size_t fragmentation = 0;

    std::chrono::time_point<std::chrono::system_clock> last_vacuum_millis = std::chrono::high_resolution_clock::now();;
    free_list emancipated{nullptr};

    address_set fragmented{};
    address_set erased{}; // for runtime use after free tests
    size_t last_created_page{};
    uint8_t *last_page_ptr{};

    /*
     * What rollback has to put back besides the pages - TODO 417. The free list
     * is the one that mattered: a leaf freed inside a transaction went on it,
     * rollback brought the leaf back in the tree and left it on the list, and
     * the next allocation of that size wrote over it. The arena keeps its own
     * page table the same way (base_hash_arena::at_begin). statistics are the
     * shard's to put back, through its stats stream.
     */
    struct saved_state {
        size_t last_page_allocated{0};
        logical_address highest_reserve_address{nullptr};
        uint64_t last_heap_bytes{0};
        uint64_t ticker{1};
        uint64_t allocated{0};
        size_t fragmentation{0};
        free_list emancipated{nullptr};
        address_set fragmented{};
        address_set erased{};
    };
    std::unique_ptr<saved_state> at_begin{};

    // arena virtualization start
    storage &retrieve_page(size_t page, bool modify = false) {

        if (modify) {
            page_modifications::inc_ticker(page); // inform virtual pointers things changed here
            return *(storage*)main.get_page_data({page,LPageSize,ap}, modify);
        }
        return *(storage*)main.get_page_data({page,LPageSize,ap}, modify);
    }

    [[nodiscard]] const storage &retrieve_page(size_t page) const {
        return *(const storage*)main.get_page_data({page, LPageSize, ap}, false);//main.read(page);
    }

    [[nodiscard]] size_t max_logical_address() const {
        return main.max_logical_address();
    }

    size_t allocate() {
        return main.allocate();
    }

    [[nodiscard]] bool has_free() const {
        return main.has_free();
    }

    [[nodiscard]] bool is_free(size_t page) const {
        return main.is_free(page);
    }

    void free_page(size_t page) {
        main.free_page(page);
    }

    bool has_page(size_t page) const {
        return main.has_page(page);
    }

    void iterate_arena(const std::function<void(size_t, size_t &)> &iter) {
        main.iterate_arena(iter);
    }

    void iterate_arena(const arena::hash_type& arena, const std::function<void(size_t, size_t)> &iter) const {
        main.iterate_arena(arena, iter);
    }

    const arena::hash_type& get_arena() const {
        return main.get_arena();
    }

    void iterate_arena(const std::function<void(size_t, const size_t &)> &iter) const {
        main.iterate_arena(iter);
    }


    uint8_t* get_page_data(logical_address at) {
        if (at.offset() > LPageSize) {
            abort_with("offset too large");
        }
        return main.get_page_data({at.page(),at.offset(),ap},true);
    }
    const uint8_t* get_page_data(logical_address at) const {
        if (at.offset() > LPageSize) {
            abort_with("offset too large");
        }

        return main.get_page_data({at.page(),at.offset(),ap},false);
    }
    /** a read, whatever the constness of the caller - TODO 416 */
    const uint8_t* read_page_data(logical_address at) const {
        return get_page_data(at);
    }
    uint8_t * get_alloc_page_data(logical_address at, size_t size) {
        if (size > LPageSize) {
            abort_with("allocation too large");
        }
        if (at.offset() == 0) {
            return main.get_alloc_page_data({at.page(),0,ap},size);
        }
        return main.get_alloc_page_data({at.page(),at.offset(), ap},size);
    }
    // arena virtualization end


    [[nodiscard]] static bool is_null_base(const logical_address &at) {
        return at.is_null_base();
    }

    [[nodiscard]] static bool is_null_base(size_t at) {
        return logical_address::is_null_base(at);
    }

    [[nodiscard]] size_t last_block() const {
        return main.max_logical_address();
    }


    std::pair<size_t, storage &> allocate_page_at(size_t at, size_t) {
        // the caller writes the page's storage through this - TODO 416
        auto &page = retrieve_page(at, true);
        return {at, page};
    }
    // this function looks like it should be in another class - but it handles the allocation clock
    std::pair<size_t, storage &> alloc_with_clock(size_t ps) {
        auto at = allocate(); // tell the accountants you want budget to get a page
        if (is_null_base(at)) { // skip the null bases and make another allocation (that we don't pay for physically)
            at = allocate();
        }
        last_page_allocated = at;
        main.get_alloc_page_data({at,0,ap}, page_size); // tell the engineers to make a page at the specified position
        return allocate_page_at(at, ps);
    }

    std::pair<size_t, storage &> create_if_required(size_t size) {
        static_assert((size_t)LPageSize<(size_t)page_size);
        static_assert((size_t)LPageSize==(size_t)(page_size - sizeof(storage)));

        if (size > LPageSize) {
            return alloc_with_clock(size);
        }
        if (last_page_allocated == 0) {
            return alloc_with_clock(LPageSize);
        }

        auto &last = retrieve_page(last_page_allocated, true);
        if (last.empty()) {
            abort();
        }
        if (last.write_position + size >= LPageSize) {
            return alloc_with_clock(LPageSize);
        }
        return {last_page_allocated, last};
    }

    /*
     * The rare branches of basic_resolve, kept out of it - TODO 811. With the logging
     * inline every resolve set up a big stack frame with a canary for it, and that
     * frame was most of what resolving an address cost.
     */
    [[gnu::cold, gnu::noinline]] void trace_resolve(logical_address at, bool modify) const {
        barch::log({"page trace [", main.name, "]:", at.address(), at.page(), at.offset(), "for",modify ? "write":"read"});
    }
    [[gnu::cold, gnu::noinline, noreturn]] void resolve_failed(logical_address at, const char* what) const {
        barch::err({"failure for",main.name,at.address(), at.page(), at.offset()});
        throw_exception<std::runtime_error>(what);
    }

    uint8_t *basic_resolve(logical_address at, bool modify = false) {
        if (opt_page_trace) [[unlikely]] {
            trace_resolve(at, modify);
        }
        if (test_memory == 1) {
            if (!allocated) [[unlikely]] {
                // reached with an address read out of a shard file as well as with a
                // genuine use after free, and the loader cannot tell them apart. Throwing
                // lets shard::load report the file it could not read; aborting took the
                // whole process down, and inside valkey it hung it instead. See TODO 42
                resolve_failed(at, "use after free - no data allocated");
            }
            if (opt_check_freed && erased.contains(at.address())) [[unlikely]] {
                resolve_failed(at, "use after free");
            }
        }
        if (at.null()) return nullptr;
        if (at.offset() > LPageSize) [[unlikely]] {
            abort_with("offset too large");
        }
        // read<> and modify<> used to both arrive here as a write, which inside
        // a transaction made every read copy its page - TODO 416
        return main.get_page_data({at.page(),at.offset(),ap}, modify);
    }

    void invalid(logical_address at) const {
        if (!opt_validate_addresses) return;
        valid(at);
    }

    void valid(logical_address at) const {
        if (!opt_validate_addresses) return;

        if (at == 0) return;
        auto pg = at.page();
        if (pg > max_logical_address()) {
            throw std::runtime_error("invalid page");
        }
        if (is_free(pg)) {
            throw std::runtime_error("deleted page");
        }
        const auto &t = retrieve_page(at.page());
        if (t.size == 0) {
            throw std::runtime_error("invalid page size");
        }
        if (t.write_position <= at.offset()) {
            throw std::runtime_error("invalid page write position");
        }
    }


    std::pair<heap::buffer<uint8_t>, size_t> get_page_buffer_inner(size_t at) const {
        if (is_null_base(at)) return {};
        if (!has_page(at)) return {};
        auto &t = retrieve_page(at);
        if (t.empty()) return {};
        valid({at, 0, ap});

        return {heap::buffer{read_page_data({at,0, ap}), t.write_position}, t.write_position};
    }
    std::pair<const uint8_t*, size_t> get_page_ptr_inner(size_t at) const {
        if (is_null_base(at)) return {};
        if (!has_page(at)) return {};
        auto &t = retrieve_page(at);
        if (t.empty()) return {};
        valid({at, 0, ap});

        return {read_page_data({at,0, ap}), t.write_position};
    }

public:
    const std::string& get_name() const { return main.name; }

    /*
     * What this allocator's arena costs in address space and in RAM - TODO 340.
     * `resident_bytes` asks the kernel with mincore and is the expensive one of
     * the three; see the note on it in hash_arena.h.
     */
    [[nodiscard]] size_t mapped_bytes() const {
        return main.mapped_bytes();
    }
    [[nodiscard]] size_t resident_bytes() const {
        return main.resident_bytes();
    }

    /** freed pages' RAM back to the kernel, at most `max_pages` - TODO 824 */
    size_t release_free_pages(size_t max_pages) {
        return main.release_free_pages(max_pages);
    }
    /** RAM behind `len` bytes at `at` that nothing reads, back to the kernel - TODO 824 */
    size_t release_span(logical_address at, size_t len) {
        return main.release_span(at.page(), at.offset(), len);
    }
    [[nodiscard]] bool is_file_backed() const {
        return main.is_file_backed();
    }

    void set_opt_trace_page(bool value) {
        opt_page_trace = value;
    }


    [[nodiscard]] uint64_t get_allocated() const {
        return allocated;
    }
    void shrinkLast() {
        main.shrinkLast();
    }
    void free(logical_address at, size_t sz) {
        sz = pad(sz);
        size_t size = sz + test_memory;
        // a write: the check byte below is cleared through it
        uint8_t *d1 = (test_memory == 1) ? basic_resolve(at, true) : nullptr;
        if (allocated < size) {
            barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
            abort_with("invalid allocation data");
        }
        if (this->opt_page_trace) {
            barch::log({"freeing from [",main.name,"] size", size,"at",at.address(),"allocated",allocated});
        }

        if (at.address() == 0 || size == 0) {
            barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
            abort_with("invalid address");
        }
        if (test_memory == 1 && d1[sz] != at.address() % 255) {
            barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
            abort_with("memory address check failure");
        }
        page_modifications::inc_ticker(at.page());
        // A copy of the page in a transaction can fail. Nothing has changed
        // yet when it does - TODO 1117.
        auto &t = retrieve_page(at.page(), true);   // size and fragmentation change below
        allocated -= size;
        if (test_memory == 1)
            d1[sz] = 0;
        if (t.size == 0) {
            abort();
        }
        if (initialize_memory == 1) {
            //memset(d1, 0, size);
        }
        if (test_memory && opt_check_freed) {
            if (erased.count(at.address())) {
                barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
                abort_with("memory erased (double free)");
            }
            note_erased(at.address());
        }
        statistics::add_logical(-(int64_t) size);
        if (ap) ap->owned.logical -= (int64_t) size;
        if (t.size == 1) {
            auto tp = at.page();

            if (is_free(tp)) {
                barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
                abort_with("freeing a free page");
            }
            if (last_page_allocated == tp) {
                last_page_allocated = 0;
            }
            t.size = 0;
            //t.modifications = 0;
            if (fragmentation < t.fragmentation) {
                barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
                abort_with("invalid fragmentation");
            }
            fragmentation -= t.fragmentation;
            t.clear();
            if (test_memory == 1 && opt_check_freed) {
                emancipated.each(at.page(),[&](size_t p, uint32_t unused(s), uint32_t o) {
                    logical_address la(p,o,ap);
                    erased.erase(la.address());
                });
            }
            emancipated.erase(at.page());
            free_page(at.page());

            fragmented.erase(at.page());
            //free_pages.push_back(at.page());

            if (fragmentation < t.fragmentation) {
                barch::log({"failure for",main.name,at.address(), at.page(), at.offset()});
                abort_with("invalid fragmentation");
            }
        } else {
            remember_free(at, size); // for later re-use
            t.size--;
            if (t.fragmentation + size > t.write_position) {
                abort();
            }
            t.fragmentation += size;
            fragmentation += size;
            note_fragmented(at.page());
        }
    }

    /*
     * A free must not fail for want of memory. The tree has already let go of
     * the block. When the free list or the fragmented set cannot grow, the
     * block stays a hole that is counted as fragmentation but not reused. The
     * page is still whole - TODO 1117.
     */
    void remember_free(logical_address at, unsigned size) noexcept {
        try {
            emancipated.add(at, size);
        } catch (const std::bad_alloc&) {
            ++statistics::free_list_drops;
        }
    }
    void note_fragmented(size_t page) noexcept {
        try {
            fragmented.insert(page);
        } catch (const std::bad_alloc&) {
            ++statistics::free_list_drops;
        }
    }
    // UAF tracking must not throw mid-free after allocated/check-byte changed - TODO 1192
    void note_erased(uint64_t addr) noexcept {
        try {
            erased.insert(addr);
            ++statistics::use_after_free_tracked;
        } catch (const std::bad_alloc&) {
            ++statistics::free_list_drops;
        }
    }

    /**
     * Give back the tail of an allocation without moving what is left of it.
     *
     * For compressing a value in place - see TODO 308. The caller has already
     * written the shorter value and fixed the leaf's own length; this hands the
     * tail back to the free list and fixes the accounting. Nothing is zeroed and
     * nothing moves, so the address stays valid and the tree does not have to be
     * told anything.
     *
     * The caller is responsible for leaving the tail readable by whatever walks
     * the page - `page_iterator` steps by `leaf::next_leaf()`, so the tail has
     * to hold a leaf header that is marked deleted and reports exactly this
     * size. That is `shard::shrink_leaf`.
     *
     * Returns the number of bytes handed back, or 0 when there was nothing
     * worth giving back.
     */
    size_t shrink(logical_address at, size_t old_sz, size_t new_sz) {
        const size_t old_total = pad(old_sz) + test_memory;
        const size_t new_total = pad(new_sz) + test_memory;
        if (new_total >= old_total) return 0;
        const size_t tail = old_total - new_total;
        // the smallest leaf that can describe itself: sizeof(leaf) plus the
        // hidden key terminator, plus its own test byte
        if (tail < 5) return 0;
        if (allocated < tail) {
            barch::log({"failure for", main.name, at.address(), at.page(), at.offset()});
            abort_with("invalid allocation data");
        }

        uint8_t *d1 = (test_memory == 1) ? basic_resolve(at, true) : nullptr;
        if (test_memory == 1) {
            // the check byte sat at the end of the old allocation and has to
            // move to the end of the new one, or the eventual free of this leaf
            // reports a corruption that is not there
            if (d1[pad(old_sz)] != at.address() % 255) {
                barch::log({"failure for", main.name, at.address(), at.page(), at.offset()});
                abort_with("memory address check failure");
            }
            d1[pad(old_sz)] = 0;
            d1[pad(new_sz)] = at.address() % 255;
        }

        page_modifications::inc_ticker(at.page());
        auto &t = retrieve_page(at.page(), true);
        if (t.size == 0) {
            abort_with("shrinking on an empty page");
        }
        if (t.fragmentation + tail > t.write_position) {
            abort_with("invalid fragmentation");
        }

        allocated -= tail;
        statistics::add_logical(-(int64_t) tail);
        if (ap) ap->owned.logical -= (int64_t) tail;

        /*
         * The tail becomes a free block like any other. t.size is deliberately
         * not touched: there is still one allocation here, it is just smaller,
         * and the block added below is what a later new_address may take.
         */
        logical_address tail_at{at.page(), at.offset() + new_total, ap};
        if (test_memory == 1 && opt_check_freed) {
            note_erased(tail_at.address());
        }
        remember_free(tail_at, tail);
        t.fragmentation += tail;
        fragmentation += tail;
        note_fragmented(at.page());
        return tail;
    }

    float fragmentation_ratio() const {
        return (float) emancipated.get_added() / (float(allocated) + 0.0001f);
    }

    // TODO: this function may cause to much latency when the arena is large
    // maybe just dont iterate through everything - it doesnt need to get
    // every page
    heap::vector<size_t> create_fragmentation_list(size_t max_pages) const {
        heap::vector<size_t> pages;
        if (fragmented.empty()) return {};
        for (auto page: fragmented) {
            pages.push_back(page);
            if (pages.size() >= max_pages) {
                return pages;
            }
        }
        return pages;
    }
    float page_fragmentation() const {
        return main.fragmentation();
    }

    size_t get_page_count() const {
        return main.page_count();
    }

    size_t max_allocated_page_num() const {
        return main.max_allocated_page_num();
    }
    size_t get_max_accessible_page() const {
        return main.get_max_accessible_page();
    }
    bool is_page_allocated(size_t page) const {
        return !main.is_free(page);
    }
    std::pair<heap::buffer<uint8_t>, size_t> get_page_buffer(size_t at) const {
        return get_page_buffer_inner(at);
    }
    std::pair<const uint8_t*, size_t> get_page_ptr(size_t at) const {
        return get_page_ptr_inner(at);
    }
    std::pair<heap::buffer<uint8_t>, size_t> get_lru_page() {
        return {{}, 0};
    }

    template<typename T>
    T *read(logical_address at) const {
        if (at.null()) return nullptr;
        static_assert(sizeof(T) < LPageSize);
        const uint8_t *d = const_cast<logical_allocator*>(this)->basic_resolve(at);
        return (T *) d;
    }

    template<typename T>
    T *modify(logical_address at) {
        if (at.null()) return nullptr;
        static_assert(sizeof(T) < LPageSize);
        uint8_t *d = basic_resolve(at, true);
        return (T *) d;
    }
    [[nodiscard]] bool is_from(const uint8_t* add) const {
        return main.is_from(add);
    }
    logical_address new_address(size_t sz) {
        logical_address r{ap};
        new_address(r, sz);
        return r;
    }
    // this reduces the total amount pf different allocations sizes possible
    size_t pad(size_t size) const {

        return alloc_pad(size);
    }
    /**
     * Allocates `sz` bytes and zeroes them. A caller that writes the first `written`
     * bytes itself passes that count, and only the rest are zeroed: the padding, or
     * nothing. make_leaf does this, since a leaf writes all of its bytes - TODO 965.
     */
    uint8_t *new_address(logical_address &r, size_t sz, size_t written = 0) {
        if (written > sz) abort();
        sz = pad(sz);
        size_t size = sz + test_memory;

        r = emancipated.get(size);
        if (!r.null() && r.page() <= max_logical_address() && !retrieve_page(r.page()).empty()) {
            if (test_memory && opt_check_freed) {
                erased.erase(r.address());
            }
            auto &pcheck = retrieve_page(r.page(), true);   // written just below

            PageSizeType w = r.offset();
            if (w + size > pcheck.write_position) {
                pcheck.write_position = w + size;
            }
            std::pair<size_t, storage &> at = {r.page(), pcheck};

            // last_page_allocated should not be set here
            at.second.size++;
            //at.second.modifications++;
            if (at.second.fragmentation < size) {barch::log({"failure for",main.name,r.address(), r.page(), r.offset()});
                abort_with(" no fragmentation?");
            }
            at.second.fragmentation -= size;
            if (fragmentation >= size)
                fragmentation -= size;
            else
                fragmentation = 0;
            if (at.second.fragmentation == 0)
                fragmented.erase(r.page());
            invalid(r);

            uint8_t *pd = get_alloc_page_data(r, sz);
            if (test_memory == 1 && pd[sz] != 0) {
                barch::log({"failure for",main.name,r.address(), r.page(), r.offset()});
                abort_with("address check failed");
            }
            if (test_memory == 1)
                pd[sz] = r.address() % 255;

            allocated += size;
            statistics::add_logical((int64_t) size);
            if (ap) ap->owned.logical += (int64_t) size;
            if (initialize_memory == 1) {
                memset(pd + written, 0, sz - written);
            }

            if (this->opt_page_trace) {
                barch::log({"allocate size [",main.name,"]", size,"at",r.address(),"from freelist","allocated",allocated});
            }
            return pd;
        }
        auto at = create_if_required(size);
        if (is_null_base(at.first)) {
            abort();
        }
        if (at.second.write_position + size > LPageSize) {
            abort();
        }
        last_page_allocated = at.first;
        logical_address ca(at.first, at.second.write_position, ap);
        at.second.write_position += size;
        at.second.size++;

        if (test_memory) {
            invalid(ca);
            if (opt_check_freed)
                erased.erase(ca.address());
        }
        uint8_t *rd = get_alloc_page_data(ca, size);

        if (initialize_memory == 1) {
            memset(rd + written, 0, sz - written);
        }
        /*
         * The next allocation from this page lands right after this one, on lines
         * nothing has touched yet. Ask for them now - TODO 868. It saved 3.7% of the
         * cycles per key of a fill. A third line saved nothing more. A prefetch past
         * the page's end is harmless: it never faults.
         */
        __builtin_prefetch(rd + size + 64, 1, 3);
        __builtin_prefetch(rd + size + 128, 1, 3);

        if (test_memory == 1)
            rd[sz] = ca.address() % 255;

        allocated += size;
        auto *data = (test_memory == 1) ? basic_resolve(ca) : nullptr;
        if (test_memory == 1 && data[sz] != ca.address() % 255) {
            barch::log({"failure for",main.name,r.address(), r.page(), r.offset()});
            abort_with("memory address check failure");
        }


        statistics::add_logical((int64_t) size);
        if (ap) ap->owned.logical += (int64_t) size;
        r = ca;
        if (this->opt_page_trace) {
            barch::log({"allocate size [",main.name,"]", size,"at",r.address(),"as new","allocated",allocated});
        }

        return rd;
    }


    size_t full_vacuum() {

        if (!last_heap_bytes) last_heap_bytes = statistics::value_bytes_compressed;

        return 0;
    }

    void context_vacuum() {
    }


    size_t vacuum() const {

        return 0;
    }
    void iterate_pages(const std::function<void(size_t, size_t, const heap::buffer<uint8_t> &)> &found_page) const {
        heap::buffer<uint8_t> pdata;
        iterate_arena([&](size_t page, const size_t &) -> void {
            if (is_null_base(page)) return;
            size_t wp = 0;
            if (!is_free(page)) {
                wp = retrieve_page(page).write_position;
                pdata = heap::buffer{read_page_data({page,0,this->ap}), wp};
            }
            auto pb = get_page_buffer(page);
            found_page(pb.second, page, pb.first);
        });
    }
    /*
     * Test knob, TODO 825: BARCH_TEST_WALK_WRITER_MS=<ms> puts a writer in the queue
     * the first time a held walk is about to read a page, and waits until it is
     * there. Not at the start of the walk: a chain's first level can have no pages,
     * and its walk ends before any read lock is taken. It's the order
     * that stalled KEYS in a transaction on CI. The writer gives up after <ms>. It is
     * detached, so the shard has to outlive that; only a test sets this.
     */
    static void queue_test_writer(barch::latch_t& latch) {
        static const long ms = [] {
            const char* v = std::getenv("BARCH_TEST_WALK_WRITER_MS");
            return v ? std::atol(v) : 0L;
        }();
        static std::atomic<bool> done{false};
        if (ms <= 0 || done.exchange(true)) return;
        std::thread([&latch] {
            if (latch.try_lock_for(std::chrono::milliseconds(ms))) latch.unlock();
        }).detach();
        while (!latch.writer_waiting()) std::this_thread::yield();
    }
    // this function locks (but only a small time)  and doesnt require further locking outside
    void iterate_pages(barch::latch_t& latch, const std::function<bool(size_t, size_t, const heap::buffer<uint8_t> &)> &found_page) {
        /*
         * This scan's own count - TODO 622. It used to go in opt_iterate_workers,
         * written with no lock by every scan and read by this one's workers as they
         * split the pages, so a scan that started with another count changed the
         * split under this one, and a save read the field while a scan wrote it.
         * The field is still written to and read from the shard file, as it was.
         */
        /*
         * A caller that holds the latch already walks the pages itself - TODO 825. A
         * glob in a transaction holds each shard for reading. Its workers are other
         * threads, so their read locks can't reuse that hold: they queue behind any
         * writer that is waiting, and the writer waits for the caller, who waits for
         * the workers. Nothing moved until the writer's own timeout. The caller's
         * read locks below reuse its hold, so no writer can get between.
         */
        const bool held = latch.held_shared_by_this_thread();
        const unsigned workers_n = held ? 1 : std::max<unsigned>(1, (unsigned) barch::get_iteration_worker_count());
        std::atomic<bool> stop = false;
        arena::hash_type arena;
        {
            // copy arena under read lock
            std::shared_lock guard(latch);
            arena = main.get_arena(); // the arena is a relatively small object which does not take long to copy
        }
        auto work =[this,&arena,&latch,held,workers_n,&found_page,&stop,budget=barch::work::shared_current()](unsigned iwork) {
            barch::measurement::scope worker_budget(budget);
            // safely iterate over arena
            iterate_arena(arena, [&]( size_t page, size_t) -> void {
                if (stop) return;
                if (is_null_base(page)) return;
                if (page % workers_n == iwork) {
                    unsigned wp = 0;
                    heap::buffer<uint8_t> pdata;
                    if (held) queue_test_writer(latch);
                    {
                        // copy under read lock
                        std::shared_lock guard(latch);
                        if (!is_free(page)) {
                            wp = retrieve_page(page).write_position;
                            pdata = heap::buffer{read_page_data({page,0,this->ap}), wp};
                        }
                    }
                    if (wp) {
                        stop = !found_page(wp, page, pdata);
                    }
                }
            });
        };
        if (held) {
            work(0);
            return;
        }
        std::vector<std::thread> workers{workers_n};
        for (unsigned iwork = 0; iwork < workers_n; iwork++) {
            workers[iwork] = std::thread(work, iwork);
        }
        for (auto &worker: workers) worker.join();
    }

public:
    /**
     * The allocator state that travels with an arena, wherever it is written - the
     * shard file and the mapped-arena snapshot both use this, so the two cannot
     * come to disagree about what a load has to restore. See TODO 262.
     */
    std::function<void(std::ostream &of)> state_writer(
            const std::function<void(std::ostream &of)> &extra1) const {
        return [this, &extra1](std::ostream &of) {
            write_state(of);
            extra1(of);
        };
    }

    bool save_extra(const arena::hash_arena &copy, const std::string &filename,
                    const std::function<void(std::ostream &of)> &extra1) const {
        named_files.store(true, std::memory_order_relaxed);
        return copy.save(barch::data_path(copy.name+filename), state_writer(extra1));
    }

    /** the snapshot beside a mapped arena, from the live one - TODO 262, 510 */
    bool snapshot_extra(const std::function<void(std::ostream &of)> &extra1, uint64_t pair) const {
        return main.save_snapshot(state_writer(extra1), pair);
    }
    /** the pair token of the snapshot the last load mapped back, 0 for a file - TODO 510 */
    [[nodiscard]] uint64_t snapshot_pair() const {
        return main.snapshot_pair();
    }
    bool self_save_extra(const std::string &filename,
                    const std::function<void(std::ostream &of)> &extra1) const {

        return save_extra(main, filename, extra1);
    }
    /** where self_save_extra puts the file for this extension */
    [[nodiscard]] std::string file_name(const std::string &ext) const {
        named_files.store(true, std::memory_order_relaxed);
        // in the data directory, not the working one - TODO 526
        return barch::data_path(main.name + ext);
    }
    /** self_save_extra up to the rename: the wal, whole and synced - TODO 464 */
    bool write_wal_extra(const std::string &ext,
                         const std::function<void(std::ostream &of)> &extra1) const {
        named_files.store(true, std::memory_order_relaxed);
        return main.write_wal(barch::data_path(main.name + ext), state_writer(extra1));
    }
    /*
     * Whether anything has asked for this allocator's file: a save, a load, a retrieve,
     * all of which name it through these. One that never did has no file, and a
     * transaction's overlay and read log removing files that were never there was six
     * failed unlinks a transaction - TODO 711.
     */
    mutable std::atomic<bool> named_files{false};
    bool delete_files(const std::string &filename) const {
        if (!named_files.load(std::memory_order_relaxed))
            return false;
        std::string fname = barch::data_path(main.name+filename);
        return std::remove(fname.c_str())==0;
    }
    void write_emancipated(std::ostream& of) const {
        uint64_t written = 0, skipped = 0;
        address_set duplicates;
        emancipated.each([&]( size_t page, uint32_t size, uint32_t offset ) {
            logical_address at{page,offset,emancipated.alloc};
            if (!duplicates.contains(at.address())) { // it seems some items are added multiple times
                writep(of, page);
                writep(of, offset);
                writep(of, size);
                ++written;
                duplicates.insert(at.address());
            }else {
                ++skipped;
            }
        });
        writep(of, (size_t)0);
        writep(of, (uint32_t)0);
        writep(of, (uint32_t)0);
        writep(of, written);
        if (skipped)
            barch::err({"skipped duplicate entries",skipped});
    }
    /**
     * Checked free-list reader shared by file loads, snapshots, and streams - TODO 1229.
     * Stages into caller-supplied containers so a failed load leaves live state intact.
     */
    void read_emancipated_into(std::istream& in, free_list& dst_free, address_set& dst_erased) const {
        uint64_t read = 0, written = 0;
        for (;;) {
            size_t page = 0;
            uint32_t sz = 0, o = 0;
            readp(in, page);
            readp(in, o);
            readp(in, sz);
            if (in.fail())
                throw std::runtime_error("free list is cut short");
            if (sz == 0)
                break;
            if (o > (uint32_t) LPageSize || sz > (uint32_t) LPageSize - o)
                throw std::runtime_error("free list entry is out of range");
            ++read;
            logical_address at{page, o, dst_free.alloc};
            dst_free.add(at, sz);
            if (test_memory == 1 && opt_check_freed) {
                dst_erased.insert(at.address());
            }
        }
        readp(in, written);
        if (in.fail() || written != read)
            throw std::runtime_error("free list count does not add up");
    }

    /** staged allocator state loaded by load_extra and stream_load - TODO 1229 */
    struct loaded_state {
        bool opt_validate_addresses{false};
        bool opt_move_decompressed_pages{false};
        unsigned opt_iterate_workers{1};
        logical_address highest_reserve_address{nullptr};
        uint64_t last_heap_bytes{0};
        uint64_t ticker{1};
        uint64_t allocated{0};
        size_t fragmentation{0};
        free_list emancipated;
        address_set erased{};
        explicit loaded_state(abstract_leaf_pair* a) : highest_reserve_address(0, a), emancipated(a, false) {}
    };

    void read_state_into(std::istream& in, loaded_state& dst,
                         const std::function<void(std::istream&)>& extra1) const {
        int64_t ts = 0;
        readp(in, ts);
        bool opt_enable_lru = false;
        readp(in, opt_enable_lru);
        readp(in, dst.opt_validate_addresses);
        readp(in, dst.opt_move_decompressed_pages);
        readp(in, dst.opt_iterate_workers);

        size_t loaded_last_page = 0;
        readp(in, loaded_last_page);
        readp(in, dst.highest_reserve_address);
        readp(in, dst.last_heap_bytes);
        readp(in, dst.ticker);
        readp(in, dst.allocated);
        readp(in, dst.fragmentation);
        if (in.fail())
            throw std::runtime_error("allocator state is cut short");
        read_emancipated_into(in, dst.emancipated, dst.erased);
        extra1(in);
    }

    void commit_loaded_state(loaded_state& src) {
        opt_validate_addresses = src.opt_validate_addresses;
        opt_move_decompressed_pages = src.opt_move_decompressed_pages;
        opt_iterate_workers = src.opt_iterate_workers;
        last_page_allocated = 0;
        highest_reserve_address = src.highest_reserve_address;
        last_heap_bytes = src.last_heap_bytes;
        ticker = src.ticker;
        allocated = src.allocated;
        fragmentation = src.fragmentation;
        emancipated = src.emancipated;
        erased = std::move(src.erased);
        if (test_memory == 1 && opt_check_freed && !erased.empty()) {
            statistics::use_after_free_tracked += erased.size();
        }
        fragmented.clear();
        iterate_arena([&](size_t page, const size_t&) {
            if (!is_null_base(page) && retrieve_page(page).fragmentation > 0) {
                note_fragmented(page);
            }
        });
    }

    /**
     * The allocator's own part of a saved arena - counters and the free list -
     * without the caller's extra that follows it in the file. state_writer is this
     * plus that extra, so the file and a backup can't drift apart. TODO 416.
     */
    void write_state(std::ostream &of) const {
        int64_t ts = 0;                 // 8 bytes on disk on every platform
        writep(of, ts);
        bool opt_enable_lru = false;
        writep(of, opt_enable_lru);
        writep(of, opt_validate_addresses);
        writep(of, opt_move_decompressed_pages);
        writep(of, opt_iterate_workers);

        writep(of, last_page_allocated);
        writep(of, highest_reserve_address);
        writep(of, last_heap_bytes);
        writep(of, ticker);
        writep(of, allocated);
        writep(of, fragmentation);
        write_emancipated(of);
    }

    /**
     * This arena's shard file minus the page bytes and the shard's extra - TODO 416:
     * the version and arena header, write_state, the page count and every page's
     * record header. A backup keeps this beside the pages a walk hands out; the file
     * is this with the shard's stats block (leaves only) spliced in after the state
     * and each page's bytes after its record header.
     */
    void write_free_list(std::ostream &of) const {
        main.write_layout(of, [this](std::ostream &o) { write_state(o); });
    }

    /**
     * What a streamed arena starts with - TODO 418: the arena header, write_state,
     * then `extra1` (the shard's stats for the leaf arena). The page records follow
     * it; see base_hash_arena::stream_retrieve.
     */
    void write_stream_prefix(std::ostream &of, const std::function<void(std::ostream &of)> &extra1) const {
        main.write_header(of);
        write_state(of);
        extra1(of);
    }

    /** read a streamed arena back, the same way load_extra reads a file */
    bool stream_load(std::istream &in, const std::function<void(std::istream &of)> &extra1) {
        try {
            loaded_state staged{ap};
            auto reader = [&](std::istream &in1) {
                read_state_into(in1, staged, extra1);
            };
            if (main.stream_load(in, reader)) {
                commit_loaded_state(staged);
                return true;
            }
        } catch (std::exception &e) {
            barch::err({e.what(), __FILE__, __LINE__});
            ++statistics::exceptions_raised;
        }
        return false;
    }

    [[nodiscard]] const arena::hash_arena &get_main() const {
        return main;
    }
    [[nodiscard]] arena::hash_arena &get_main() {
        return main;
    }

    bool load_extra(const std::string &filenname, const std::function<void(std::istream &of)> &extra1) {
        named_files.store(true, std::memory_order_relaxed);     // a snapshot's load too
        try {
            /*
             * The snapshot first, when there is one. It restores the same state
             * through the same reader and the pages come from the mapping rather
             * than being copied out of the shard file - which is the whole saving.
             * Anything wrong with it and this falls through to the load that would
             * have happened anyway. See TODO 262.
             */
            {
                loaded_state staged{ap};
                auto reader = [&](std::istream &in) {
                    read_state_into(in, staged, extra1);
                };
                if (main.load_snapshot(reader)) {
                    commit_loaded_state(staged);
                    return true;
                }
            }
            {
                loaded_state staged{ap};
                auto reader = [&](std::istream &in) {
                    read_state_into(in, staged, extra1);
                };
                if (main.load(barch::data_path(main.name + filenname), reader)) {
                    commit_loaded_state(staged);
                    return true;
                }
            }
        } catch (std::exception &e) {
            barch::err({e.what(), __FILE__, __LINE__});
            ++statistics::exceptions_raised;
        }

        return false;
    }

    void begin() {
        main.begin();
        at_begin = std::make_unique<saved_state>();
        at_begin->last_page_allocated = last_page_allocated;
        at_begin->highest_reserve_address = highest_reserve_address;
        at_begin->last_heap_bytes = last_heap_bytes;
        at_begin->ticker = ticker;
        at_begin->allocated = allocated;
        at_begin->fragmentation = fragmentation;
        at_begin->emancipated = emancipated;
        at_begin->emancipated.tobe = emancipated.tobe;   // operator= leaves it out
        at_begin->fragmented = fragmented;
        at_begin->erased = erased;
    }


    void commit() {
        main.commit();
        at_begin.reset();
    }

    void rollback() {
        main.rollback();
        if (!at_begin)
            return;
        last_page_allocated = at_begin->last_page_allocated;
        highest_reserve_address = at_begin->highest_reserve_address;
        last_heap_bytes = at_begin->last_heap_bytes;
        ticker = at_begin->ticker;
        allocated = at_begin->allocated;
        fragmentation = at_begin->fragmentation;
        emancipated = at_begin->emancipated;
        emancipated.tobe = at_begin->emancipated.tobe;
        fragmented = std::move(at_begin->fragmented);
        erased = std::move(at_begin->erased);
        last_created_page = {};
        last_page_ptr = {};
        at_begin.reset();
    }

    void clear() {
        at_begin.reset();
        main.rollback();
        // Keep backing_space so per-space arena_dir/arena_map survive FLUSHDB/LOAD - TODO 1227.
        main = arena::hash_arena{main.name, main.get_backing_space()};
        last_page_allocated = {0};
        highest_reserve_address = nullptr;
        last_heap_bytes = 0;
        ticker = 1;
        allocated = 0;
        fragmentation = 0;

        last_vacuum_millis = std::chrono::high_resolution_clock::now();;
        emancipated.clear();

        fragmented = {};
        erased = {}; // for runtime use after free tests
        last_created_page = {};
        last_page_ptr = {};
    }

    [[nodiscard]] bool can_reset_keeping_pages() const {
        return main.can_reset_keeping_pages();
    }

    /** Reset all allocations in O(pages) while keeping mapped pages and backing files. */
    bool reset_keeping_pages() {
        if (!main.can_reset_keeping_pages())
            return false;
        for (const auto& [page, _] : main.get_arena()) {
            retrieve_page(page, true).clear();
        }
        at_begin.reset();
        if (!main.reset_keeping_pages())
            return false;
        last_page_allocated = {0};
        highest_reserve_address = nullptr;
        last_heap_bytes = 0;
        ticker = 1;
        allocated = 0;
        fragmentation = 0;
        last_vacuum_millis = std::chrono::high_resolution_clock::now();
        emancipated.clear();
        fragmented.clear();
        erased.clear();
        last_created_page = {};
        last_page_ptr = {};
        return true;
    }

    void set_opt_enable_lfu(bool enable_lfu) {
        opt_enable_lfu = enable_lfu;
    }

    [[nodiscard]] size_t get_bytes_allocated() const {
        return main.get_bytes_allocated();
    }
    [[nodiscard]] size_t get_bytes_in_free_list() const {
        return emancipated.get_added();
    }

    /**
     * Whole pages this arena has freed and kept for reuse - TODO 399.
     *
     * `free` has two ways out. One empties a page and calls free_page, which
     * puts the page on the arena's reusable list and takes its contents off
     * the emancipated one; the other leaves the page occupied and puts the
     * allocation on the emancipated list. So `get_bytes_in_free_list` only
     * ever sees the second kind, and a workload that frees whole pages -
     * a rebuild, an expiry sweep, a large DEL - reported nothing free at
     * all while the arena sat on the lot. Counted here rather than tracked
     * in a counter, because the reusable list is written from eight places
     * (clear, move, copy, reset among them) and a counter that has to be
     * right in all of them is the kind that goes wrong quietly.
     */
    [[nodiscard]] size_t get_bytes_in_free_pages() const {
        return main.reusable_free_pages() * (size_t) page_size;
    }

    /**
     * Everything this arena could hand out before it has to map more - TODO
     * 399. That is the pages above plus the tail of the mapping that has
     * never been handed out at all, because the block grows in steps and the
     * high water mark of pages in use rarely lands on the end of it. Probed:
     * 30,000 keys of 1,000 bytes mapped 80.2MB across the two arenas and had
     * 44.6MB in pages after they were all deleted - the other 35.6MB was
     * this, mapped and never used, and just as available.
     */
    [[nodiscard]] size_t get_bytes_arena_spare() const {
        size_t held = main.get_bytes_allocated();
        size_t busy = main.page_count() * (size_t) page_size;
        return held > busy ? held - busy : 0;
    }

    size_t first_page() const {
        return main.first_page();
    }

    size_t next_page(size_t start) const {
        return main.next_page(start);
    }
};

struct alloc_pair : public abstract_leaf_pair{


    size_t shard_number{};
    barch::latch_t latch{};
    /*
     * Set once a leaf with an expiry is made or loaded here, and only cleared
     * with the shard - TODO 1127. A leaf past its expiry is still a tree node, so
     * node counts only equal the live keys while this is false.
     */
    std::atomic<bool> expiry_seen{false};


    bool is_debug = false;
    std::string name{};
    std::string tk{};
    std::string tv{};
    art::value_type copy_key(const art::value_type& key) {
        tk.clear();
        tk.insert(tk.begin(), key.bytes, key.bytes + key.size);
        return {tk.data(), tk.size()};
    }
    art::value_type copy_value(const art::value_type& val) {
        tv.clear();
        tv.insert(tv.begin(), val.bytes, val.bytes + val.size);
        return {tv.data(), tv.size()};
    }
    logical_allocator nodes{this,"nodes"};
    logical_allocator leaves{this,"leaves"};
    // Exact lock-free per-page LRU side-table (TODO 985).
    // Keeps GET's LRU stamp off leaf::flags so it never races with whole-page
    // copies under a shared latch or triggers CoW faults.
    // Every leaf is at least sizeof(leaf) + 1 + test_memory (>= 5) bytes, so
    // `offset >> 2` is injective (zero collisions on a page).
    struct lru_page {
        static constexpr size_t word_count = page_size / 256; // 1 bit per 4 bytes
        std::array<std::atomic<uint64_t>, word_count> words{};
    };
    struct lru_l2 {
        static constexpr size_t fanout = 256;
        std::array<std::atomic<lru_page*>, fanout> pages{};
        ~lru_l2() {
            for (auto& p : pages)
                delete p.load(std::memory_order_relaxed);
        }
    };
    static constexpr size_t lru_l1_size = 256; // up to 65,536 leaf pages per shard
    struct lru_table {
        std::array<std::atomic<lru_l2*>, lru_l1_size> l1{};
        ~lru_table() {
            for (auto& p : l1)
                delete p.load(std::memory_order_relaxed);
        }
    };
    mutable std::atomic<lru_table*> lru{nullptr};

    [[nodiscard]] lru_page* find_lru_page(size_t page, bool create) const {
        const size_t i1 = page >> 8;
        const size_t i2 = page & 255;
        if (i1 >= lru_l1_size)
            return nullptr;
        lru_table* tbl = lru.load(std::memory_order_acquire);
        if (!tbl) {
            if (!create)
                return nullptr;
            auto* fresh = new lru_table();
            if (!lru.compare_exchange_strong(tbl, fresh, std::memory_order_acq_rel, std::memory_order_acquire))
                delete fresh;
            else
                tbl = fresh;
        }
        lru_l2* l2 = tbl->l1[i1].load(std::memory_order_acquire);
        if (!l2) {
            if (!create)
                return nullptr;
            auto* fresh = new lru_l2();
            if (!tbl->l1[i1].compare_exchange_strong(l2, fresh, std::memory_order_acq_rel, std::memory_order_acquire))
                delete fresh;
            else
                l2 = fresh;
        }
        lru_page* pg = l2->pages[i2].load(std::memory_order_acquire);
        if (!pg) {
            if (!create)
                return nullptr;
            auto* fresh = new lru_page();
            if (!l2->pages[i2].compare_exchange_strong(pg, fresh, std::memory_order_acq_rel, std::memory_order_acquire))
                delete fresh;
            else
                pg = fresh;
        }
        return pg;
    }
    void set_lru(logical_address at) const {
        if (auto* pg = find_lru_page(at.page(), true)) {
            const size_t bit = at.offset() >> 2;
            const uint64_t mask = 1ull << (bit & 63);
            auto& w = pg->words[bit >> 6];
            if ((w.load(std::memory_order_relaxed) & mask) == 0)
                w.fetch_or(mask, std::memory_order_relaxed);
        }
    }
    [[nodiscard]] bool is_lru(logical_address at) const {
        if (!lru.load(std::memory_order_relaxed)) [[likely]]
            return false;
        auto* pg = find_lru_page(at.page(), false);
        if (!pg)
            return false;
        const size_t bit = at.offset() >> 2;
        return (pg->words[bit >> 6].load(std::memory_order_relaxed) & (1ull << (bit & 63))) != 0;
    }
    void unset_lru(logical_address at) const {
        if (!lru.load(std::memory_order_relaxed)) [[likely]]
            return;
        auto* pg = find_lru_page(at.page(), false);
        if (!pg)
            return;
        const size_t bit = at.offset() >> 2;
        const uint64_t mask = 1ull << (bit & 63);
        auto& w = pg->words[bit >> 6];
        if ((w.load(std::memory_order_relaxed) & mask) != 0)
            w.fetch_and(~mask, std::memory_order_relaxed);
    }
    explicit alloc_pair(size_t shard_number) : shard_number(shard_number), nodes(this,"nodes_"+std::to_string(shard_number)),leaves(this,"leaves_"+std::to_string(shard_number)) {
        latch.set_label("#" + std::to_string(shard_number));
    }
    alloc_pair(size_t shard_number,const std::string& name) : shard_number(shard_number), name(name), nodes(this,"nodes_"+name+std::to_string(shard_number),name),leaves(this,"leaves_"+name+std::to_string(shard_number),name) {
        latch.set_label(name + "#" + std::to_string(shard_number));
    }
    logical_allocator& get_nodes() {
        return nodes;
    };
    logical_allocator& get_leaves() {
        return leaves;
    }
    const logical_allocator& get_nodes() const {
        return nodes;
    };
    const logical_allocator& get_leaves() const {
        return leaves;
    }

    void shrink() {
        leaves.shrinkLast();
        nodes.shrinkLast();
    }
    size_t release_free_pages(size_t max_pages) {
        return leaves.release_free_pages(max_pages) + nodes.release_free_pages(max_pages);
    }

    virtual ~alloc_pair() {
        delete lru.load(std::memory_order_relaxed);
    }

};

#endif //COMPRESS_H
