//
// Created by linuxlite on 2/10/25.
//

#ifndef SASTAM_H
#define SASTAM_H
#include <algorithm>
#include <cstdlib>
#include <atomic>
#include <cstring> // for memcpy
#include <new> // bad_alloc, bad_array_new_length
#include <memory>
#include <set>
#include <statistics.h>
#include <stdexcept>
#include <vector>
#include <ankerl/unordered_dense.h>
#include <jg/dense_hash_map.hpp>
#include "shared_mutex.h"
#include "debuggable_server_lock.h"
#include "key_hash.h"
#define unused_arg
#define unused(x)

#    if defined(__GNUC__) || defined(__INTEL_COMPILER) || defined(__clang__)
#        define LIKELY(x) __builtin_expect(x, 1)   // NOLINT(cppcoreguidelines-macro-usage)
#        define UNLIKELY(x) __builtin_expect(x, 0) // NOLINT(cppcoreguidelines-macro-usage)
#    else
#        define LIKELY(x) (x)   // NOLINT(cppcoreguidelines-macro-usage)
#        define UNLIKELY(x) (x) // NOLINT(cppcoreguidelines-macro-usage)
#    endif
namespace barch {
    //typedef rh_shared::shared_mutex latch_t;
    //typedef std::shared_timed_mutex latch_t;
    typedef debuggable_server_lock latch_t;
}
namespace heap {

    uint64_t random_range(uint64_t lower, uint64_t upper);

    typedef std::shared_timed_mutex shared_mutex;
    ;
    uint64_t get_physical_memory_bytes();

    double get_physical_memory_ratio();

    extern std::atomic<uint64_t> allocated;
    uint64_t peak_bytes() noexcept;
    void resize_accounting(uint64_t before, uint64_t after) noexcept;
    uint64_t cgroup_current_bytes();
    extern std::atomic<uint64_t> vmm_allocated;
    /**
     * The part of vmm_allocated that is mapped from a named file rather than from
     * anonymous memory - TODO 341. Kept beside vmm_allocated at each site that
     * moves it, so it costs an atomic read to report instead of a pass over every
     * shard. Those bytes are bounded by the device, so telling them apart from the
     * rest is the difference between memory barch has to keep and memory the kernel
     * can reclaim for it.
     */
    extern std::atomic<uint64_t> named_vmm_allocated;
    /**
     * What the Luau states hold, as the heap namespace sees it - TODO 342. It is
     * part of `allocated` rather than beside it, so `used_memory` includes the
     * scripts; this says how much of it is theirs.
     */
    extern std::atomic<uint64_t> luau_allocated;

    void *allocate(size_t size);
    /** like allocate, but the bytes are left as they are - TODO 1112 */
    void *allocate_unzeroed(size_t size);
    /**
     * For storage that outlives the request, such as the key index. maxmemory
     * governs it, so no request account is charged - TODO 1116.
     */
    void *allocate_storage(size_t size);

    template<typename T>
    T *allocate(size_t count) {
        return static_cast<T *>(allocate(count * sizeof(T)));
    }

    void free(void *ptr, size_t size);
    /**
     * `lua_Alloc` shaped allocation over allocate() and free() - TODO 342.
     *
     * Luau hands back the old size with every call, which is exactly what the
     * sized free here wants, so a state's memory can go through the same
     * allocator as everything else: counted in `allocated`, and routed to
     * ValkeyModule_Calloc rather than malloc when barch is a module.
     *
     * There is no sized reallocate in this namespace, so a grow is allocate,
     * copy, free instead of a realloc that might have extended in place. That
     * is a real cost on a script that builds a big string or table, and the
     * answer if it ever matters is to add the reallocate, not to go back to
     * malloc and be invisible again.
     *
     * Returns nullptr when nsize is 0, having freed, and nullptr on failure,
     * which is how Luau is told it is out of memory.
     */
    void *luau_reallocate(void *ptr, size_t osize, size_t nsize);

    /*
     * A new block for Luau that isn't zeroed, for a caller that writes every byte
     * before it's read - TODO 960. Counted as luau_reallocate counts, and freed by it.
     * Apart from it, so the path every other allocation takes has no branch for this.
     */
    void *luau_allocate_unzeroed(size_t size);

    /**
     * malloc for a library that frees by pointer alone - TODO 1021.
     *
     * zstd and WAMR take an allocator hook, but their free has no size. These keep
     * the size in a 16 byte header in front of the block, so a free can take back
     * what it added. The bytes go into `allocated`, so `used_memory` sees them, and
     * into `count`, so INFO can say whose they are.
     */
    void *counted_alloc(std::atomic<uint64_t>& count, size_t size);
    /** as realloc(), with `count` and `allocated` moved by the change */
    void *counted_realloc(std::atomic<uint64_t>& count, void *ptr, size_t size);
    /** frees what counted_alloc() or counted_realloc() gave */
    void counted_free(std::atomic<uint64_t>& count, void *ptr);
    /** what counted_alloc or counted_realloc was asked for; 0 for null */
    size_t counted_size(const void *ptr);

    /**
     * What a memory bound has to protect - TODO 348.
     *
     * `allocated` minus `named_vmm_allocated`: everything the process holds
     * except the pages mapped from arena files. Those are page cache and the
     * kernel reclaims them under pressure before it touches anything anonymous,
     * which is the whole reason for telling the two apart. What is left cannot
     * spill anywhere, so it is what a limit must stay above.
     *
     * It counts address space rather than resident pages, because that is what
     * `allocated` counts - an anonymous page never touched costs nothing real.
     * So this reads a little high, which is the safe direction for a bound.
     */
    uint64_t working_set_bytes();

    /**
     * Set this process's cgroup `memory.max` to the working set plus the
     * configured headroom - TODO 348.
     *
     * Does nothing unless `cgroup_memory_control` is on. Returns false and fills
     * `why` when it cannot: no cgroup v2, no writable `memory.max` (the usual
     * case - the process has to own a delegated cgroup), or a target that looks
     * too small to be safe. Rate limited internally, since it is called from
     * every key space's maintenance tick and there is one limit to write.
     */
    bool apply_cgroup_memory_max(std::string& why);

    /**
     * Put `memory.max` back to "max", but only on a limit we set ourselves -
     * TODO 349.
     *
     * Called when `cgroup_memory_control` is turned off, so that off means
     * released rather than "stopped updating a cap that is still there". The
     * condition is the whole point: a limit barch never wrote belongs to
     * whoever did write it - an operator, a container runtime, a systemd unit -
     * and clearing that would be as wrong as setting one on a cgroup we do not
     * own. So the file we wrote is remembered, and nothing else is touched.
     *
     * Does nothing, quietly, when we never set one.
     */
    void release_cgroup_memory_max();

    void free(void *ptr);

    void check_ptr(void *ptr, size_t size);

    bool valid_ptr(void *ptr, size_t size);

    template<class T>
    struct allocator : std::allocator_traits<std::allocator<T> > {
        typedef T value_type;

        allocator() noexcept = default; //default ctor not required by C++ Standard Library
        // allocator(const allocator&) noexcept = default; //default ctor not required by C++ Standard Library

        // A converting copy constructor:
        // adding explicit causes compilation to fail
        template<class U>
        allocator(const allocator<U> &) noexcept {
        }

        template<class U>
        bool operator==(const allocator<U> &) const noexcept {
            return true;
        }

        template<class U>
        bool operator!=(const allocator<U> &) const noexcept {
            return false;
        }

        T *allocate(size_t n) const;

        void deallocate(T *p, size_t) const noexcept;
    };

    template<class T>
    T *allocator<T>::allocate(const size_t n) const {
        if (n == 0) {
            return nullptr;
        }
        if (n > static_cast<size_t>(-1) / sizeof(T)) {
            throw std::bad_array_new_length();
        }
        void *const pv = heap::allocate(n * sizeof(T));
        if (!pv) { throw std::bad_alloc(); }
        return static_cast<T *>(pv);
    }

    template<class T>
    void allocator<T>::deallocate(T *const p, size_t n) const noexcept {
        heap::free(p, n * sizeof(T));
    }

    template<typename T>
    struct buffer {
        T *ptr{nullptr};
        size_t count{0};

        buffer() noexcept = default;

        buffer(buffer &&other) noexcept {
            *this = std::move(other);
        }

        explicit buffer(size_t size) : ptr(nullptr), count(size) {
            if (size) {
                ptr = (T *) allocate(byte_size());
            }
        }

        explicit buffer(const T *data, size_t size) : ptr(nullptr), count(size) {
            if (size) {
                ptr = (T *) allocate(byte_size());
                std::memcpy(ptr, data, byte_size());
            }
        }

        buffer(const buffer &other) {
            *this = other;
        };

        buffer &operator=(buffer &&other) noexcept {
            /// TODO: should we release here if things are not empty
            release();
            ptr = other.ptr;
            count = other.count;
            other.clear();
            return *this;
        }

        buffer &operator=(const buffer &other) {
            if (this == &other) return *this;
            this->release();
            if (other.empty()) {
                return *this;
            }
            ptr = (T *) allocate(other.byte_size());
            count = other.size();
            emplace(other.size(), other.data());
            return *this;
        };

        ~buffer() {
            release();
        }

        [[nodiscard]] size_t byte_size() const {
            return count * sizeof(T);
        }

        [[nodiscard]] size_t size() const {
            return count;
        }
        [[nodiscard]] size_t length() const {
            return count;
        }

        void emplace(size_t start, size_t cnt, const T *src) {
            if (!src) return;
            if (start + cnt > size()) {
                abort();
            }
            ::memcpy(ptr + start, src, cnt * sizeof(T));
        }

        void emplace(size_t cnt, const T *src) {
            return emplace(0, cnt, src);
        }

        size_t read(size_t start, const buffer &src) {
            if (src.empty()) return 0;

            return read(src.data(), start, src.size());
        }

        size_t read(const T *src, size_t start, size_t cnt) {
            if (!src) return 0;
            if (start + cnt > size()) {
                abort();
            }
            memcpy(data() + start, src, cnt);
            return cnt;
        }
        ;

        int compare(const buffer &other) const {
            return partial_compare(other.count, other);
        }

        int partial_compare(size_t part, const buffer &other) const {
            if (this == &other) return 0;
            if (ptr == nullptr && other.ptr) return -1;
            if (ptr && other.ptr == nullptr) return 1;

            int r = memcmp(ptr, other.ptr, std::min<size_t>(count * sizeof(T), part * sizeof(T)));
            if (r == 0) {
                if (count < part) return -1;
                if (count > part) return 1;
                return 0;
            }
            return r;
        }

        struct safe_iterator {
            T *ptr{nullptr};
            size_t count{0};
            size_t offset{0};

            safe_iterator() noexcept = default;

            safe_iterator(T *ptr_, size_t count, size_t offset) : ptr(ptr_), count(count), offset(offset) {
            };

            operator T *() {
                return ptr + offset;
            }

            operator const T *() const {
                return ptr + offset;
            }

            T *operator ->() {
                if (!valid()) {
                    abort();
                }
                return ptr + offset;
            }

            const T *operator ->() const {
                if (!valid()) {
                    abort();
                }
                return ptr + offset;
            }

            [[nodiscard]] bool valid() const {
                if (!ptr || (offset >= count)) {
                    return false;
                };
                return heap::valid_ptr(ptr, count);
            }

            bool operator==(const safe_iterator &other) const {
                return ptr == other.ptr && offset == other.offset && count == other.count;
            }

            bool operator!=(const safe_iterator &other) const {
                return ptr != other.ptr || offset != other.offset || count != other.count;
            }

            safe_iterator &operator++() {
                ++offset;
                return *this;
            }

            safe_iterator &operator--() {
                --offset;
                return *this;
            }

            safe_iterator operator++(int) {
                safe_iterator tmp = *this;
                ++tmp.offset;
                return tmp;
            }

            safe_iterator operator--(int) {
                safe_iterator tmp = *this;
                --tmp.offset;
                return tmp;
            }

            safe_iterator &operator+=(size_t n) {
                offset += n;
                return *this;
            }

            safe_iterator &operator-=(size_t n) {
                offset -= n;
                return *this;
            }

            safe_iterator operator+(int n) const { return safe_iterator(ptr, count, offset + n); }
            safe_iterator operator-(int n) const { return safe_iterator(ptr, count, offset - n); }
        };

        T *data() {
            return ptr;
        }

        T *begin() {
            return ptr;
        }

        const T *begin() const {
            return ptr;
        }

        T *end() {
            return ptr + size();
        }

        const T *end() const {
            return ptr + size();
        }

        [[nodiscard]] const T *cbegin() const {
            return ptr;
        }

        [[nodiscard]] const T *cend() const {
            return ptr + size();
        }

        [[nodiscard]] const T *data() const {
            return ptr;
        }

        T *move() {
            if (count && !ptr) {
                abort();
            }
            T *tmp = ptr;

            clear();
            return tmp;
        }

        const T* c_str() const {
            return ptr;
        }

        void clear() {
            if (count && !ptr) {
                abort();
            }

            ptr = nullptr;
            count = 0;
        }

        void release() {
            if (count && !ptr) {
                abort();
            }
            if (ptr)
                free(ptr, byte_size());
            clear();
        }

        [[nodiscard]] bool empty() const {
            return count == 0;
        }

        T &operator[](size_t idx) {
            if (idx >= count) {
                abort();
            }
            return ptr[idx];
        }

        const T &operator[](size_t idx) const {
            if (idx >= count) {
                abort();
            }
            return ptr[idx];
        }
    };

    /// a checked vector with automatic heap allocator
    template<typename T, int StaticSize = 8>
    struct small_vector {
    private:
        typedef std::vector<T, allocator<T> > vtype;
        typedef std::array<T, StaticSize> stype;
        stype scontent{};
        size_t ssize{0};
        vtype content{};

    public:
        typedef T value_type;
        typedef size_t size_type;
        typedef ptrdiff_t difference_type;
        typedef T *pointer;
        typedef const T *const_pointer;
        typedef T &reference;
        typedef const T &const_reference;
        typedef __gnu_cxx::__normal_iterator<pointer, small_vector> iterator;
        typedef __gnu_cxx::__normal_iterator<const_pointer, small_vector>
        const_iterator;
        typedef std::reverse_iterator<const_iterator>	const_reverse_iterator;
        typedef std::reverse_iterator<iterator>		reverse_iterator;
        small_vector() {
        };

        explicit small_vector(size_t r) {
            resize(r);
        }

        ~small_vector() {
            clear();
        }
        small_vector(const std::initializer_list<T>& data) {
            for (auto& d : data) {
                emplace_back(d);
            }
        }
        small_vector& operator=(const std::initializer_list<T>& data) {
            for (auto& d : data) {
                emplace_back(d);
            }
            return *this;
        }
        // A copy allocates, so it can throw bad_alloc. It was noexcept, and an out of
        // memory here stopped the server instead of failing the command - TODO 1117.
        small_vector(const small_vector &other) {
            *this = other;
        }

        small_vector(small_vector &&other) noexcept {
            *this = std::move(other);
        }

        small_vector &operator=(const small_vector &other) {
            content = other.content;
            ssize = other.ssize;
            scontent = other.scontent;
            return *this;
        }

        small_vector &operator=(small_vector &&other) noexcept {
            content = std::move(other.content);
            ssize = other.ssize;
            scontent = std::move(other.scontent);
            return *this;
        }

        [[nodiscard]] bool empty() const {
            return ssize == 0;
        }

        [[nodiscard]] size_t capacity() const {
            if (ssize < scontent.size())
                return scontent.size();
            return content.capacity();
        };

        [[nodiscard]] size_t size() const {
            return ssize;
        }

        void resize(size_t n) {
            if (ssize < scontent.size()) {
                if (n >= scontent.size()) {
                    content.clear();
                    content.assign(scontent.begin(), scontent.end());
                    content.resize(n);
                }
            } else {
                if (n < scontent.size()) {
                    content.resize(n);
                    std::copy(content.begin(), content.end(), scontent.begin());
                    content = vtype();
                } else {
                    content.resize(n);
                }
            }
            ssize = n;
        }

        bool operator!=(const small_vector &other) const {
            if (ssize != other.size()) return true;
            for (size_t i = 0; i < size(); ++i) {
                if ((*this)[i] != other[i]) return true;
            }
            return false;
        }

        bool operator<(const small_vector &other) const {
            size_t ms = std::min(size(), other.size());
            for (size_t i = 0; i < ms; ++i) {
                if ((*this)[i] == other[i]) continue;
                if ((*this)[i] < other[i]) return true;
                return false;
            }
            return size() < other.size();
        }

        bool starts_with(const small_vector &other) const {
            size_t ms = std::min(size(), other.size());
            for (size_t i = 0; i < ms; ++i) {
                if ((*this)[i] != other[i]) return false;
            }
            return true;
        }

        void reserve(size_t n) {
            if (n >= scontent.size())
                content.reserve(n);
        }

        void clear() {
            ssize = 0;
            if (content.capacity())
                content = vtype();
        }

        // the inline case inline, the growing case not, or the frame for it made
        // every push a full call - TODO 846. Below size() - 1: resize moves to the
        // heap at size()
        void push_back(const T &x) {
            if (ssize + 1 < scontent.size()) [[likely]] {
                scontent[ssize++] = x;
                return;
            }
            push_back_grow(x);
        }
        [[gnu::noinline]] void push_back_grow(const T &x) {
            resize(ssize + 1);
            at(ssize - 1) = x;
        }

        template<typename... Args>
        void emplace_back(Args &&... arg) {
            if (ssize + 1 < scontent.size()) {
                scontent[ssize++] = T(std::forward<Args>(arg)...);
                return;
            }
            resize(ssize + 1);
            at(ssize - 1) = T(std::forward<Args>(arg)...);
        }

        template<typename VType>
        void append(const VType &other) {
            if (other.empty()) return;
            if (ssize + other.size() > scontent.size()) {
                content.resize(ssize + other.size());
                std::copy(other.begin(), other.end(), content.begin() + ssize);
                ssize += other.size();
            } else {
                std::copy(other.begin(), other.end(), scontent.begin() + ssize);
                ssize += other.size();
            }
        }

        void append(const T* data, size_t size) {
            if (!size) return;
            if (ssize + size > scontent.size()) {
                content.resize(ssize + size);
                std::copy(data, data + size, content.begin() + ssize);
                ssize += size;
            } else {
                std::copy(data, data + size, scontent.begin() + ssize);
                ssize += size;
            }
        }

        void emplace_back() {
            emplace_back(T());
        }

        T &back() {
            return at(size() - 1);
        }

        const T &back() const {
            return at(size() - 1);
        }

        void pop_back() {
            if (!empty()) {
                resize(size() - 1);
            }
        }

        T &operator [](size_t ix) {
            return at(ix);
        }

        const T &operator [](size_t ix) const {
            return at(ix);
        }

        T &at(size_t ix) {
            if (ix >= size()) {
                throw_exception<std::out_of_range>("at()");
            }
            if (ssize < scontent.size()) {
                return scontent[ix];
            }
            return content[ix];
        }

        const T &at(size_t ix) const {
            if (ix >= size())
            {
                throw_exception<std::out_of_range> ("at()");
            }
            if (ssize < scontent.size()) {
                return scontent[ix];
            }
            return content[ix];
        }

        T *data() {
            return &at(0);
        }

        const T *data() const {
            return &at(0);
        }

        iterator raw_begin() noexcept {
            if (ssize < scontent.size()) {
                return iterator{ scontent.begin()};
            }
            return iterator{&content[0]};
        };

        const_iterator raw_begin() const noexcept {
            if (ssize < scontent.size()) {
                return const_iterator(&*scontent.cbegin());
            }
            return const_iterator(&*content.cbegin());
        };

        iterator begin() {
            if (empty()) return {};

            return raw_begin();
        };

        const_iterator begin() const {
            if (empty()) {
                throw_exception<std::out_of_range>("begin()");
            }
            return raw_begin();
        }

        const_iterator cbegin() {
            if (empty()) return {};

            return raw_begin();
        }

        reverse_iterator rbegin() {
            if (empty()) return {};

            return --end();
        }

        const_reverse_iterator rbegin() const {
            if (empty()) return {};

            return --end();
        }

        reverse_iterator rend() {
            if (empty()) return {};

            return --begin();
        }

        const_reverse_iterator rend() const {
            if (empty()) return {};
            return --begin();
        }

        iterator end() {
            if (empty()) return {};
            T* r = &at(0) + size();
            return iterator{r};
        }

        const_iterator end() const {
            if (empty()) {
                throw_exception<std::out_of_range>("end()");
            }
            return const_iterator(&at(0) + size());
        }

        const_iterator cend() const {
            if (empty()) return {};
            return &at(0) + size();
        }
    };

    // seeded, like a shard's hash set: these maps hold names clients pick - TODO 912
    struct string_hash{
        using is_avalanching = void; // for ankerl hash
        using is_transparent = void;
        size_t operator()(std::string_view sv) const {
            return barch::index_hash(sv.data(), sv.size());
        }
        size_t operator()(const std::pmr::string& sv) const {
            return barch::index_hash(sv.data(), sv.size());
        }
        size_t operator()(const std::string& k) const {
            return barch::index_hash(k.data(), k.size());
        }
    };
    typedef std::basic_string<char, std::char_traits<char>, allocator<char>> string;
    template<typename K, typename V >
    using map = ankerl::unordered_dense::map
    <     K
        , V
        , std::hash<K>
        , std::equal_to<K>
        , allocator<std::pair<K, V> >
    >;
    template<typename V >
    using string_map = ankerl::unordered_dense::map
    <     std::string
        , V
        , string_hash
        , std::equal_to<std::string>
        , allocator<std::pair<std::string, V> >
    >;

    template<typename K, typename H = std::hash<K>, typename E = std::equal_to<K>>
    using unordered_set = ankerl::unordered_dense::set
    <       K
        ,   H
        ,   E
        ,   allocator<K>
    >;
    template<typename K, typename V, typename H = std::hash<K>>
    using jmap = jg::dense_hash_map
    <K
    , V
    , H
    , std::equal_to<K>
    , allocator<K>
    >;

    using string_set = ankerl::unordered_dense::set
    <   std::string
        , string_hash
        , std::equal_to<std::string>
        , allocator<std::string>
    >;
    template<typename K>
    using std_vector = std::vector
    <K
        , allocator<K>
    >;
    template<typename K>
    using vector = std::vector
    <K
        ,   allocator<K>
    >;

    /**
     * For a buffer whose writers fill every byte they claim. The block is not
     * zeroed when it is allocated, and resize() does not zero the new bytes.
     * A large reply buffer was zeroed twice before it was written - TODO 1112.
     */
    template<class T>
    struct unzeroed_allocator : allocator<T> {
        typedef T value_type;
        template<class U> struct rebind { typedef unzeroed_allocator<U> other; };
        unzeroed_allocator() noexcept = default;
        template<class U>
        unzeroed_allocator(const unzeroed_allocator<U> &) noexcept {}
        template<class U>
        bool operator==(const unzeroed_allocator<U> &) const noexcept { return true; }
        template<class U>
        bool operator!=(const unzeroed_allocator<U> &) const noexcept { return false; }
        T *allocate(size_t n) const {
            if (n == 0) return nullptr;
            if (n > static_cast<size_t>(-1) / sizeof(T)) throw std::bad_array_new_length();
            void *const pv = heap::allocate_unzeroed(n * sizeof(T));
            if (!pv) throw std::bad_alloc();
            return static_cast<T *>(pv);
        }
        // default-initialise: a resize() leaves trivial types as they are
        template<class U>
        void construct(U *p) noexcept(std::is_nothrow_default_constructible_v<U>) {
            ::new(static_cast<void *>(p)) U;
        }
        template<class U, class... A>
        void construct(U *p, A &&... a) {
            ::new(static_cast<void *>(p)) U(std::forward<A>(a)...);
        }
    };
    template<typename K>
    using unzeroed_vector = std::vector<K, unzeroed_allocator<K> >;

    /**
     * For containers that hold stored data. Their growth is storage, so it is
     * not charged to the request that caused it - TODO 1116.
     */
    template<class T>
    struct storage_allocator : allocator<T> {
        typedef T value_type;
        template<class U> struct rebind { typedef storage_allocator<U> other; };
        storage_allocator() noexcept = default;
        template<class U>
        storage_allocator(const storage_allocator<U> &) noexcept {}
        template<class U>
        bool operator==(const storage_allocator<U> &) const noexcept { return true; }
        template<class U>
        bool operator!=(const storage_allocator<U> &) const noexcept { return false; }
        T *allocate(size_t n) const {
            if (n == 0) return nullptr;
            if (n > static_cast<size_t>(-1) / sizeof(T)) throw std::bad_array_new_length();
            void *const pv = heap::allocate_storage(n * sizeof(T));
            if (!pv) throw std::bad_alloc();
            return static_cast<T *>(pv);
        }
    };
    template<typename K>
    using storage_vector = std::vector<K, storage_allocator<K> >;
    template<typename K, typename H = std::hash<K>, typename E = std::equal_to<K>>
    using storage_unordered_set = ankerl::unordered_dense::set<K, H, E, storage_allocator<K> >;

}

extern void abort_with(const char *message) __THROW __attribute__ ((__noreturn__));
#endif //SASTAM_H
