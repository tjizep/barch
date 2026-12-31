#pragma once
//
// Sets and maps kept in a scratch space rather than on the heap - TODO 597.
//
// key_space::make_scratch() is a private one-shard space: not named, not saved,
// not replicated, its files gone when it is. What goes in it lives in the arenas
// the server manages rather than in malloc'd nodes, so a temporary that turns out
// large - every node a walk has seen, every version a collector has to weigh - is
// held the way the server's own data is, and a process running under a tight
// cgroup is less likely to be killed for it.
//
// Entries live in arena leaves, so lookups return values, `*it` is a value, and
// changing an entry uses `set` or `update` rather than assignment through a
// reference.
//
//     barch::scratch::set<uint64_t> seen;
//     if (seen.insert(id)) ...
//     barch::scratch::map<std::string, int64_t> counts;
//     counts.update("x", 0, [](int64_t& n) { ++n; });
//     for (auto [k, v] : counts) ...
//
// Keys and values are uint64_t, int64_t or std::string. Iteration is in key order:
// unsigned for uint64_t, signed for int64_t, bytewise for strings. Integers are
// stored as eight big-endian bytes (an int64_t with its sign bit flipped), so the
// store's own byte order is the numeric one; strings are stored as they are, any
// bytes at all. See test/scratchcontainertest.cpp for what was checked.
//
// Not safe to change from two threads at once, the same as the std containers, and
// an iterator taken before a change may or may not see it.
//
#include "key_space.h"

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace barch { class shard; }

namespace barch::scratch {

/** stack-allocated 8-byte key/value encoding for integer types */
struct bytes8 {
    char data[8];
    constexpr operator std::string_view() const noexcept { return {data, 8}; }
};

/** how a K or a V is written into the store and read back */
template<typename T> struct codec;

template<> struct codec<uint64_t> {
    static bytes8 encode(uint64_t v) noexcept {
        bytes8 out{};
        for (int i = 7; i >= 0; --i) {
            out.data[(size_t) i] = (char) (v & 0xff);
            v >>= 8;
        }
        return out;
    }
    static uint64_t decode(std::string_view s) noexcept {
        uint64_t v = 0;
        for (size_t i = 0; i < 8 && i < s.size(); ++i)
            v = (v << 8) | (uint8_t) s[i];
        return v;
    }
};

template<> struct codec<int64_t> {
    // the sign bit flipped, so a negative number sorts before a positive one
    static bytes8 encode(int64_t v) noexcept {
        return codec<uint64_t>::encode((uint64_t) v ^ (1ull << 63));
    }
    static int64_t decode(std::string_view s) noexcept {
        return (int64_t) (codec<uint64_t>::decode(s) ^ (1ull << 63));
    }
};

template<> struct codec<std::string> {
    static std::string_view encode(const std::string& v) noexcept { return v; }
    static std::string decode(std::string_view s) { return std::string(s); }
    static std::string decode(std::string&& s) noexcept { return std::move(s); }
};

template<typename T>
constexpr bool supported = std::is_same_v<T, uint64_t> || std::is_same_v<T, int64_t> ||
                           std::is_same_v<T, std::string>;

/**
 * Private one-shard ART store for scratch containers. Takes a pooled scratch
 * space on the first write and talks directly to its shard's ART tree without
 * building store_access closures or taking shard latches - TODO 777, 1277.
 */
class store {
public:
    store();
    store(const store&) = delete;
    store& operator=(const store&) = delete;
    store(store&& o) noexcept;
    store& operator=(store&& o) noexcept;
    ~store();

    /** true when the key was not there before. Throws when the store refuses */
    bool put(std::string_view key, std::string_view value);
    /** put, but a key that's there keeps its value. True when it was added */
    bool add(std::string_view key, std::string_view value);
    bool get(std::string_view key, std::string& value) const;
    bool has(std::string_view key) const;
    /** true when the key was there */
    bool drop(std::string_view key);
    size_t size() const { return count; }
    /** empty again: the space goes back to the pool, and the next write takes one */
    void reset();
    /**
     * up to `want` keys in order: from `from` itself when `inclusive`, otherwise
     * after it. Empty means the end.
     */
    void page(std::string_view from, bool inclusive, size_t want,
              heap::vector<std::string>& out) const;
    /** same as page, returning (key, value) pairs in one tree walk */
    void page_pairs(std::string_view from, bool inclusive, size_t want,
                    heap::vector<std::pair<std::string, std::string>>& out) const;

private:
    bool write(std::string_view key, std::string_view value, bool replace);
    /** the space, taken at the first write - TODO 777 */
    void take();

    key_space_ptr space{};
    barch::shard* sh{nullptr};
    size_t count{0};
};

namespace detail {
    inline void fetch_page(const store& st, std::string_view from, bool inclusive, size_t want,
                           heap::vector<std::string>& out) {
        st.page(from, inclusive, want, out);
    }
    inline void fetch_page(const store& st, std::string_view from, bool inclusive, size_t want,
                           heap::vector<std::pair<std::string, std::string>>& out) {
        st.page_pairs(from, inclusive, want, out);
    }
    inline const std::string& entry_key(const std::string& k) noexcept { return k; }
    inline const std::string& entry_key(const std::pair<std::string, std::string>& kv) noexcept {
        return kv.first;
    }
    inline std::string take_entry_key(std::string& k) noexcept { return std::move(k); }
    inline std::string take_entry_key(std::pair<std::string, std::string>& kv) noexcept {
        return std::move(kv.first);
    }
} // namespace detail

/** what an iterator walks with: entries a page at a time, decoded on the way out */
template<typename Out, typename Entry, typename Make>
class iterator {
public:
    using iterator_category = std::input_iterator_tag;
    using value_type = Out;
    using difference_type = std::ptrdiff_t;
    using pointer = void;
    using reference = Out;

    iterator() = default;
    iterator(const store* s, std::string_view from, bool inclusive, Make make)
        : st(s), make(std::move(make)) {
        fill(from, inclusive);
    }
    /** by value: there is nothing in memory to refer to */
    Out operator*() const { return make(entries[at]); }
    iterator& operator++() {
        if (++at >= entries.size()) {
            std::string last = detail::take_entry_key(entries.back());
            fill(last, false);
        }
        return *this;
    }
    void operator++(int) { ++*this; }
    bool operator==(const iterator& o) const {
        if (!st || !o.st)
            return st == o.st;
        return st == o.st && detail::entry_key(entries[at]) == detail::entry_key(o.entries[o.at]);
    }
    bool operator!=(const iterator& o) const { return !(*this == o); }

private:
    static constexpr size_t page_size = 256;
    void fill(std::string_view from, bool inclusive) {
        entries.clear();
        at = 0;
        detail::fetch_page(*st, from, inclusive, page_size, entries);
        if (entries.empty())
            st = nullptr;               // the end
    }
    const store* st{nullptr};
    Make make{};
    heap::vector<Entry> entries{};
    size_t at{0};
};

/** an ordered set of K, kept in a scratch space */
template<typename K>
class set {
    static_assert(supported<K>, "scratch::set keys are uint64_t, int64_t or std::string");
    struct make_key {
        K operator()(const std::string& raw) const {
            return K(codec<K>::decode(raw));
        }
    };

public:
    using key_type = K;
    using value_type = K;
    using const_iterator = scratch::iterator<K, std::string, make_key>;
    using iterator = const_iterator;

    set() = default;

    /** true when it was not there before */
    bool insert(const K& k) { return st.put(codec<K>::encode(k), std::string_view{}); }
    bool contains(const K& k) const { return st.has(codec<K>::encode(k)); }
    size_t count(const K& k) const { return contains(k) ? 1 : 0; }
    /** true when it was there */
    bool erase(const K& k) { return st.drop(codec<K>::encode(k)); }
    size_t size() const { return st.size(); }
    bool empty() const { return st.size() == 0; }
    void clear() { st.reset(); }

    iterator begin() const { return iterator(&st, std::string_view{}, true, make_key{}); }
    iterator end() const { return iterator(); }
    /** the first key not less than `k` */
    iterator lower_bound(const K& k) const {
        return iterator(&st, codec<K>::encode(k), true, make_key{});
    }

private:
    store st;
};

/** an ordered map from K to V, kept in a scratch space */
template<typename K, typename V>
class map {
    static_assert(supported<K>, "scratch::map keys are uint64_t, int64_t or std::string");
    static_assert(supported<V>, "scratch::map values are uint64_t, int64_t or std::string");
    struct make_pair {
        std::pair<K, V> operator()(const std::pair<std::string, std::string>& kv) const {
            return {K(codec<K>::decode(kv.first)), V(codec<V>::decode(kv.second))};
        }
    };

public:
    using key_type = K;
    using mapped_type = V;
    using value_type = std::pair<K, V>;
    using const_iterator = scratch::iterator<value_type, std::pair<std::string, std::string>, make_pair>;
    using iterator = const_iterator;

    map() = default;

    /** add k -> v unless k is there already, like std::map::insert. True when added */
    bool insert(const K& k, const V& v) {
        return st.add(codec<K>::encode(k), codec<V>::encode(v));
    }
    /** k -> v whether or not k was there. True when it wasn't */
    bool set(const K& k, const V& v) {
        return st.put(codec<K>::encode(k), codec<V>::encode(v));
    }
    bool insert_or_assign(const K& k, const V& v) { return set(k, v); }
    std::optional<V> get(const K& k) const {
        std::string raw;
        if (!st.get(codec<K>::encode(k), raw))
            return std::nullopt;
        return V(codec<V>::decode(std::move(raw)));
    }
    V value_or(const K& k, const V& otherwise) const {
        auto v = get(k);
        return v ? *v : otherwise;
    }
    /**
     * Change the value in place, as far as that goes here: read it (`initial` when
     * k is not there), let `f` change the copy, write it back. What `m[k] += 1`
     * would be on a std::map.
     */
    template<typename F>
    V update(const K& k, const V& initial, F&& f) {
        V v = value_or(k, initial);
        f(v);
        set(k, v);
        return v;
    }
    bool contains(const K& k) const { return st.has(codec<K>::encode(k)); }
    size_t count(const K& k) const { return contains(k) ? 1 : 0; }
    bool erase(const K& k) { return st.drop(codec<K>::encode(k)); }
    size_t size() const { return st.size(); }
    bool empty() const { return st.size() == 0; }
    void clear() { st.reset(); }

    iterator begin() const { return iterator(&st, std::string_view{}, true, make_pair{}); }
    iterator end() const { return iterator(); }
    iterator lower_bound(const K& k) const {
        return iterator(&st, codec<K>::encode(k), true, make_pair{});
    }

private:
    store st;
};

}
