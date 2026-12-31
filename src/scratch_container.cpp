#include "scratch_container.h"
#include "memory_measurement.h"

#include "art/art.h"
#include "art/iterator.h"
#include "keys.h"
#include "shard.h"
#include "statistics.h"

#include <cstring>

namespace barch::scratch {

namespace {

/*
 * Direct ART key encoding for arbitrary byte strings - TODO 1277.
 *
 * ART keys must be prefix-free, NUL-terminated, at least 2 bytes long (for
 * s_filter_key), and contain no interior NUL.
 * - Lead byte 'k' (0x6b, above tlast_valid) keeps even an empty key 2 bytes
 *   long ({'k', 0x00}) and never collides with typed key tags (tinteger/tdouble).
 * - 0x00 encodes as {0x01, 0x01}; 0x01 encodes as {0x01, 0x02}; bytes >= 0x02
 *   pass through unchanged.
 * - Trailing 0x00 terminates every key.
 *
 * Order is exact: 0x00 (end of prefix) < 0x01 0x01 (0x00) < 0x01 0x02 (0x01)
 * < 0x02..0xff. Keys up to 127 bytes (or 254 bytes without 0x00/0x01) encode
 * on the stack with zero heap allocations.
 */
constexpr unsigned char lead = 'k';
constexpr unsigned char esc = 0x01;

struct encoded_key {
    char stack[256];
    std::string heap_buf;
    const char* ptr{stack};
    size_t len{0};

    explicit encoded_key(std::string_view raw) {
        const size_t n = raw.size();
        // Fast check: scan for any byte <= 0x01 so plain ASCII keys copy in one memcpy.
        size_t extra = 0;
        const auto* src = reinterpret_cast<const unsigned char*>(raw.data());
        for (size_t i = 0; i < n; ++i) {
            if (src[i] <= esc)
                ++extra;
        }
        const size_t total = n + extra + 2; // lead + body + NUL
        char* dst = stack;
        if (total > sizeof(stack)) {
            heap_buf.resize(total);
            dst = heap_buf.data();
        }
        ptr = dst;
        len = total;
        dst[0] = (char) lead;
        if (extra == 0) {
            if (n > 0)
                std::memcpy(dst + 1, raw.data(), n);
            dst[1 + n] = '\0';
        } else {
            size_t out = 1;
            for (size_t i = 0; i < n; ++i) {
                const unsigned char b = src[i];
                if (b <= esc) {
                    dst[out++] = (char) esc;
                    dst[out++] = (char) (b + 1);
                } else {
                    dst[out++] = (char) b;
                }
            }
            dst[out] = '\0';
        }
    }

    art::value_type view() const noexcept {
        return art::value_type{ptr, len};
    }
};

std::string unescaped(art::value_type key) {
    if (key.size <= 2)
        return {};
    const char* body = key.chars() + 1;
    const size_t body_len = key.size - 2; // drop lead byte and trailing NUL
    if (!std::memchr(body, esc, body_len))
        return std::string(body, body_len);
    std::string out;
    out.reserve(body_len);
    for (size_t i = 0; i < body_len; ++i) {
        if ((unsigned char) body[i] == esc && i + 1 < body_len)
            out.push_back((char) ((unsigned char) body[++i] - 1));
        else
            out.push_back(body[i]);
    }
    return out;
}

} // namespace

/*
 * No space until the first write - TODO 777. A transaction makes three of these and a
 * one SET transaction writes at most one, and taking a space from the pool and giving
 * it back was about 15% of what such a transaction cost.
 */
store::store() = default;

store::store(store&& o) noexcept
    : space(std::move(o.space)),
      sh(std::exchange(o.sh, nullptr)),
      count(std::exchange(o.count, 0)) {}

store& store::operator=(store&& o) noexcept {
    if (this != &o) {
        reset();
        space = std::move(o.space);
        sh = std::exchange(o.sh, nullptr);
        count = std::exchange(o.count, 0);
    }
    return *this;
}

store::~store() {
    sh = nullptr;
    key_space::give_back(std::move(space));
}

void store::reset() {
    // the old space goes back for reuse, or with its last pointer - TODO 711
    sh = nullptr;
    key_space::give_back(std::move(space));
    count = 0;
}

void store::take() {
    if (sh)
        return;
    space = key_space::make_scratch();
    ++statistics::scratch_spaces_taken;
    sh = static_cast<barch::shard*>(space->get(size_t{0}).get());
}

bool store::put(std::string_view key, std::string_view value) {
    return write(key, value, true);
}

bool store::add(std::string_view key, std::string_view value) {
    return write(key, value, false);
}

bool store::write(std::string_view key, std::string_view value, bool replace) {
    take();
    const encoded_key ek(key);
    const art::value_type k = ek.view();
    const art::value_type v{value.empty() ? "" : value.data(), value.size()};
    if (!fits_in_leaf(k.size, v.size))
        throw std::runtime_error(std::string("scratch container: ") + too_large_message());
    const uint64_t before = sh->size.load(std::memory_order_relaxed);
    art::key_options opts;
    art::insert(sh, opts, k, v, replace, [](const art::node_ptr&) {});
    const bool added = sh->size.load(std::memory_order_relaxed) > before;
    if (auto* m = measurement::scope::current; m && (added || replace))
        m->scratch_written += uint64_t(k.size) + v.size;
    if (added)
        ++count;
    return added;
}

bool store::get(std::string_view key, std::string& value) const {
    if (!sh || count == 0)
        return false;
    const encoded_key ek(key);
    const art::node_ptr n = art::search(sh, ek.view());
    if (n.null())
        return false;
    const art::value_type rv = n.const_leaf()->raw_value();
    value.assign(rv.chars(), rv.size);
    return true;
}

bool store::has(std::string_view key) const {
    if (!sh || count == 0)
        return false;
    const encoded_key ek(key);
    return !art::search(sh, ek.view()).null();
}

bool store::drop(std::string_view key) {
    if (!sh || count == 0)
        return false;
    const encoded_key ek(key);
    const uint64_t before = sh->size.load(std::memory_order_relaxed);
    art::erase(sh, ek.view());
    if (sh->size.load(std::memory_order_relaxed) < before) {
        --count;
        return true;
    }
    return false;
}

void store::page(std::string_view from, bool inclusive, size_t want,
                 heap::vector<std::string>& out) const {
    out.clear();
    if (!sh || count == 0 || want == 0)
        return;
    const auto sp = space->get(size_t{0});
    if (inclusive && from.empty()) {
        art::raw_iterator it(sp);
        while (out.size() < want && it.ok()) {
            out.push_back(unescaped(it.l()->get_key()));
            it.next();
        }
        return;
    }
    const encoded_key ek(from);
    const art::value_type start = ek.view();
    art::raw_iterator it(sp, start);
    if (!inclusive && it.ok() && it.key() == start)
        it.next();
    while (out.size() < want && it.ok()) {
        out.push_back(unescaped(it.l()->get_key()));
        it.next();
    }
}

void store::page_pairs(std::string_view from, bool inclusive, size_t want,
                       heap::vector<std::pair<std::string, std::string>>& out) const {
    out.clear();
    if (!sh || count == 0 || want == 0)
        return;
    const auto sp = space->get(size_t{0});
    auto collect = [&](art::raw_iterator& it) {
        while (out.size() < want && it.ok()) {
            const art::leaf* lf = it.l();
            const art::value_type rv = lf->raw_value();
            out.emplace_back(unescaped(lf->get_key()), std::string(rv.chars(), rv.size));
            it.next();
        }
    };
    if (inclusive && from.empty()) {
        art::raw_iterator it(sp);
        collect(it);
        return;
    }
    const encoded_key ek(from);
    const art::value_type start = ek.view();
    art::raw_iterator it(sp, start);
    if (!inclusive && it.ok() && it.key() == start)
        it.next();
    collect(it);
}

}
