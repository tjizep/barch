#include "thread_safety.h"
#include "ids.h"

#include <algorithm>
#include "meta_keys.h"

#include "function_api.h"
#include "lzr_log.h"
#include "uuid_text.h"

#include <chrono>
#include <mutex>
#include <random>

namespace {

/** what one sequence has left in hand */
struct block {
    uint64_t next{0};
    uint64_t end{0};
    /** how much to take next time; doubles so an import pays a handful of writes */
    uint64_t step{64};
};

constexpr uint64_t max_step = 4096;

barch::mutex ids_mu;   // named for the unity build: function_sync.cpp has a `mu` - TODO 610
heap::string_map<block> blocks BARCH_GUARDED_BY(ids_mu);

std::string cache_key(const std::string& space, const std::string& name) {
    // a real NUL, not "\x00" in a literal, which appends nothing at all
    std::string tag = space;
    tag.push_back('\0');
    tag += name;
    return tag;
}

/** the key the counter itself lives under */
std::string counter_key(const std::string& name) {
    return "ids:" + name;
}

}

namespace barch {

bool reserve_ids(const key_space_ptr& space, const std::string& name,
                 uint64_t count, uint64_t& first, std::string& err, const char* floor, bool cached) {
    first = 0;
    if (count == 0) {
        err = "a reservation of no ids";
        return false;
    }
    if (!space) {
        err = "no key space";
        return false;
    }
    barch::lock_guard g(ids_mu);
    block uncached;
    auto& have = cached ? blocks[cache_key(space->get_canonical_name(), name)] : uncached;
    if (!cached)
        uncached.step = count;
    if (have.end - have.next >= count) {
        first = have.next;
        have.next += count;
        return true;
    }

    /*
     * Whatever is left in the old block is abandoned rather than kept beside the new
     * one. Keeping both would make an id block a list, for the sake of at most
     * step-1 numbers out of 2^64.
     */
    uint64_t take = count > have.step ? count : have.step;
    auto acc = barch::functions::store_for_owner(space);
    if (!acc.get || !acc.set) {
        err = "this key space cannot be written";
        return false;
    }
    /*
     * The counter is a meta key - TODO 527 - so no client can DEL or SET it and
     * eviction leaves it alone (TODO 528). A plain `ids:<name>` can still be there:
     * from a store written before, or brought in by IMPORT, which is how EXPORT
     * carries the counter. The larger of the two is where the sequence is.
     */
    auto key = counter_key(name);
    const auto counter_of = [&](const std::string& k, bool& plain_there) {
        uint64_t past = 0;
        std::string raw;
        if (barch::meta::get(space, k, raw))
            past = strtoull(raw.c_str(), nullptr, 10);
        raw.clear();
        plain_there = acc.get(k, raw) == foreign::store_access::read_state::present;
        if (plain_there)
            past = std::max<uint64_t>(past, strtoull(raw.c_str(), nullptr, 10));
        return past;
    };
    bool plain = false, floor_plain = false;
    uint64_t at = counter_of(key, plain);
    if (at == 0)
        at = 1;                           // none, or unreadable: starts at 1 rather than
                                          // handing out 0, which means "none"
    if (floor) {
        // the other sequence's counter is past everything it ever handed out, so
        // starting here can't land on one of its ids
        const uint64_t past = counter_of(counter_key(floor), floor_plain);
        if (past > at)
            at = past;
    }

    // the counter moves past the whole block before a single id leaves this
    // function: that is what makes an abandoned block a gap rather than a repeat
    std::string e;
    if (!barch::meta::set(space, key, std::to_string(at + take), e)) {
        err = e.empty() ? "could not write " + key : e;
        return false;
    }
    // then the plain one goes. A crash in between leaves both, and the larger wins
    if (plain && acc.remove)
        acc.remove(key);

    have.next = at + count;
    have.end = at + take;
    have.step = have.step < max_step ? have.step * 2 : max_step;
    first = at;
    return true;
}

void forget_sequences(const std::string& space_name) {
    barch::lock_guard g(ids_mu);
    std::string prefix = space_name;
    prefix.push_back('\0');
    for (auto it = blocks.begin(); it != blocks.end();) {
        if (it->first.compare(0, prefix.size(), prefix) == 0)
            it = blocks.erase(it);
        else
            ++it;
    }
}

void forget_all_sequences() {
    barch::lock_guard g(ids_mu);
    blocks.clear();
}

/*
 * The random part, 12 bits beside the version and 62 beside the variant, read as one
 * 74 bit number: a new ms draws it fresh, and the same ms (or an earlier one, after the
 * clock steps back) adds a random step of 1 to 2^32 to the last one, carrying into the
 * ms if it fills up. That's RFC 9562's "monotonic random", section 6.2 method 2.
 */
namespace {
barch::mutex uuid_mu;
uuid_sequence uuid_last BARCH_GUARDED_BY(uuid_mu);

void advance_uuid_sequence(uuid_sequence& last, uint64_t ms, uint64_t r1, uint64_t r2) {
    constexpr uint64_t ms_mask = (1ull << 48) - 1;
    constexpr uint64_t b_mask = (1ull << 62) - 1;
    ms &= ms_mask;
    uint64_t a, b;
    if (ms > last.ms) {
        a = r1 >> 52;
        b = r2 & b_mask;
    } else {
        ms = last.ms;
        a = last.a;
        b = last.b + 1 + (r1 >> 32);
        if (b > b_mask) {
            b &= b_mask;
            if (++a > 0xfff) {
                a = 0;
                ms = (ms + 1) & ms_mask;
            }
        }
    }
    last.ms = ms;
    last.a = a;
    last.b = b;
}
}

void next_uuid_bytes(uuid_sequence& last, uint64_t ms, uint64_t r1, uint64_t r2, uint8_t out[16]) {
    advance_uuid_sequence(last, ms, r1, r2);
    uuid_bytes(out, last.ms, last.a, last.b);
}

std::string next_uuid(uuid_sequence& last, uint64_t ms, uint64_t r1, uint64_t r2) {
    advance_uuid_sequence(last, ms, r1, r2);
    char buf[36];
    uuid_text(buf, last.ms, last.a, last.b);
    return {buf, 36};
}

void ordered_uuid_bytes(uint8_t out[16]) {
    // seeded once per thread, like tx_id - a random_device per call opens /dev/urandom
    thread_local std::mt19937_64 random{[] {
        std::random_device rd;
        return ((uint64_t) rd() << 32) ^ rd();
    }()};
    const auto ms = (uint64_t) std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    const uint64_t r1 = random(), r2 = random();
    barch::lock_guard g(uuid_mu);
    next_uuid_bytes(uuid_last, ms, r1, r2, out);
}

std::string ordered_uuid() {
    uint8_t raw[16];
    ordered_uuid_bytes(raw);
    char buf[36];
    uuid_format(buf, raw);
    return {buf, 36};
}

}
