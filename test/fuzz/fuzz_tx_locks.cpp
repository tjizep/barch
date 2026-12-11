// Stateful differential fuzzer for pessimistic transaction locks
// (src/tx_locks.cpp). Drives interleaved point locks, upgrades, span locks,
// deadlock checks, stop_waiting, held_by_other, wait_free, and release against
// a reference lock-state oracle.
// TODO 1076.
#include "tx_locks.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace {
using clock_type = std::chrono::steady_clock;

clock_type::time_point past() {
    return clock_type::now() - std::chrono::seconds(1);
}

struct oracle_state {
    // key -> exclusive owner (empty if none)
    std::map<std::string, std::string> excl;
    // key -> shared owners
    std::map<std::string, std::set<std::string>> shared;
    // owner -> held point keys
    std::map<std::string, std::set<std::string>> owned_keys;
    // owner -> held spans
    std::map<std::string, std::vector<barch::tx_locks::span>> spans;

    bool holds_excl(const std::string& owner, const std::string& key) const {
        auto it = excl.find(key);
        return it != excl.end() && it->second == owner;
    }

    bool holds_shared_point(const std::string& owner, const std::string& key) const {
        auto it = shared.find(key);
        return it != shared.end() && it->second.count(owner) > 0;
    }

    bool holds_span_covering(const std::string& owner, const std::string& key) const {
        auto it = spans.find(owner);
        if (it == spans.end()) return false;
        for (const auto& s : it->second) {
            if (s.covers(key)) return true;
        }
        return false;
    }

    bool other_holds_key(const std::string& owner, const std::string& key) const {
        auto eit = excl.find(key);
        if (eit != excl.end() && !eit->second.empty() && eit->second != owner) return true;
        auto sit = shared.find(key);
        if (sit != shared.end()) {
            for (const auto& o : sit->second) {
                if (o != owner) return true;
            }
        }
        for (const auto& [o, spv] : spans) {
            if (o == owner) continue;
            for (const auto& s : spv) {
                if (s.covers(key)) return true;
            }
        }
        return false;
    }

    void check_invariants() const {
        for (const auto& [k, eo] : excl) {
            if (eo.empty()) continue;
            auto sit = shared.find(k);
            if (sit != shared.end()) {
                for (const auto& so : sit->second) {
                    if (so != eo) std::abort();
                }
            }
            for (const auto& [so, spv] : spans) {
                if (so == eo) continue;
                for (const auto& s : spv) {
                    if (s.covers(k)) std::abort();
                }
            }
        }
    }
};

std::string tx_name(uint8_t b) {
    return "t" + std::to_string(b % 6);
}

std::string key_name(uint8_t b) {
    static const char* const keys[8] = {"k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"};
    return keys[b & 7u];
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 3) return 0;

    barch::tx_locks locks;
    oracle_state oracle;

    size_t pos = 0;
    const size_t max_steps = 128;
    for (size_t step = 0; step < max_steps && pos + 2 < size; ++step) {
        const uint8_t op = data[pos++] % 7;
        const std::string owner = tx_name(data[pos++]);
        const uint8_t arg = data[pos++];

        if (op == 0 || op == 1) {
            // take shared (0) or exclusive (1)
            const bool want_excl = (op == 1);
            const std::string key = key_name(arg);
            const bool already_excl = oracle.holds_excl(owner, key);
            const bool already_shared = oracle.holds_shared_point(owner, key);

            auto r = locks.take(owner, key, want_excl, past());
            if (already_excl) {
                // Holding exclusive already must always succeed for shared or exclusive.
                if (!r.ok) std::abort();
            } else if (!want_excl && already_shared) {
                // Holding shared already must always succeed for shared.
                if (!r.ok) std::abort();
            }

            if (r.ok) {
                if (locks.waiting(owner)) std::abort();
                oracle.owned_keys[owner].insert(key);
                if (want_excl) {
                    oracle.excl[key] = owner;
                    oracle.shared[key].erase(owner);
                } else if (!already_excl) {
                    oracle.shared[key].insert(owner);
                }
                oracle.check_invariants();
            } else {
                if (r.holder.empty()) std::abort();
                if (r.deadlock) {
                    if (r.ring.empty()) std::abort();
                    if (locks.waiting(owner)) std::abort();
                } else {
                    if (!locks.waiting(owner)) std::abort();
                }
            }
        } else if (op == 2) {
            // take_span
            uint8_t lo_i = arg & 7u;
            uint8_t hi_i = (arg >> 3) & 7u;
            if (lo_i > hi_i) std::swap(lo_i, hi_i);
            barch::tx_locks::span sp;
            sp.lo = key_name(lo_i);
            sp.hi = key_name(hi_i);
            sp.to_end = ((arg >> 6) & 1u) != 0;

            auto r = locks.take_span(owner, sp, past());
            if (r.ok) {
                if (locks.waiting(owner)) std::abort();
                oracle.spans[owner].push_back(sp);
                oracle.check_invariants();
            } else {
                if (r.holder.empty()) std::abort();
                if (r.deadlock) {
                    if (r.ring.empty()) std::abort();
                    if (locks.waiting(owner)) std::abort();
                } else {
                    if (!locks.waiting(owner)) std::abort();
                }
            }
        } else if (op == 3) {
            // release
            auto keys = oracle.owned_keys[owner];
            (void)locks.release(owner, keys);
            if (locks.waiting(owner)) std::abort();
            for (const auto& k : keys) {
                if (oracle.holds_excl(owner, k)) oracle.excl.erase(k);
                oracle.shared[k].erase(owner);
            }
            oracle.owned_keys.erase(owner);
            oracle.spans.erase(owner);
            oracle.check_invariants();
        } else if (op == 4) {
            // stop_waiting
            (void)locks.stop_waiting(owner);
            if (locks.waiting(owner)) std::abort();
        } else if (op == 5) {
            // held_by_other consistency
            const std::string key = key_name(arg);
            std::string other = locks.held_by_other(owner, key);
            bool expected = oracle.other_holds_key(owner, key);
            if (expected != !other.empty()) std::abort();
            if (!other.empty() && other == owner) std::abort();
        } else {
            // wait_free on 1-2 keys
            std::set<std::string> subset;
            subset.insert(key_name(arg));
            subset.insert(key_name(arg >> 3));
            std::string blocker = locks.wait_free(owner, subset, past());
            bool any_other = false;
            for (const auto& k : subset) {
                if (oracle.other_holds_key(owner, k)) any_other = true;
            }
            if (any_other != !blocker.empty()) std::abort();
        }
    }

    // Release every owner and verify all keys are free for exclusive acquisition.
    for (uint8_t i = 0; i < 6; ++i) {
        std::string owner = tx_name(i);
        (void)locks.release(owner, oracle.owned_keys[owner]);
    }
    for (uint8_t k = 0; k < 8; ++k) {
        auto r = locks.take("cleanup", key_name(k), true, past());
        if (!r.ok) std::abort();
    }
    return 0;
}
