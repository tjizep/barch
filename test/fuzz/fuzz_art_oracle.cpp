// Stateful differential fuzzer for the ART index (src/art/art.cpp).
// Decodes fuzz bytes into sequences of insert, insert_no_replace, update,
// erase, search, lower_bound, minimum, maximum, and range operations, and
// asserts exact equivalence with std::map<std::string, std::string>.
// TODO 1076.
#include "art/art.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <vector>

namespace barch {
bool get_cgroup_memory_control() { return false; }
uint64_t get_cgroup_memory_headroom() { return 0; }
std::string get_cgroup_memory_path() { return {}; }
bool get_log_page_access_trace() { return false; }
bool get_use_after_free_check() { return true; }
unsigned get_iteration_worker_count() { return 1; }
std::string get_arena_dir(const std::string&) { return {}; }
std::string get_arena_map(const std::string&) { return "off"; }
} // namespace barch

namespace dictionary {
art::value_type decompress(const std::string&, const art::value_type& data) { return data; }
} // namespace dictionary

std::string encoded_container_name(art::value_type) { return {}; }
std::string encoded_key_as_string(art::value_type, char) { return {}; }
void log_encoded_key(art::value_type, bool) {}

namespace {
// ART keys cannot contain embedded NUL bytes (art.h). Build keys that exercise
// single-byte keys, shared prefixes, long prefixes (>10 bytes), and wide fanout
// (node4 -> node16 -> node48 -> node256).
std::string make_key(const uint8_t* data, size_t size, size_t& pos) {
    std::string k;
    k.push_back(static_cast<char>(art::tstring));
    if (pos >= size) {
        k.push_back('a');
        return k;
    }
    const uint8_t mode = data[pos++];
    const uint8_t kind = mode & 3u;
    if (kind == 0) {
        // Short key over a 64-symbol alphabet to force dense node4/16/48/256 transitions.
        size_t len = 1 + ((mode >> 2) & 3u);
        k.reserve(1 + len);
        for (size_t i = 0; i < len && pos < size; ++i) {
            k.push_back(static_cast<char>('!' + (data[pos++] % 64)));
        }
        return k.size() == 1 ? (k + "!") : k;
    }
    if (kind == 1) {
        // Shared long prefix (> max_prefix_llength = 10) + varying suffix.
        static const char* const prefixes[4] = {
            "shared_prefix_0123456789:",
            "shared_prefix_0123456789:sub:",
            "aaaaaaaaaaaaaaaa:",
            "p:",
        };
        k += prefixes[(mode >> 2) & 3u];
        size_t suffix_len = 1 + ((mode >> 4) & 7u);
        for (size_t i = 0; i < suffix_len && pos < size; ++i) {
            uint8_t c = data[pos++];
            k.push_back(static_cast<char>(c == 0 ? 1 : c));
        }
        return k;
    }
    // Arbitrary non-NUL bytes, 1..24 bytes.
    size_t len = 1 + ((mode >> 2) % 24u);
    k.reserve(1 + len);
    for (size_t i = 0; i < len && pos < size; ++i) {
        uint8_t c = data[pos++];
        k.push_back(static_cast<char>(c == 0 ? 1 : c));
    }
    return k.size() == 1 ? (k + "a") : k;
}

std::string make_val(const uint8_t* data, size_t size, size_t& pos) {
    if (pos >= size) return {};
    size_t len = data[pos++] % 48u;
    std::string v;
    v.reserve(len);
    for (size_t i = 0; i < len && pos < size; ++i) {
        v.push_back(static_cast<char>(data[pos++]));
    }
    return v;
}

art::value_type key_vt(const std::string& k) {
    return art::value_type(k.c_str(), k.size() + 1);
}

std::string leaf_key_str(const art::leaf* l) {
    auto kv = l->get_key();
    size_t n = kv.size;
    if (n > 0 && kv.bytes[n - 1] == 0) --n;
    return std::string(reinterpret_cast<const char*>(kv.bytes), n);
}

std::string leaf_val_str(const art::leaf* l) {
    auto vv = l->get_value();
    return std::string(reinterpret_cast<const char*>(vv.bytes), vv.size);
}
struct fuzz_tree : art::tree {
    using art::tree::tree;
    void remove_leaf(const logical_address&) override {}
};
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 4) return 0;

    fuzz_tree t("fuzz", 0, nullptr, 0);
    std::map<std::string, std::string> model;
    art::key_options opts{};

    size_t pos = 0;
    const size_t max_steps = 160;
    for (size_t step = 0; step < max_steps && pos < size; ++step) {
        const uint8_t op = data[pos++] % 9;
        if (op == 0) {
            // INSERT (replace = true)
            std::string k = make_key(data, size, pos);
            std::string v = make_val(data, size, pos);
            bool existed = (model.find(k) != model.end());
            bool saw_old = false;
            bool ok = art::insert(&t, opts,
                                  key_vt(k),
                                  art::value_type(v.data(), v.size()),
                                  true,
                                  [&](const art::node_ptr& old) {
                                      if (!old.null()) saw_old = true;
                                  });
            if (!ok || saw_old != existed) std::abort();
            model[k] = v;
        } else if (op == 1) {
            // INSERT_NO_REPLACE (replace = false)
            std::string k = make_key(data, size, pos);
            std::string v = make_val(data, size, pos);
            bool existed = (model.find(k) != model.end());
            bool saw_old = false;
            bool ok = art::insert(&t, opts,
                                  key_vt(k),
                                  art::value_type(v.data(), v.size()),
                                  false,
                                  [&](const art::node_ptr& old) {
                                      if (!old.null()) saw_old = true;
                                  });
            if (!ok || saw_old) std::abort();
            if (!existed) model[k] = v;
        } else if (op == 2) {
            // ERASE
            std::string k = make_key(data, size, pos);
            bool found_cb = false;
            art::erase(&t, key_vt(k),
                       [&](const art::node_ptr& n) {
                           if (!n.null()) found_cb = true;
                       });
            auto it = model.find(k);
            bool existed = (it != model.end());
            if (found_cb != existed) std::abort();
            if (existed) model.erase(it);
        } else if (op == 3) {
            // SEARCH
            std::string k = make_key(data, size, pos);
            art::node_ptr n = art::search(&t, key_vt(k));
            auto it = model.find(k);
            if (it == model.end()) {
                if (!n.null()) std::abort();
            } else {
                if (n.null()) std::abort();
                const art::leaf* l = n.const_leaf();
                if (leaf_key_str(l) != it->first || leaf_val_str(l) != it->second) std::abort();
            }
        } else if (op == 4) {
            // LOWER_BOUND
            std::string k = make_key(data, size, pos);
            art::node_ptr n = art::lower_bound(&t, key_vt(k));
            auto it = model.lower_bound(k);
            if (it == model.end()) {
                if (!n.null()) std::abort();
            } else {
                if (n.null()) std::abort();
                const art::leaf* l = n.const_leaf();
                if (leaf_key_str(l) != it->first || leaf_val_str(l) != it->second) std::abort();
            }
        } else if (op == 5) {
            // MINIMUM & MAXIMUM
            art::node_ptr mn = art::minimum(&t);
            art::node_ptr mx = art::maximum(&t);
            if (model.empty()) {
                if (!mn.null() || !mx.null()) std::abort();
            } else {
                if (mn.null() || mx.null()) std::abort();
                if (leaf_key_str(mn.const_leaf()) != model.begin()->first) std::abort();
                if (leaf_val_str(mn.const_leaf()) != model.begin()->second) std::abort();
                if (leaf_key_str(mx.const_leaf()) != model.rbegin()->first) std::abort();
                if (leaf_val_str(mx.const_leaf()) != model.rbegin()->second) std::abort();
            }
        } else if (op == 6) {
            // RANGE [lo, hi]
            std::string lo = make_key(data, size, pos);
            std::string hi = make_key(data, size, pos);
            if (lo > hi) std::swap(lo, hi);
            std::vector<std::pair<std::string, std::string>> got;
            art::range(&t,
                       key_vt(lo),
                       key_vt(hi),
                       [&](void*, art::value_type k, art::value_type v) -> int {
                           size_t kn = k.size;
                           if (kn > 0 && k.bytes[kn - 1] == 0) --kn;
                           got.emplace_back(
                               std::string(reinterpret_cast<const char*>(k.bytes), kn),
                               std::string(reinterpret_cast<const char*>(v.bytes), v.size));
                           return 0;
                       },
                       nullptr);
            std::vector<std::pair<std::string, std::string>> expected;
            for (auto it = model.lower_bound(lo); it != model.end() && it->first <= hi; ++it) {
                expected.emplace_back(it->first, it->second);
            }
            if (got != expected) std::abort();
        } else if (op == 7) {
            // UPDATE existing key
            std::string k = make_key(data, size, pos);
            std::string v = make_val(data, size, pos);
            bool existed = (model.find(k) != model.end());
            bool updated = art::update(&t, key_vt(k),
                                       [&](const art::node_ptr&) -> art::node_ptr {
                                           return t.tree_make_leaf(
                                               key_vt(k),
                                               art::value_type(v.data(), v.size()),
                                               opts);
                                       });
            if (updated != existed) std::abort();
            if (existed) model[k] = v;
        } else {
            // SIZE check
            if (t.size.load(std::memory_order_relaxed) != model.size()) std::abort();
        }
    }

    // Final full-tree consistency check.
    if (t.size.load(std::memory_order_relaxed) != model.size()) std::abort();
    for (const auto& [k, v] : model) {
        art::node_ptr n = art::search(&t, key_vt(k));
        if (n.null() || leaf_val_str(n.const_leaf()) != v) std::abort();
    }
    tree_destroy(&t);
    return 0;
}
