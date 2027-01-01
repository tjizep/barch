// ART 4-byte -> 8-byte pointer expansion and mixed/pure 8-byte tree tests - TODO 1283
#include "art/art.h"
#include "art/iterator.h"
#include "art/nodes.h"
#include "configuration.h"
#include "shard.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <vector>

static int failures = 0;

static void check(bool ok, const std::string &what) {
    std::printf("  %-64s %s\n", what.c_str(), ok ? "pass" : "FAIL");
    if (!ok)
        ++failures;
}

// Keys passed to art::* must be NUL-terminated with no interior NUL bytes.
// Leading byte is art::tstring (0x03) so leaf::check_key() accepts every length.
static art::value_type as_key(const std::string &s) {
    return art::value_type{s.c_str(), static_cast<unsigned>(s.size() + 1)};
}

static art::value_type as_val(const std::string &s) {
    return art::value_type{s.data(), static_cast<unsigned>(s.size())};
}

static std::string leaf_key_str(const art::leaf *l) {
    return std::string(reinterpret_cast<const char *>(l->key()), l->key_len());
}

static std::string leaf_val_str(const art::leaf *l) {
    const auto v = l->raw_value();
    return std::string(v.chars(), v.size);
}

struct node_audit {
    size_t leaves = 0;
    std::array<size_t, 5> ptr4{}; // indexed by art::node_4..art::node_256 (1..4)
    std::array<size_t, 5> ptr8{};
    bool ok = true;
    std::string err;

    [[nodiscard]] size_t total4() const {
        return ptr4[1] + ptr4[2] + ptr4[3] + ptr4[4];
    }
    [[nodiscard]] size_t total8() const {
        return ptr8[1] + ptr8[2] + ptr8[3] + ptr8[4];
    }
};

static size_t audit_walk(art::tree *t, const art::node_ptr &n, node_audit &out) {
    if (n.null())
        return 0;
    if (n.is_leaf) {
        ++out.leaves;
        return 1;
    }
    const auto &d = n->data();
    const uint8_t ty = d.type;
    if (ty < art::node_4 || ty > art::node_256) {
        out.ok = false;
        out.err = "invalid node type";
        return 0;
    }
    if (d.pointer_size == 4) {
        ++out.ptr4[ty];
    } else if (d.pointer_size == 8) {
        ++out.ptr8[ty];
    } else {
        out.ok = false;
        out.err = "invalid pointer_size";
        return 0;
    }

    size_t sub = 0;
    size_t children_seen = 0;
    auto visit_child = [&](const art::node_ptr &ch) {
        if (ch.null())
            return;
        ++children_seen;
        if (d.pointer_size == 4 && ch.logical.address() >= art::ptr4_limit()) {
            out.ok = false;
            out.err = "4-byte node holds child address >= ptr4_limit";
        }
        sub += audit_walk(t, ch, out);
    };

    if (ty == art::node_4 || ty == art::node_16) {
        for (unsigned i = 0; i < d.occupants; ++i)
            visit_child(n->get_child(i));
    } else if (ty == art::node_48) {
        const auto *keys = n->get_keys();
        for (unsigned i = 0; i < 256; ++i) {
            if (keys[i])
                visit_child(n->get_child(keys[i] - 1));
        }
    } else if (ty == art::node_256) {
        for (unsigned i = 0; i < 256; ++i) {
            if (n->has_child(i))
                visit_child(n->get_child(i));
        }
    }

    if (children_seen != d.occupants) {
        out.ok = false;
        out.err = "occupants mismatch";
    }
    if (sub != d.descendants) {
        out.ok = false;
        out.err = "descendants mismatch (got " + std::to_string(d.descendants) +
                  ", actual " + std::to_string(sub) + ")";
    }
    return sub;
}

static node_audit audit_tree(art::tree *t) {
    node_audit out;
    audit_walk(t, t->root, out);
    if (out.leaves != t->size.load(std::memory_order_relaxed)) {
        out.ok = false;
        out.err = "tree->size mismatch";
    }
    return out;
}

static std::string make_key_bytes(char tag, const std::string &body) {
    std::string s;
    s.reserve(2 + body.size());
    s.push_back(static_cast<char>(art::tstring));
    s.push_back(tag);
    s.append(body);
    return s;
}

static bool verify_against_oracle(const std::shared_ptr<barch::shard> &sh,
                                  const std::map<std::string, std::string> &oracle,
                                  const std::string &phase,
                                  bool check_full_walks) {
    art::tree *t = sh.get();
    const auto aud = audit_tree(t);
    if (!aud.ok) {
        check(false, phase + ": tree audit (" + aud.err + ")");
        return false;
    }
    if (t->size.load(std::memory_order_relaxed) != oracle.size()) {
        check(false, phase + ": size " + std::to_string(t->size.load()) +
                         " != oracle " + std::to_string(oracle.size()));
        return false;
    }

    // 1. minimum / maximum
    const auto mn = art::minimum(t);
    const auto mx = art::maximum(t);
    if (oracle.empty()) {
        if (!mn.null() || !mx.null()) {
            check(false, phase + ": empty tree min/max non-null");
            return false;
        }
        return true;
    }
    if (mn.null() || !mn.is_leaf || leaf_key_str(mn.peek_leaf()) != oracle.begin()->first ||
        leaf_val_str(mn.peek_leaf()) != oracle.begin()->second) {
        check(false, phase + ": minimum mismatch");
        return false;
    }
    if (mx.null() || !mx.is_leaf || leaf_key_str(mx.peek_leaf()) != oracle.rbegin()->first ||
        leaf_val_str(mx.peek_leaf()) != oracle.rbegin()->second) {
        check(false, phase + ": maximum mismatch");
        return false;
    }

    // 2. art::search for every key in oracle
    for (const auto &[k, v] : oracle) {
        const auto n = art::search(t, as_key(k));
        if (n.null() || !n.is_leaf || leaf_val_str(n.peek_leaf()) != v) {
            check(false, phase + ": search hit mismatch");
            return false;
        }
    }

    // 3. art::each_leaf exact match in sorted order
    std::vector<std::pair<std::string, std::string>> seen;
    seen.reserve(oracle.size());
    art::each_leaf(t, [&](const art::leaf &l) {
        seen.emplace_back(leaf_key_str(&l), leaf_val_str(&l));
        return true;
    });
    if (seen.size() != oracle.size()) {
        check(false, phase + ": each_leaf count mismatch");
        return false;
    }
    {
        size_t idx = 0;
        for (const auto &[k, v] : oracle) {
            if (seen[idx].first != k || seen[idx].second != v) {
                check(false, phase + ": each_leaf order/value mismatch at " + std::to_string(idx));
                return false;
            }
            ++idx;
        }
    }

    if (!check_full_walks)
        return true;

    // 4. lower_bound (no-trace and traced) on hits, gaps, before-first, after-last
    std::vector<std::string> probes;
    probes.push_back(std::string(1, static_cast<char>(art::tstring))); // before all
    probes.push_back(make_key_bytes('\xff', "zzzz"));                  // after all
    {
        size_t step = std::max<size_t>(1, oracle.size() / 200);
        size_t i = 0;
        for (const auto &[k, _] : oracle) {
            if (i % step == 0) {
                probes.push_back(k);             // exact hit
                probes.push_back(k + "!");       // gap just after
                if (k.size() > 2) {
                    std::string pre = k.substr(0, k.size() - 1);
                    probes.push_back(pre);       // prefix gap
                }
            }
            ++i;
        }
    }
    for (const auto &p : probes) {
        auto it = oracle.lower_bound(p);
        const auto nt = art::lower_bound(t, as_key(p));
        art::trace_list tl;
        const auto tr = art::lower_bound(tl, t, as_key(p));
        if (it == oracle.end()) {
            if (!nt.null() || !tr.null()) {
                check(false, phase + ": lower_bound expected null");
                return false;
            }
        } else {
            if (nt.null() || tr.null() ||
                leaf_key_str(nt.peek_leaf()) != it->first ||
                leaf_key_str(tr.peek_leaf()) != it->first) {
                check(false, phase + ": lower_bound mismatch");
                return false;
            }
        }
    }

    // 5. raw_iterator forward walk, backward walk, skip(), and fast_distance()
    {
        art::raw_iterator it(sh);
        size_t idx = 0;
        for (const auto &[k, v] : oracle) {
            if (!it.ok() || leaf_key_str(it.l()) != k || leaf_val_str(it.l()) != v) {
                check(false, phase + ": raw_iterator forward mismatch at " + std::to_string(idx));
                return false;
            }
            it.next();
            ++idx;
        }
        if (it.ok()) {
            check(false, phase + ": raw_iterator did not reach end");
            return false;
        }
    }
    {
        art::raw_iterator it(sh);
        if (!it.last()) {
            check(false, phase + ": raw_iterator::last() failed");
            return false;
        }
        size_t idx = oracle.size();
        for (auto rit = oracle.rbegin(); rit != oracle.rend(); ++rit) {
            --idx;
            if (!it.ok() || leaf_key_str(it.l()) != rit->first) {
                check(false, phase + ": raw_iterator backward mismatch at " + std::to_string(idx));
                return false;
            }
            it.previous();
        }
        if (it.ok()) {
            check(false, phase + ": raw_iterator backward did not end");
            return false;
        }
    }
    if (oracle.size() >= 10) {
        std::vector<std::string> sorted_keys;
        sorted_keys.reserve(oracle.size());
        for (const auto &[k, _] : oracle)
            sorted_keys.push_back(k);

        art::raw_iterator a(sh);
        const int64_t s1 = static_cast<int64_t>(sorted_keys.size() / 3);
        const int64_t moved1 = a.skip(s1);
        if (moved1 != s1 || !a.ok() || leaf_key_str(a.l()) != sorted_keys[static_cast<size_t>(s1)]) {
            check(false, phase + ": raw_iterator::skip(s1) mismatch");
            return false;
        }
        art::raw_iterator b(sh, as_key(sorted_keys[static_cast<size_t>(s1)]));
        const int64_t s2 = static_cast<int64_t>(sorted_keys.size() / 3);
        b.skip(s2);
        const int64_t fd = a.fast_distance(b);
        const int64_t sd = a.distance(b);
        // fast_distance is half-open [a, b) == s2; distance is inclusive [a, b] == s2 + 1.
        if (fd != s2 || sd != s2 + 1) {
            check(false, phase + ": fast_distance(" + std::to_string(fd) +
                             ") / distance(" + std::to_string(sd) +
                             ") expected " + std::to_string(s2) + "/" + std::to_string(s2 + 1));
            return false;
        }
    }

    return true;
}

static void run_regime(const std::string &label, uint64_t limit, bool expect_both_4_and_8) {
    std::printf("regime: %s (ptr4_max_address = %llu)\n",
                label.c_str(), static_cast<unsigned long long>(limit));
    art::ptr4_max_address.store(limit, std::memory_order_relaxed);

    auto sh = std::make_shared<barch::shard>("artptr8_" + label, 0, barch::shard::scratch_t{});
    sh->opt_ordered_keys = true;
    sh->opt_hybrid_keys = false;
    art::tree *t = sh.get();
    std::map<std::string, std::string> oracle;
    art::key_options opts{};

    // Build keys that force node_4, node_16, node_48, node_256, and long >max_prefix_llength prefixes.
    std::vector<std::string> keys;

    // Group A: 200 distinct bytes under one prefix -> forces node_4 -> 16 -> 48 -> 256.
    for (unsigned b = 1; b <= 200; ++b) {
        std::string body;
        body.push_back(static_cast<char>(b));
        body.append("_dense");
        keys.push_back(make_key_bytes('A', body));
    }
    // Group F: 10 distinct bytes inserted early so it sits as a 4-byte node_16 in
    // mixed_16k and upgrades live (node16_4 -> node16_8) during Phase 2 updates.
    for (unsigned b = 1; b <= 10; ++b) {
        std::string body;
        body.push_back(static_cast<char>(b));
        body.append("_n16");
        keys.push_back(make_key_bytes('F', body));
    }
    // Group B: second dense node_256 under another prefix, plus sub-trees of size 4, 16, 48.
    for (unsigned b = 1; b <= 120; ++b) {
        std::string body;
        body.push_back(static_cast<char>(b));
        for (unsigned c = 1; c <= 4; ++c) {
            std::string sub = body;
            sub.push_back(static_cast<char>(c));
            keys.push_back(make_key_bytes('B', sub));
        }
    }
    // Group C: node_48 fanout (30 distinct children) with 25-byte shared prefix (> max_prefix_llength = 10).
    const std::string long_pre(25, 'p');
    for (unsigned b = 1; b <= 30; ++b) {
        std::string body = long_pre;
        body.push_back(static_cast<char>(b));
        body.append("_tail");
        keys.push_back(make_key_bytes('C', body));
    }
    // Prefix splits inside the long shared prefix at several depths.
    keys.push_back(make_key_bytes('C', std::string(5, 'p') + "X_split5"));
    keys.push_back(make_key_bytes('C', std::string(12, 'p') + "Y_split12"));
    keys.push_back(make_key_bytes('C', std::string(20, 'p') + "Z_split20"));

    // Group D: 600 random keys with varied lengths to exercise arbitrary splits & node_16s.
    std::mt19937_64 rng(0x1283cafeULL ^ limit);
    for (int i = 0; i < 600; ++i) {
        const size_t len = 4 + (rng() % 32);
        std::string body;
        body.reserve(len);
        for (size_t j = 0; j < len; ++j) {
            // Avoid NUL (0)
            body.push_back(static_cast<char>(1 + (rng() % 254)));
        }
        keys.push_back(make_key_bytes('D', body));
    }

    // Group E: second node_48 (30 distinct children) inserted late so it builds with
    // addresses above higher mixed thresholds (e.g. mixed_16k).
    for (unsigned b = 1; b <= 30; ++b) {
        std::string body = "late_n48_";
        body.push_back(static_cast<char>(b));
        body.append("_end");
        keys.push_back(make_key_bytes('E', body));
    }

    // Phase 1: insert all keys (first batch small values so early nodes stay < limit in mixed mode).
    for (size_t i = 0; i < keys.size(); ++i) {
        const std::string val = "v_" + std::to_string(i);
        art::insert(t, opts, as_key(keys[i]), as_val(val), true, [](const art::node_ptr &) {});
        oracle[keys[i]] = val;
    }

    const auto aud_after_insert = audit_tree(t);
    check(aud_after_insert.ok, label + ": audit after insert (" + aud_after_insert.err + ")");
    std::printf("    nodes after insert: ptr4=[n4:%zu n16:%zu n48:%zu n256:%zu] ptr8=[n4:%zu n16:%zu n48:%zu n256:%zu]\n",
                aud_after_insert.ptr4[1], aud_after_insert.ptr4[2], aud_after_insert.ptr4[3], aud_after_insert.ptr4[4],
                aud_after_insert.ptr8[1], aud_after_insert.ptr8[2], aud_after_insert.ptr8[3], aud_after_insert.ptr8[4]);
    if (expect_both_4_and_8) {
        check(aud_after_insert.total4() > 0 && aud_after_insert.total8() > 0,
              label + ": tree has both 4-byte and 8-byte nodes");
    } else {
        check(aud_after_insert.total4() == 0 && aud_after_insert.total8() > 0,
              label + ": pure 8-byte tree has zero 4-byte nodes");
    }
    check(aud_after_insert.ptr8[art::node_4] > 0 &&
              aud_after_insert.ptr8[art::node_16] > 0 &&
              aud_after_insert.ptr8[art::node_48] > 0 &&
              aud_after_insert.ptr8[art::node_256] > 0,
          label + ": all four node types (4/16/48/256) exist with pointer_size=8");
    check(verify_against_oracle(sh, oracle, label + " insert", true),
          label + ": full oracle check after insert");

    // Phase 2: in-place replace, out-of-place replace (triggers 4->8 upgrades!), insert_no_replace, art::update.
    size_t idx = 0;
    for (const auto &k : keys) {
        if (idx % 3 == 0) {
            // Same-length in-place replacement
            std::string cur = oracle[k];
            if (!cur.empty()) cur[0] = 'W';
            art::insert(t, opts, as_key(k), as_val(cur), true, [](const art::node_ptr &) {});
            oracle[k] = cur;
        } else if (idx % 3 == 1) {
            // Longer value -> out-of-place reallocation (can cross ptr4_limit!)
            std::string bigger = "LONGER_VALUE_" + std::to_string(idx) + "_" + std::string(40, 'x');
            art::insert(t, opts, as_key(k), as_val(bigger), true, [](const art::node_ptr &) {});
            oracle[k] = bigger;
        } else if (idx % 9 == 2) {
            // art::update via zip_update
            std::string upd = "UPDATED_VIA_ZIP_" + std::to_string(idx) + "_" + std::string(24, 'u');
            const bool uok = art::update(t, as_key(k), [&](const art::node_ptr &) -> art::node_ptr {
                return t->tree_make_leaf(as_key(k), as_val(upd), opts);
            });
            if (!uok) {
                check(false, label + ": art::update returned false for existing key");
                break;
            }
            oracle[k] = upd;
        }
        ++idx;
    }
    // insert_no_replace on existing key must NOT overwrite; on new key must insert.
    {
        const std::string &existing = keys[0];
        const std::string bogus = "SHOULD_NOT_OVERWRITE";
        art::insert_no_replace(t, opts, as_key(existing), as_val(bogus), [](const art::node_ptr &) {});
        const std::string fresh = make_key_bytes('Z', "brand_new_no_replace");
        art::insert_no_replace(t, opts, as_key(fresh), as_val("fresh_val"), [](const art::node_ptr &) {});
        oracle[fresh] = "fresh_val";
        keys.push_back(fresh);
    }
    check(verify_against_oracle(sh, oracle, label + " replace/update", true),
          label + ": full oracle check after replace/update");
    {
        const auto aud_after_upd = audit_tree(t);
        std::printf("    nodes after update: ptr4=[n4:%zu n16:%zu n48:%zu n256:%zu] ptr8=[n4:%zu n16:%zu n48:%zu n256:%zu]\n",
                    aud_after_upd.ptr4[1], aud_after_upd.ptr4[2], aud_after_upd.ptr4[3], aud_after_upd.ptr4[4],
                    aud_after_upd.ptr8[1], aud_after_upd.ptr8[2], aud_after_upd.ptr8[3], aud_after_upd.ptr8[4]);
        if (expect_both_4_and_8) {
            check(aud_after_upd.total8() >= aud_after_insert.total8(),
                  label + ": 8-byte node count monotonically grew after out-of-place updates");
        }
    }

    // Phase 3: erase misses (must be no-ops) and staged erases forcing 256->48->16->4->collapse.
    for (int m = 0; m < 50; ++m) {
        const std::string miss = make_key_bytes('M', "missing_" + std::to_string(m));
        art::erase(t, as_key(miss));
    }
    // Erase 170 of the 200 keys in Group A so node_256 shrinks through 37 -> node_48 -> node_16 -> node_4.
    for (unsigned b = 1; b <= 170; ++b) {
        std::string body;
        body.push_back(static_cast<char>(b));
        body.append("_dense");
        const std::string k = make_key_bytes('A', body);
        art::erase(t, as_key(k));
        oracle.erase(k);
    }
    check(verify_against_oracle(sh, oracle, label + " shrink-256-to-48", true),
          label + ": oracle check after node_256 -> node_48 shrink");

    // Erase 25 more of Group A so node_48 shrinks through 12 -> node_16 -> node_4 -> single child.
    for (unsigned b = 171; b <= 198; ++b) {
        std::string body;
        body.push_back(static_cast<char>(b));
        body.append("_dense");
        const std::string k = make_key_bytes('A', body);
        art::erase(t, as_key(k));
        oracle.erase(k);
    }
    check(verify_against_oracle(sh, oracle, label + " shrink-to-node4", true),
          label + ": oracle check after node_48 -> node_16 -> node_4 shrink");

    // Re-insert half of Group A (freelist reuse + re-expansion) and verify again.
    for (unsigned b = 1; b <= 100; ++b) {
        std::string body;
        body.push_back(static_cast<char>(b));
        body.append("_dense");
        const std::string k = make_key_bytes('A', body);
        const std::string v = "reinsert_" + std::to_string(b);
        art::insert(t, opts, as_key(k), as_val(v), true, [](const art::node_ptr &) {});
        oracle[k] = v;
    }
    check(verify_against_oracle(sh, oracle, label + " reinsert", true),
          label + ": oracle check after re-insert");

    // Phase 4: shuffle remaining keys and erase every single one down to an empty tree.
    std::vector<std::string> remaining;
    remaining.reserve(oracle.size());
    for (const auto &[k, _] : oracle)
        remaining.push_back(k);
    std::shuffle(remaining.begin(), remaining.end(), rng);
    size_t erased = 0;
    for (const auto &k : remaining) {
        art::erase(t, as_key(k));
        oracle.erase(k);
        ++erased;
        if (erased == remaining.size() / 2) {
            check(verify_against_oracle(sh, oracle, label + " half-erased", true),
                  label + ": oracle check halfway through full erase");
        }
    }
    check(t->root.null() && t->size.load(std::memory_order_relaxed) == 0,
          label + ": tree is empty after erasing all keys");
    check(verify_against_oracle(sh, oracle, label + " empty", false),
          label + ": audit passes on empty tree");
}

static void test_save_reload_mixed() {
    std::printf("regime: save/reload mixed 4-byte + 8-byte shard\n");
    const auto orig_cwd = std::filesystem::current_path();
    const auto tmp = std::filesystem::temp_directory_path() / "barch_artptr8_save_test";
    std::error_code ec;
    std::filesystem::remove_all(tmp, ec);
    std::filesystem::create_directories(tmp, ec);
    std::filesystem::current_path(tmp);

    // Page 1 starts at logical_address(1, 0). Set limit mid-page-1 so early nodes
    // start 4-byte and later allocations cross the boundary into 8-byte.
    const uint64_t page1_base = logical_address(1, 0, nullptr).address();
    art::ptr4_max_address.store(page1_base + 4096, std::memory_order_relaxed);
    std::map<std::string, std::string> oracle;
    art::key_options opts{};
    size_t saved_ptr4 = 0, saved_ptr8 = 0;

    {
        auto sh = std::make_shared<barch::shard>("ptr8persist", 0, 0);
        sh->opt_ordered_keys = true;
        sh->opt_hybrid_keys = false;
        art::tree *t = sh.get();
        for (unsigned b = 1; b <= 150; ++b) {
            std::string body;
            body.push_back(static_cast<char>(b));
            body.append("_persist");
            const std::string k = make_key_bytes('P', body);
            const std::string v = "pv_" + std::to_string(b);
            art::insert(t, opts, as_key(k), as_val(v), true, [](const art::node_ptr &) {});
            oracle[k] = v;
        }
        for (int i = 0; i < 300; ++i) {
            const std::string k = make_key_bytes('Q', "key_" + std::to_string(i));
            const std::string v = "val_" + std::to_string(i) + "_padding_bytes";
            art::insert(t, opts, as_key(k), as_val(v), true, [](const art::node_ptr &) {});
            oracle[k] = v;
        }
        const auto aud = audit_tree(t);
        saved_ptr4 = aud.total4();
        saved_ptr8 = aud.total8();
        check(aud.ok && saved_ptr4 > 0 && saved_ptr8 > 0,
              "save: mixed 4-byte + 8-byte shard valid before save");
        check(sh->save(false), "save: shard::save() succeeded");
    }

    {
        auto sh = std::make_shared<barch::shard>("ptr8persist", 0, 0);
        sh->opt_ordered_keys = true;
        sh->opt_hybrid_keys = false;
        check(sh->load(false), "reload: shard::load() succeeded");
        const auto aud = audit_tree(sh.get());
        check(aud.ok && aud.total4() == saved_ptr4 && aud.total8() == saved_ptr8,
              "reload: 4-byte and 8-byte node counts match saved tree");
        check(verify_against_oracle(sh, oracle, "reload", true),
              "reload: full oracle check passes after load");
    }

    std::filesystem::current_path(orig_cwd);
    std::filesystem::remove_all(tmp, ec);
}

int main() {
    const uint64_t saved_limit = art::ptr4_max_address.load(std::memory_order_relaxed);

    // Page 1 starts at logical_address(1, 0). Place thresholds mid-page-1 so early
    // leaves and inner nodes start 4-byte and later allocations trigger live 4->8 upgrades.
    const uint64_t page1_base = logical_address(1, 0, nullptr).address();

    // 1. Mixed 4-byte + 8-byte tree with threshold at page 1 + 4 KiB.
    run_regime("mixed_4k", page1_base + 4096, true);

    // 2. Mixed tree with threshold at page 1 + 16 KiB so full node_48/node_256
    //    grow in 4-byte mode first and then expand in-place to 8-byte.
    run_regime("mixed_16k", page1_base + 16384, true);

    // 3. Pure 8-byte tree from the very first key (ptr4_max_address = 0).
    run_regime("pure_8b", 0, false);

    // 4. Save and reload of a mixed 4-byte + 8-byte shard.
    test_save_reload_mixed();

    art::ptr4_max_address.store(saved_limit, std::memory_order_relaxed);

    std::printf("\n%d failure(s)\n", failures);
    return failures ? 1 : 0;
}
