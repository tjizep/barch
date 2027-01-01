#include <cstdlib>
#include <cstring>
#include <cstdio>
#include <cassert>
#include <bit>
#include <vector>
#include <atomic>
#ifdef __ARM_NEON__
#include "../sse2neon.h"
#elif defined(__i386__) || defined(__amd64__) || defined(__x86_64__) || defined(_M_X64) || defined(_M_IX86)
#include <emmintrin.h>
#endif
#include "art.h"
#include "node_content.h"

#include "../dictionary_compressor.h"
#include "../../external/include/valkeymodule.h"
#include "../statistics.h"
#include "../memory_measurement.h"
#include "../logical_allocator.h"
#include "../keys.h"
#include "../lzr_log.h"
#include "../module.h"

// Recursively destroys the tree
static void destroy_node(const art::node_ptr& n) {
    // Break if null
    if (n.null()) return;

    if (n.is_leaf) {
        free_leaf_node(n);
        return;
    }
    // Handle each node type
    switch (n->type()) {
        case art::node_4:
        case art::node_16:
            for (int i = 0; i < n->data().occupants; i++) {
                destroy_node(n->get_node(i));
            }
            break;
        case art::node_48:
            for (int i = 0; i < 256; i++) {
                int idx = n->get_key(i);
                if (!idx) continue;

                destroy_node(n->get_node(idx - 1));
            }
            break;
        case art::node_256:
            for (int i = 0; i < 256; i++) {
                if (!n->has_child(i)) continue;
                destroy_node(n->get_node(i));
            }
            break;
        default:
            abort_with("unknown or invalid key type");
    }

    // Free ourself on the way up
    free_node(n);
}

/**
 * Destroys an ART tree
 * @return 0 on success.
 */
int tree_destroy(art::tree *t) {
    destroy_node(t->root);
    return 0;
}

#if 0
static art::node_ptr find_child(const art::node_ptr& n, unsigned char c) {
    if (n.null()) return nullptr;
    if (n.is_leaf) return nullptr;

    unsigned i = n->index(c);
    return n->get_child(i);
}
#endif

/**
 * return last element of trace unless its empty
 */
static art::trace_element &last_el(art::trace_list &trace) {
    if (trace.empty())
        abort_with("the trace is empty");
    return trace.back();
}
#if 0
static const art::trace_element& last_el(const art::trace_list& trace)
{
    if (trace.empty())
        abort();
    return *(trace.rbegin());
}
#endif
static art::node_ptr last_node(const art::trace_list &trace) {
    if (trace.empty())
        return nullptr;
    return trace.rbegin()->child;
}

static art::trace_element first_child_off(art::node_ptr n);
static art::trace_element increment_te(const art::trace_element &te);

//static art::trace_element last_child_off(art::node_ptr n);
static art::node_ptr inner_maximum(art::node_ptr n);

/**
 * assuming that the path to each leaf is not the same depth
 * we always have to check and extend if required
 * @return false if any non leaf node has no child
 */
static bool extend_trace_min(const art::node_ptr &root, art::trace_list &trace) {
    if (trace.empty()) {
        trace.push_back(first_child_off(root));
    };
    art::trace_element u = last_el(trace);
    while (!u.child.is_leaf) {
        u = first_child_off(u.child);
        if (u.empty()) {
            return false;
        }
        trace.push_back(u);
    }
    return true;
}

static art::trace_element last_child_off(const art::node_ptr& n) {
    if (n.null()) return {nullptr, nullptr, 0};
    if (n.is_leaf) return {nullptr, nullptr, 0};
    auto idx = n->last_index();

    return {n, n->get_child(idx.first), idx.first, idx.second};
}

static bool extend_trace_max
(   const art::node_ptr& root,
    art::trace_list &trace
    ) {
    if (trace.empty()) {
        trace.push_back(last_child_off(root));
    };
    art::trace_element u = last_el(trace);
    while (!u.child.is_leaf) {
        u = last_child_off(u.child);
        if (u.empty()) return false;
        trace.push_back(u);
    }
    return true;
}

/**
 * Searches for a value in the ART tree
 * @arg t The tree
 * @arg key The key
 * @arg key_len The length of the key
 * @return NULL if the item was not found, otherwise
 * the value pointer is returned.
 *
 */
static art::node_ptr inner_lower_bound(art::trace_list &trace, const art::tree *t, art::value_type key);
static art::node_ptr inner_lower_bound_notrace(const art::tree *t, art::value_type key);
// No memory inside a command: rethrow, so the command fails with an error and
// does not read a missing key or a skipped erase as the answer. Outside a
// command nothing above would catch it, so log it as before - TODO 1117.
static void no_memory(const std::exception& e, const char* file, int line) {
    if (barch::measurement::scope::current) throw;
    barch::err({e.what(), file, line});
    ++statistics::exceptions_raised;
}

// Direct-dispatch step over encoded_data without node_ptr proxy copies or
// virtual calls - TODO 1278, 1279.
template<unsigned SIZE, unsigned KEYS, uint8_t NT, typename PtrT>
static inline bool direct_step_child(const uint8_t* raw, uint8_t c,
                                     uint64_t& next_addr, bool& next_is_leaf,
                                     unsigned* out_pos = nullptr) {
    using ED = typename art::encoded_node_content<SIZE, KEYS, NT, PtrT>::encoded_data;
    const auto* ed = reinterpret_cast<const ED*>(raw);
    unsigned idx = SIZE;
    if constexpr (NT == art::node_4) {
        const unsigned occ = ed->occupants;
        for (unsigned i = 0; i < occ; ++i) {
            if (ed->keys[i] == c) {
                idx = i;
                break;
            }
        }
    } else if constexpr (NT == art::node_16) {
        const unsigned occ = ed->occupants;
#if defined(__ARM_NEON__) || defined(__i386__) || defined(__amd64__) || defined(__x86_64__) || defined(_M_X64) || defined(_M_IX86)
        const __m128i cmp = _mm_cmpeq_epi8(
            _mm_set1_epi8(static_cast<char>(c)),
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(ed->keys)));
        const unsigned mask = static_cast<unsigned>(_mm_movemask_epi8(cmp)) & ((1u << occ) - 1u);
        if (mask)
            idx = static_cast<unsigned>(std::countr_zero(mask));
#else
        for (unsigned i = 0; i < occ; ++i) {
            if (ed->keys[i] == c) {
                idx = i;
                break;
            }
        }
#endif
    } else if constexpr (NT == art::node_48) {
        const uint8_t slot = ed->keys[c];
        if (slot)
            idx = static_cast<unsigned>(slot - 1);
    } else if constexpr (NT == art::node_256) {
        idx = c;
    }
    if (idx >= SIZE)
        return false;
    const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
    if (v == 0)
        return false;
    if (out_pos)
        *out_pos = idx;
    next_addr = v;
    next_is_leaf = (ed->types[idx] == leaf_type);
    return true;
}

template<typename PtrT>
static inline bool direct_step_by_type(const uint8_t* raw, uint8_t type, uint8_t c,
                                       unsigned depth, uint64_t& next_addr, bool& next_is_leaf,
                                       unsigned* out_pos = nullptr) {
    switch (type) {
        case art::node_4:   return direct_step_child<4,   4,   art::node_4,   PtrT>(raw, c, next_addr, next_is_leaf, out_pos);
        case art::node_16:  return direct_step_child<16,  16,  art::node_16,  PtrT>(raw, c, next_addr, next_is_leaf, out_pos);
        case art::node_48:  return direct_step_child<48,  256, art::node_48,  PtrT>(raw, c, next_addr, next_is_leaf, out_pos);
        case art::node_256: return direct_step_child<256, 0,   art::node_256, PtrT>(raw, c, next_addr, next_is_leaf, out_pos);
        default:
            abort_with(depth == 0 ? "invalid root node" : "invalid node type");
    }
}

template<unsigned SIZE, unsigned KEYS, uint8_t NT, typename PtrT>
static inline bool direct_first_child(const uint8_t* raw, uint64_t& next_addr, bool& next_is_leaf) {
    using ED = typename art::encoded_node_content<SIZE, KEYS, NT, PtrT>::encoded_data;
    const auto* ed = reinterpret_cast<const ED*>(raw);
    unsigned idx = SIZE;
    if constexpr (NT == art::node_4 || NT == art::node_16) {
        if (ed->occupants > 0)
            idx = 0;
    } else if constexpr (NT == art::node_48) {
        for (unsigned i = 0; i < 256; ++i) {
            if (ed->keys[i]) {
                idx = static_cast<unsigned>(ed->keys[i] - 1);
                break;
            }
        }
    } else if constexpr (NT == art::node_256) {
        for (unsigned i = 0; i < 256; ++i) {
            if (ed->children.data[i]) {
                idx = i;
                break;
            }
        }
    }
    if (idx >= SIZE)
        return false;
    const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
    if (v == 0)
        return false;
    next_addr = v;
    next_is_leaf = (ed->types[idx] == leaf_type);
    return true;
}

template<typename PtrT>
static inline bool direct_first_by_type(const uint8_t* raw, uint8_t type,
                                        uint64_t& next_addr, bool& next_is_leaf) {
    switch (type) {
        case art::node_4:   return direct_first_child<4,   4,   art::node_4,   PtrT>(raw, next_addr, next_is_leaf);
        case art::node_16:  return direct_first_child<16,  16,  art::node_16,  PtrT>(raw, next_addr, next_is_leaf);
        case art::node_48:  return direct_first_child<48,  256, art::node_48,  PtrT>(raw, next_addr, next_is_leaf);
        case art::node_256: return direct_first_child<256, 0,   art::node_256, PtrT>(raw, next_addr, next_is_leaf);
        default:
            abort_with("invalid node type");
    }
}

static inline unsigned find_first_nonzero(const uint8_t* ptr, unsigned len) {
    unsigned i = 0;
#if defined(__ARM_NEON__) || defined(__i386__) || defined(__amd64__) || defined(__x86_64__) || defined(_M_X64) || defined(_M_IX86)
    const __m128i zero = _mm_setzero_si128();
    while (i + 16 <= len) {
        const __m128i chunk = _mm_loadu_si128(reinterpret_cast<const __m128i*>(ptr + i));
        const unsigned nz = (~static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(chunk, zero)))) & 0xffffu;
        if (nz)
            return i + static_cast<unsigned>(std::countr_zero(nz));
        i += 16;
    }
#endif
    while (i < len) {
        if (ptr[i])
            return i;
        ++i;
    }
    return len;
}

static inline unsigned find_ge16(const uint8_t* keys, unsigned occ, uint8_t c) {
#if defined(__ARM_NEON__) || defined(__i386__) || defined(__amd64__) || defined(__x86_64__) || defined(_M_X64) || defined(_M_IX86)
    const __m128i flip = _mm_set1_epi8(static_cast<char>(0x80));
    const __m128i cv = _mm_set1_epi8(static_cast<char>(c ^ 0x80u));
    const __m128i kv = _mm_xor_si128(_mm_loadu_si128(reinterpret_cast<const __m128i*>(keys)), flip);
    const unsigned lt_mask = static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpgt_epi8(cv, kv)));
    const unsigned ge_mask = (~lt_mask) & ((1u << occ) - 1u);
    return ge_mask ? static_cast<unsigned>(std::countr_zero(ge_mask)) : occ;
#else
    for (unsigned i = 0; i < occ; ++i) {
        if (keys[i] >= c)
            return i;
    }
    return occ;
#endif
}

template<unsigned SIZE, unsigned KEYS, uint8_t NT, typename PtrT>
static inline bool direct_last_child(const uint8_t* raw, uint64_t& next_addr, bool& next_is_leaf) {
    using ED = typename art::encoded_node_content<SIZE, KEYS, NT, PtrT>::encoded_data;
    const auto* ed = reinterpret_cast<const ED*>(raw);
    unsigned idx = SIZE;
    if constexpr (NT == art::node_4 || NT == art::node_16) {
        if (ed->occupants > 0)
            idx = static_cast<unsigned>(ed->occupants - 1);
    } else if constexpr (NT == art::node_48) {
        for (unsigned i = 256; i-- > 0;) {
            if (ed->keys[i]) {
                idx = static_cast<unsigned>(ed->keys[i] - 1);
                break;
            }
        }
    } else if constexpr (NT == art::node_256) {
        for (unsigned i = 256; i-- > 0;) {
            if (ed->types[i]) {
                idx = i;
                break;
            }
        }
    }
    if (idx >= SIZE)
        return false;
    const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
    if (v == 0)
        return false;
    next_addr = v;
    next_is_leaf = (ed->types[idx] == leaf_type);
    return true;
}

template<typename PtrT>
static inline bool direct_last_by_type(const uint8_t* raw, uint8_t type,
                                       uint64_t& next_addr, bool& next_is_leaf) {
    switch (type) {
        case art::node_4:   return direct_last_child<4,   4,   art::node_4,   PtrT>(raw, next_addr, next_is_leaf);
        case art::node_16:  return direct_last_child<16,  16,  art::node_16,  PtrT>(raw, next_addr, next_is_leaf);
        case art::node_48:  return direct_last_child<48,  256, art::node_48,  PtrT>(raw, next_addr, next_is_leaf);
        case art::node_256: return direct_last_child<256, 0,   art::node_256, PtrT>(raw, next_addr, next_is_leaf);
        default:
            abort_with("invalid node type");
    }
}

static inline uint64_t direct_maximum_addr(const alloc_pair* ap, uint64_t addr, bool is_lf) {
    auto* mut_ap = const_cast<alloc_pair*>(ap);
    const auto& nodes = ap->get_nodes();
    while (addr && !is_lf) {
        const auto* raw = nodes.read<uint8_t>(logical_address{addr, mut_ap});
        const auto* d = reinterpret_cast<const art::node_data*>(raw);
        uint64_t next_addr = 0;
        bool next_is_lf = false;
        bool ok = false;
        if (d->pointer_size == 4) {
            ok = direct_last_by_type<int32_t>(raw, d->type, next_addr, next_is_lf);
        } else if (d->pointer_size == 8) {
            ok = direct_last_by_type<uintptr_t>(raw, d->type, next_addr, next_is_lf);
        } else {
            abort_with("invalid pointer size");
        }
        if (!ok)
            return 0;
        addr = next_addr;
        is_lf = next_is_lf;
    }
    return addr;
}

static inline uint64_t direct_minimum_addr(const alloc_pair* ap, uint64_t addr, bool is_lf) {
    auto* mut_ap = const_cast<alloc_pair*>(ap);
    const auto& nodes = ap->get_nodes();
    while (addr && !is_lf) {
        const auto* raw = nodes.read<uint8_t>(logical_address{addr, mut_ap});
        const auto* d = reinterpret_cast<const art::node_data*>(raw);
        uint64_t next_addr = 0;
        bool next_is_lf = false;
        bool ok = false;
        if (d->pointer_size == 4) {
            ok = direct_first_by_type<int32_t>(raw, d->type, next_addr, next_is_lf);
        } else if (d->pointer_size == 8) {
            ok = direct_first_by_type<uintptr_t>(raw, d->type, next_addr, next_is_lf);
        } else {
            abort_with("invalid pointer size");
        }
        if (!ok)
            return 0;
        addr = next_addr;
        is_lf = next_is_lf;
    }
    return addr;
}

art::node_ptr art::search(const art::tree *t, art::value_type key) {
    ++statistics::get_ops;
    try {
        if (!t || t->root.null()) {
            return nullptr;
        }
        auto *ap = const_cast<art::tree *>(t);
        const auto &nodes = t->get_nodes();
        const auto &leaves = t->get_leaves();
        uint64_t addr = t->root.logical.address();
        bool is_lf = t->root.is_leaf;
        unsigned depth = 0;
        while (addr) {
            if (is_lf) {
                const auto *l = leaves.read<leaf>(logical_address{addr, ap});
                if (!l->expired() && l->get_key() == key) {
                    ++statistics::keys_found;
                    return logical_address{addr, ap};
                }
                return nullptr;
            }
            if (depth >= key.size) {
                return nullptr;
            }
            const auto *raw = nodes.read<uint8_t>(logical_address{addr, ap});
            const auto *d = reinterpret_cast<const node_data *>(raw);
            if (depth == 0 && d->type > 4u) {
                abort_with("invalid root node");
            }
            const unsigned plen = d->prefix_len();
            if (plen) {
                if (plen >= key.size - depth) {
                    return nullptr;
                }
                const unsigned cmp = std::min<unsigned>(max_prefix_llength, plen);
                for (unsigned i = 0; i < cmp; ++i) {
                    if (d->partial[i] != key.bytes[depth + i]) {
                        return nullptr;
                    }
                }
                depth += plen;
            }
            const uint8_t c = key.bytes[depth];
            uint64_t next_addr = 0;
            bool next_is_lf = false;
            bool found = false;
            if (d->pointer_size == 4) {
                found = direct_step_by_type<int32_t>(raw, d->type, c, depth, next_addr, next_is_lf);
            } else if (d->pointer_size == 8) {
                found = direct_step_by_type<uintptr_t>(raw, d->type, c, depth, next_addr, next_is_lf);
            } else {
                abort_with("invalid pointer size");
            }
            if (!found) {
                return nullptr;
            }
            addr = next_addr;
            is_lf = next_is_lf;
            ++depth;
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return nullptr;
}
static bool zip_update
(   art::trace_list::reverse_iterator it,
    const art::trace_list::reverse_iterator& rend,
    const art::node_ptr& new_node
) {
    if (it == rend) return true;
    art::trace_element &te = *it;
    art::node_ptr p = te.parent;
    if (!p.null() && p != new_node) {

        art::node_ptr p1 = p;
        p1 = p.modify()->expand_pointers(p1, {new_node});
        p1.modify()->set_child(te.child_ix, new_node);
        if (p1 != p) {
            return zip_update(++it, rend, p1);
        }
        return true;
    }
    return false;
}
bool art::update(tree *t, value_type key,
    const std::function<node_ptr(const node_ptr &leaf)> &updater) {
    ++statistics::update_ops;
    try {
        // the trace is owned here, not read back out of the shared scratch buffer.
        // it has to survive updater(n) below, and updater is caller supplied - if it
        // touches any key on this thread it would refill a shared buffer, and
        // zip_update would then rewrite parent pointers along a trace belonging to
        // someone else's key. that corrupts the tree rather than just answering wrong
        trace_list trace;
        ++statistics::lb_ops;
        art::node_ptr n = lower_bound(trace, t, key);
        if (!n.is_leaf || n.const_leaf()->get_key() != key) return false;

        if (n.is_leaf) {
            const art::leaf *l = n.const_leaf();
            if (!l->expired()) {
                node_ptr new_leaf = updater(n);
                if (new_leaf.null()) {
                    return false;
                }
                if (new_leaf.const_leaf()->get_key() != n.const_leaf()->get_key()) {
                    return false;
                }
                if (!trace.empty()) {
                    if (!zip_update(trace.rbegin(), trace.rend(), new_leaf)) {
                        abort_with("zip update failed");
                        return false;
                    }
                }else {

                    t->root = new_leaf;
                }
                destroy_node(n);
                return true;
            } //skip this one if it's expired
        }


    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return false;
}

// Find the maximum leaf under a node
static art::node_ptr inner_maximum(art::node_ptr n) {
    if (n.null()) return nullptr;
    if (n.is_leaf) return n;
    auto* ap = const_cast<alloc_pair*>(&n.logical.get_ap<alloc_pair>());
    const uint64_t leaf_addr = direct_maximum_addr(ap, n.logical.address(), false);
    if (!leaf_addr) return nullptr;
    return logical_address{leaf_addr, ap};
}


// Find the minimum leaf under a node
static art::node_ptr inner_minimum(const art::node_ptr &n) {
    if (n.null()) return nullptr;
    if (n.is_leaf) return n;
    auto* ap = const_cast<alloc_pair*>(&n.logical.get_ap<alloc_pair>());
    const uint64_t leaf_addr = direct_minimum_addr(ap, n.logical.address(), false);
    if (!leaf_addr) return nullptr;
    return logical_address{leaf_addr, ap};
}

/**
 * Searches for the lower bound key
 * @arg t The tree
 * @arg key The key
 * @arg key_len The length of the key
 * @return nullptr if the item was not found, otherwise
 * the leaf containing the value pointer is returned.
 */
static bool increment_trace(const art::node_ptr &root, art::trace_list &trace);

// GET lower_bound that never touches the heap trace list. The path lives on
// the stack so increment/extend still work (integer keys share a long prefix
// and need that) without vector push_back of a fat trace_element per hop.
/*
 * peek_leaf throughout, not const_leaf: every leaf this touches is a candidate
 * being compared on the way to the answer, never the answer. It returns a
 * node_ptr and whoever consumes it stamps the LRU bit then - GET calls
 * const_leaf() on what it gets back. Stamping the comparisons marked keys
 * nobody asked for as recently used, and a miss marked four of them per
 * lookup while marking nothing the caller wanted. See TODO 306.
 */
/**
 * How a node's compressed prefix compares with the search key - TODO 324.
 *
 * A node stores at most `max_prefix_llength` bytes of its prefix while
 * `partial_len` says how long the prefix really is, so for a longer one the tail
 * was never written down and `check_prefix` cannot see it. Believing a match on
 * the stored part and stepping `depth` over the whole `partial_len` is how a
 * search key could diverge inside the part nobody compared and carry on into the
 * wrong subtree: `LB` on a key whose divergence fell in that gap answered with a
 * key from the far side of the tree, and a bounded `RANGE` lost every key the
 * shard held before it.
 *
 * The tail is recovered from a leaf below, which carries the whole key: any leaf
 * will do, because every key under this node shares these bytes by construction.
 *
 * Returns 0 when the key runs with the prefix for all of `partial_len`, less than
 * 0 when the subtree sorts below the key, more than 0 when it sorts above.
 */
// Direct-dispatch lower_bound over encoded_data - TODO 1281.
struct lb_frame {
    uint64_t parent_addr;
    uint64_t child_addr;
    unsigned child_ix;
    uint8_t child_key;
    bool child_is_leaf;
};

struct lb_path {
    static constexpr unsigned k_inline = 64;
    lb_frame el[k_inline];
    std::vector<lb_frame> dyn;
    unsigned n{0};

    void push(const lb_frame& f) {
        if (dyn.empty()) {
            if (n < k_inline) [[likely]] {
                el[n++] = f;
                return;
            }
            dyn.assign(el, el + k_inline);
        }
        dyn.push_back(f);
        ++n;
    }
    lb_frame& back() {
        return dyn.empty() ? el[n - 1] : dyn[n - 1];
    }
    const lb_frame& at(unsigned i) const {
        return dyn.empty() ? el[i] : dyn[i];
    }
    void pop() {
        if (!dyn.empty())
            dyn.pop_back();
        --n;
    }
};

template<typename PtrT>
static inline bool direct_lb_child_typed(const uint8_t* raw, uint8_t type, uint64_t parent_addr,
                                         uint8_t c, lb_frame& out, bool& is_equal) {
    switch (type) {
        case art::node_4: {
            using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned occ = ed->occupants;
            for (unsigned i = 0; i < occ; ++i) {
                if (ed->keys[i] >= c) {
                    const uint64_t v = static_cast<uint64_t>(ed->children.data[i]);
                    if (v) {
                        out = {parent_addr, v, i, ed->keys[i], ed->types[i] == leaf_type};
                        is_equal = (ed->keys[i] == c);
                        return true;
                    }
                }
            }
            return false;
        }
        case art::node_16: {
            using ED = typename art::encoded_node_content<16, 16, art::node_16, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned occ = ed->occupants;
            const unsigned i = find_ge16(ed->keys, occ, c);
            if (i < occ) {
                const uint64_t v = static_cast<uint64_t>(ed->children.data[i]);
                if (v) {
                    out = {parent_addr, v, i, ed->keys[i], ed->types[i] == leaf_type};
                    is_equal = (ed->keys[i] == c);
                    return true;
                }
            }
            return false;
        }
        case art::node_48: {
            using ED = typename art::encoded_node_content<48, 256, art::node_48, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            if (const uint8_t slot = ed->keys[c]) {
                const unsigned idx = static_cast<unsigned>(slot - 1);
                const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
                if (v) {
                    out = {parent_addr, v, idx, c, ed->types[idx] == leaf_type};
                    is_equal = true;
                    return true;
                }
            }
            const unsigned off = find_first_nonzero(ed->keys + c, 256u - c);
            const unsigned uc = static_cast<unsigned>(c) + off;
            if (uc < 256u) {
                const unsigned idx = static_cast<unsigned>(ed->keys[uc] - 1);
                const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
                if (v) {
                    out = {parent_addr, v, idx, static_cast<uint8_t>(uc), ed->types[idx] == leaf_type};
                    is_equal = (uc == c);
                    return true;
                }
            }
            return false;
        }
        case art::node_256: {
            using ED = typename art::encoded_node_content<256, 0, art::node_256, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            if (ed->types[c]) {
                const uint64_t v = static_cast<uint64_t>(ed->children.data[c]);
                if (v) {
                    out = {parent_addr, v, c, c, ed->types[c] == leaf_type};
                    is_equal = true;
                    return true;
                }
            }
            const unsigned off = find_first_nonzero(ed->types + c, 256u - c);
            const unsigned uc = static_cast<unsigned>(c) + off;
            if (uc < 256u) {
                const uint64_t v = static_cast<uint64_t>(ed->children.data[uc]);
                if (v) {
                    out = {parent_addr, v, uc, static_cast<uint8_t>(uc), ed->types[uc] == leaf_type};
                    is_equal = (uc == c);
                    return true;
                }
            }
            return false;
        }
        default:
            abort_with("invalid node type");
    }
}

template<typename PtrT>
static inline bool direct_first_frame_typed(const uint8_t* raw, uint8_t type,
                                            uint64_t parent_addr, lb_frame& out) {
    switch (type) {
        case art::node_4: {
            using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            if (ed->occupants == 0) return false;
            const uint64_t v = static_cast<uint64_t>(ed->children.data[0]);
            if (!v) return false;
            out = {parent_addr, v, 0, ed->keys[0], ed->types[0] == leaf_type};
            return true;
        }
        case art::node_16: {
            using ED = typename art::encoded_node_content<16, 16, art::node_16, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            if (ed->occupants == 0) return false;
            const uint64_t v = static_cast<uint64_t>(ed->children.data[0]);
            if (!v) return false;
            out = {parent_addr, v, 0, ed->keys[0], ed->types[0] == leaf_type};
            return true;
        }
        case art::node_48: {
            using ED = typename art::encoded_node_content<48, 256, art::node_48, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned uc = find_first_nonzero(ed->keys, 256u);
            if (uc >= 256u) return false;
            const unsigned idx = static_cast<unsigned>(ed->keys[uc] - 1);
            const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
            if (!v) return false;
            out = {parent_addr, v, idx, static_cast<uint8_t>(uc), ed->types[idx] == leaf_type};
            return true;
        }
        case art::node_256: {
            using ED = typename art::encoded_node_content<256, 0, art::node_256, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned uc = find_first_nonzero(ed->types, 256u);
            if (uc >= 256u) return false;
            const uint64_t v = static_cast<uint64_t>(ed->children.data[uc]);
            if (!v) return false;
            out = {parent_addr, v, uc, static_cast<uint8_t>(uc), ed->types[uc] == leaf_type};
            return true;
        }
        default:
            abort_with("invalid node type");
    }
}

template<typename PtrT>
static inline bool direct_next_frame_typed(const uint8_t* raw, uint8_t type,
                                           const lb_frame& cur, lb_frame& out) {
    switch (type) {
        case art::node_4: {
            using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned i = cur.child_ix + 1;
            if (i >= ed->occupants) return false;
            const uint64_t v = static_cast<uint64_t>(ed->children.data[i]);
            if (!v) return false;
            out = {cur.parent_addr, v, i, ed->keys[i], ed->types[i] == leaf_type};
            return true;
        }
        case art::node_16: {
            using ED = typename art::encoded_node_content<16, 16, art::node_16, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned i = cur.child_ix + 1;
            if (i >= ed->occupants) return false;
            const uint64_t v = static_cast<uint64_t>(ed->children.data[i]);
            if (!v) return false;
            out = {cur.parent_addr, v, i, ed->keys[i], ed->types[i] == leaf_type};
            return true;
        }
        case art::node_48: {
            using ED = typename art::encoded_node_content<48, 256, art::node_48, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned start = static_cast<unsigned>(cur.child_key) + 1;
            if (start >= 256u) return false;
            const unsigned uc = start + find_first_nonzero(ed->keys + start, 256u - start);
            if (uc >= 256u) return false;
            const unsigned idx = static_cast<unsigned>(ed->keys[uc] - 1);
            const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
            if (!v) return false;
            out = {cur.parent_addr, v, idx, static_cast<uint8_t>(uc), ed->types[idx] == leaf_type};
            return true;
        }
        case art::node_256: {
            using ED = typename art::encoded_node_content<256, 0, art::node_256, PtrT>::encoded_data;
            const auto* ed = reinterpret_cast<const ED*>(raw);
            const unsigned start = cur.child_ix + 1;
            if (start >= 256u) return false;
            const unsigned uc = start + find_first_nonzero(ed->types + start, 256u - start);
            if (uc >= 256u) return false;
            const uint64_t v = static_cast<uint64_t>(ed->children.data[uc]);
            if (!v) return false;
            out = {cur.parent_addr, v, uc, static_cast<uint8_t>(uc), ed->types[uc] == leaf_type};
            return true;
        }
        default:
            abort_with("invalid node type");
    }
}

static inline bool direct_first_frame_any(const art::tree* t, uint64_t parent_addr, lb_frame& out) {
    const auto* raw = t->get_nodes().read<uint8_t>(logical_address{parent_addr, const_cast<art::tree*>(t)});
    const auto* d = reinterpret_cast<const art::node_data*>(raw);
    if (d->pointer_size == 4)
        return direct_first_frame_typed<int32_t>(raw, d->type, parent_addr, out);
    if (d->pointer_size == 8)
        return direct_first_frame_typed<uintptr_t>(raw, d->type, parent_addr, out);
    abort_with("invalid pointer size");
}

static inline bool direct_next_frame_any(const art::tree* t, const lb_frame& cur, lb_frame& out) {
    const auto* raw = t->get_nodes().read<uint8_t>(logical_address{cur.parent_addr, const_cast<art::tree*>(t)});
    const auto* d = reinterpret_cast<const art::node_data*>(raw);
    if (d->pointer_size == 4)
        return direct_next_frame_typed<int32_t>(raw, d->type, cur, out);
    if (d->pointer_size == 8)
        return direct_next_frame_typed<uintptr_t>(raw, d->type, cur, out);
    abort_with("invalid pointer size");
}

static int direct_compare_prefix(const art::tree* t, uint64_t addr, const art::node_data* d,
                                 art::value_type key, unsigned depth) {
    const unsigned plen = d->prefix_len();
    const unsigned stored = std::min<unsigned>(art::max_prefix_llength, plen);
    const unsigned klen = key.length();
    const unsigned max_cmp = (depth < klen) ? std::min<unsigned>(stored, klen - depth) : 0;
    unsigned matched = 0;
    for (; matched < max_cmp; ++matched) {
        if (d->partial[matched] != key.bytes[depth + matched])
            return (int) d->partial[matched] - (int) key.bytes[depth + matched];
    }
    if (matched != stored)
        return 1; // key ended inside stored prefix: subtree > key
    if (plen <= stored)
        return 0;
    const uint64_t leaf_addr = direct_minimum_addr(t, addr, false);
    if (!leaf_addr)
        return 0;
    const auto* l = t->get_leaves().read<art::leaf>(logical_address{leaf_addr, const_cast<art::tree*>(t)});
    const art::value_type below = l->get_key();
    for (unsigned at = stored; at < plen; ++at) {
        const unsigned pos = depth + at;
        if (pos >= klen) return 1;
        if (pos >= below.length()) return 0;
        if (below.bytes[pos] != key.bytes[pos])
            return (int) below.bytes[pos] - (int) key.bytes[pos];
    }
    return 0;
}

static uint64_t direct_lower_bound_core(const art::tree *t, art::value_type key, lb_path &sp) {
    if (!t || t->root.null())
        return 0;
    auto *ap = const_cast<art::tree *>(t);
    const auto &nodes = t->get_nodes();
    const auto &leaves = t->get_leaves();
    const uint64_t root_addr = t->root.logical.address();

    if (t->root.is_leaf) {
        const auto *l = leaves.read<art::leaf>(logical_address{root_addr, ap});
        return (l->get_key() < key || l->expired()) ? 0 : root_addr;
    }

    auto path_extend_min = [&]() -> bool {
        if (sp.n == 0) {
            lb_frame f{};
            if (!direct_first_frame_any(t, root_addr, f)) return false;
            sp.push(f);
        }
        for (;;) {
            const auto &back = sp.back();
            if (!back.child_addr) return false;
            if (back.child_is_leaf) return true;
            lb_frame f{};
            if (!direct_first_frame_any(t, back.child_addr, f)) return false;
            sp.push(f);
        }
    };
    auto path_increment = [&]() -> bool {
        while (sp.n) {
            lb_frame nxt{};
            if (!direct_next_frame_any(t, sp.back(), nxt)) {
                sp.pop();
            } else {
                sp.back() = nxt;
                break;
            }
        }
        if (sp.n == 0) return false;
        return path_extend_min();
    };

    uint64_t addr = root_addr;
    bool is_lf = false;
    unsigned depth = 0;

    while (addr) {
        if (is_lf) {
            for (uint64_t i = 0;; ++i) {
                const auto &back = sp.back();
                if (!back.child_is_leaf) return 0;
                const auto *l = leaves.read<art::leaf>(logical_address{back.child_addr, ap});
                if (l->get_key() < key || l->expired()) {
                    if (!path_increment()) return 0;
                } else {
                    return back.child_addr;
                }
                if (i > statistics::max_spin) {
                    statistics::max_spin = i;
                }
            }
        }
        const auto *raw = nodes.read<uint8_t>(logical_address{addr, ap});
        const auto *d = reinterpret_cast<const art::node_data *>(raw);
        if (depth == 0 && d->type > 4u) {
            abort_with("invalid root node");
        }
        const unsigned plen = d->prefix_len();
        if (plen) {
            const int side = direct_compare_prefix(t, addr, d, key, depth);
            if (side != 0) {
                if (side < 0) {
                    if (!path_increment()) return 0;
                }
                break;
            }
            depth += plen;
            if (depth >= key.size) {
                break;
            }
        }

        const uint8_t c = (key.size == 0) ? 0u : key.bytes[std::min<unsigned>(depth, key.length())];
        lb_frame te{};
        bool is_equal = false;
        bool ok = false;
        if (d->pointer_size == 4) {
            ok = direct_lb_child_typed<int32_t>(raw, d->type, addr, c, te, is_equal);
        } else if (d->pointer_size == 8) {
            ok = direct_lb_child_typed<uintptr_t>(raw, d->type, addr, c, te, is_equal);
        } else {
            abort_with("invalid pointer size");
        }
        if (!ok) {
            if (!path_increment()) return 0;
            break;
        }
        sp.push(te);
        if (!is_equal) {
            break;
        }
        addr = te.child_addr;
        is_lf = te.child_is_leaf;
        ++depth;
    }
    if (!path_extend_min()) return 0;
    for (uint64_t i = 0;; ++i) {
        const auto &back = sp.back();
        if (!back.child_is_leaf) return 0;
        const auto *l = leaves.read<art::leaf>(logical_address{back.child_addr, ap});
        if (l->get_key() < key || l->expired()) {
            if (!path_increment()) return 0;
        } else {
            return back.child_addr;
        }
        if (i > statistics::max_spin) {
            statistics::max_spin = i;
        }
    }
}

static art::node_ptr inner_lower_bound_notrace(const art::tree *t, art::value_type key) {
    lb_path sp;
    const uint64_t leaf_addr = direct_lower_bound_core(t, key, sp);
    if (!leaf_addr) return nullptr;
    return logical_address{leaf_addr, const_cast<art::tree *>(t)};
}

/*
 * peek_leaf / leaves.read throughout so candidate comparisons never stamp LRU bits
 * (TODO 306). Materializes `trace` once at the end when a leaf is found - TODO 1281.
 */
static art::node_ptr inner_lower_bound(art::trace_list &trace, const art::tree *t, art::value_type key) {
    lb_path sp;
    const uint64_t leaf_addr = direct_lower_bound_core(t, key, sp);
    if (!leaf_addr) return nullptr;
    auto *ap = const_cast<art::tree *>(t);
    if (sp.n > 0) {
        trace.reserve(trace.size() + sp.n);
        for (unsigned i = 0; i < sp.n; ++i) {
            const auto &f = sp.at(i);
            art::node_ptr p = art::resolve_read_node(logical_address{f.parent_addr, ap});
            art::node_ptr ch = f.child_is_leaf
                ? art::node_ptr{logical_address{f.child_addr, ap}}
                : art::resolve_read_node(logical_address{f.child_addr, ap});
            trace.push_back({p, ch, f.child_ix, f.child_key});
        }
    }
    return logical_address{leaf_addr, ap};
}

// TODO: this is a fast function that reduces lower bound shimmying - but I'm not sure if itll always work
#if 0
static art::node_ptr inner_min_bound(art::trace_list& trace, const art::tree* t, art::value_type key)
{
    art::node_ptr n = t->root;
    int depth = 0, is_equal = 0;

    while (!n.null())
    {
        if (n.is_leaf)
        {
            auto l = n.const_leaf();
            if (l->expired())
            {
                art::erase((art::tree*)t, l->get_key());
                n = t->root;
                continue;
            }

            return n; // luxury return
        }
        auto& d = n->data();
        if (d.prefix_len())
        {
            unsigned prefix_len = n->check_prefix(key.bytes, key.length(), depth);
            if (prefix_len != std::min<unsigned>(art::max_prefix_llength, d.prefix_len()))
            {
                art::trace_element te = lower_bound_child(n, key.bytes, key.length(), depth+prefix_len, &is_equal);
                if (te.child_ix == d.occupants)
                {
                    if (trace.empty()) return nullptr;
                    if (!extend_trace_max(t->root, trace)) return nullptr;
                    n = last_el(trace).child;
                    continue;
                }
                break;
            }
            depth += d.prefix_len();
        }

        art::trace_element te = lower_bound_child(n, key.bytes, key.length(), depth, &is_equal);
        if (!te.empty())
        {
            trace.push_back(te);
        }else
        {
            abort_with("the trace is empty");
        }
        n = te.child;
        depth++;
    }
    if (!extend_trace_min(t->root, trace)) return nullptr;
    n = last_el(trace).child;
    return n;
}
#endif
static art::trace_element first_child_off(art::node_ptr n) {
    if (n.null())
        return {nullptr, nullptr, 0};
    if (n.is_leaf)
        return {nullptr, nullptr, 0};

    auto at = n->first_index();
    auto np = n->get_child(at.first);
    return {n, np, at.first, at.second};
}


static art::trace_element increment_te(const art::trace_element &te) {
    if (te.parent.null()) return {nullptr, nullptr, 0};
    if (te.parent.is_leaf) return {nullptr, nullptr, 0};

    const art::node *n = te.parent.get_node();
    auto np = n->next(te);
    return np;
}

static art::trace_element decrement_te(const art::trace_element &te) {
    if (te.parent.null()) return {nullptr, nullptr, 0};
    if (te.parent.is_leaf) return {nullptr, nullptr, 0};

    const art::node *n = te.parent.get_node();
    return n->previous(te);
}


static bool increment_trace(const art::node_ptr &root, art::trace_list &trace) {
    while (!trace.empty()) {
        auto &last = last_el(trace);
        auto npt = increment_te(last); //last.parent->next(last);
        if (!npt.valid()) {
            trace.pop_back();
        } else {
            trace.back() = npt;
            break;
        }
    }
    if (trace.empty()) {
        return false;
    }
    return extend_trace_min(root, trace);
}

static bool decrement_trace(const art::node_ptr &root, art::trace_list &trace) {
    while (!trace.empty() && last_el(trace) == last_el(trace).parent->first_index()) {
        trace.pop_back();
    }
    // nothing comes before the first key. It went back to the first key, so a
    // walk down from it saw that key again - TODO 1117
    if (trace.empty()) {
        return false;
    }
    auto &last = last_el(trace);
    trace.back() = decrement_te(last);
    return extend_trace_max(root, trace);
}
art::node_ptr art::lower_bound(trace_list& trace, const art::tree *t, art::value_type key) {
    return inner_lower_bound(trace, t, key);
}
art::node_ptr art::lower_bound(const art::tree *t, art::value_type key) {
    ++statistics::lb_ops;
    try {
        node_ptr al = inner_lower_bound_notrace(t, key);
        if (!al.null()) {
            return al;
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return nullptr;
}

int art::range(const art::tree *t, art::value_type key, art::value_type key_end, CallBack cb, void *data) {
    ++statistics::range_ops;
    try {
        art::trace_list tl;
        auto lb = inner_lower_bound(tl, t, key);
        if (lb.null()) return 0;
        // A tree that is a single leaf has no trace to walk: inner_lower_bound answers
        // with the leaf itself and leaves the trace empty, since there is no parent to
        // record and nothing to increment to. Bailing on that lost the leaf entirely, so
        // any range over a shard holding exactly one key answered nothing - which is what
        // made HLEN and HKEYS report an empty hash whenever it had one field, the field
        // key being alone in the shard it routes to. See TODO 58.
        if (tl.empty()) {
            const art::leaf *only = lb.peek_leaf();
            if (only && !only->expired() && only->compare(key_end) <= 0) {
                ++statistics::iter_range_ops;
                return cb(data, only->get_key(), only->raw_value());
            }
            return 0;
        }
        const art::leaf *al = lb.peek_leaf();
        if (al) {
            do {
                art::node_ptr n = last_el(tl).child;
                if (n.is_leaf) {
                    const art::leaf *leaf = n.peek_leaf();
                    if (leaf->compare(key_end) <= 0) {
                        // upper bound is not
                        if (!leaf->expired()) {
                            ++statistics::iter_range_ops;
                            int r = cb(data, leaf->get_key(), leaf->raw_value());
                            if (r != 0)
                                return r;
                        } //skip this one if it's expired
                    } else {
                        return 0;
                    }
                } else {
                    abort_with("not a leaf");
                }
            } while (increment_trace(t->root, tl));
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return 0;
}
#if 0
int art::range(const tree *t, value_type key, value_type key_end, LeafCallBack cb) {
    ++statistics::range_ops;
    try {
        trace_list tl;
        auto lb = inner_lower_bound(tl, t, key);
        if (lb.null()) return 0;
        const leaf *al = lb.peek_leaf();
        if (al) {
            do {
                if (tl.empty())
                    break;
                node_ptr n = last_el(tl).child;
                if (n.is_leaf) {
                    auto *leaf = n.peek_leaf();
                    if (leaf->compare(key_end) <= 0) {
                        // upper bound is not
                        if (!leaf->expired()) {
                            ++statistics::iter_range_ops;
                            int r = cb(n);
                            if (r != 0)
                                return r;
                        } //skip this one if it's expired
                    } else {
                        return 0;
                    }
                } else {
                    abort_with("not a leaf");
                }
            } while (increment_trace(t->root, tl));
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return 0;
}
#endif

art::node_ptr art::find(const tree* t, value_type key) {
    return art::search(t, key);
}
#include "iterator.h"

art::raw_iterator::iterator(barch::shard_ptr t) : t(t) {
    if (!t || !t->get_tree_size()) return;
    auto root = t->get_root();
    if (root.null()) return;
    if (root.is_leaf) {
        c = root;
        return;
    }
    if (!extend_trace_min(root, tl)) {
        tl.clear();
        return;
    }
    c = last_node(tl);
    if (!c.is_leaf) {
        tl.clear();
        c = nullptr;
    }
}

art::raw_iterator::iterator(barch::shard_ptr t, value_type unfiltered_key) : t(t) {
    ++statistics::lb_ops;
    try {
        if (!t) return;
        std::string kbuf;
        value_type key = s_filter_key(kbuf, unfiltered_key);
        auto lb = t->raw_lower_bound(tl, key); //inner_min_bound(tl, t, key);
        if (lb.null()) return;
        const art::leaf *al = lb.peek_leaf();
        if (!al) {
            tl.clear();
        } else {
            c = t->get_tree_size() == 1 ? lb : last_node(tl);
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
}

bool art::raw_iterator::previous() {
    if (!t) return false;
    statistics::iter_ops.fetch_add(1, std::memory_order_relaxed); // TODO 805
    c = nullptr;
    bool r = decrement_trace(t->get_root(), tl);
    if (!r) {
        tl.clear();
    } else {
        c = last_node(tl);
        if (!c.is_leaf) {
            c = nullptr;
        }
    }
    return r;
}

bool art::raw_iterator::next() {
    if (!t) return false;
    // one step, so a test can tell a skip from a walk by counting - TODO 805
    statistics::iter_ops.fetch_add(1, std::memory_order_relaxed);

    c = nullptr;
    bool r = increment_trace(t->get_root(), tl);
    if (!r) {
        tl.clear();
    } else {
        c = last_node(tl);
        if (!c.is_leaf) {
            c = nullptr;
        }

    }

    return r;


}

bool art::raw_iterator::end() const {
    return !t || !c.is_leaf || (t->get_tree_size() > 1 && tl.empty()) || t->get_tree_size() == 0;
}

bool art::raw_iterator::ok() const {
    return !end();
}

art::node_ptr art::raw_iterator::current() const {
    if (!t) return nullptr;
    return c;
}

const art::leaf *art::raw_iterator::l() const {
    return current().peek_leaf();
}

art::value_type art::raw_iterator::key() const {
    if (!t) return {};
    return l()->get_key();
}
bool art::raw_iterator::last() {
    if (!t || !t->get_tree_size()) return false;
    tl.clear();
    /*
     * A tree holding one key keeps that leaf *as* its root, and the trace walkers
     * cannot describe it: `last_child_off` answers an empty element for a leaf, so
     * `extend_trace_max` pushes that, finds the child null and gives up. The result
     * was that `last()` answered false on a shard holding exactly one key - which on
     * a space spread over hundreds of shards is most of the ones that hold anything.
     *
     * The other two places that touch a trace already know: the lower bound
     * constructor picks `lb` over `last_node(tl)` when the size is 1, and `end()`
     * only calls an empty trace the end when the size is greater than 1. This is the
     * third. An empty trace is right here - there is nothing before the only key, so
     * a later `previous()` correctly answers false. See TODO 138.
     */
    auto root = t->get_root();
    if (root.is_leaf) {
        c = root;
        return true;
    }
    if (!extend_trace_max(root, tl)) {
        tl.clear();
        return false;
    }
    c = last_node(tl);
    if (!c.is_leaf) {
        c = nullptr;
        return false;
    }
    return true;
}

art::value_type art::raw_iterator::value() const {
    if (!t) return {};
    return l()->raw_value();
}

bool art::raw_iterator::remove() const {
    if (end()) return false;
    /*
     * Through the shard's own remove, so it's in the change log and replicated
     * like any delete - TODO 498. tree_remove went round both, so ZPOPMIN, ZREM
     * and ZREMRANGEBYRANK left the score key in the log to come back on a
     * restart, and on every replica. Copied first: the key lives in the leaf
     * being removed.
     */
    const auto k = key();
    const std::string copy(k.chars(), k.size);
    return t->remove(value_type{copy.data(), (unsigned) copy.size()}, [](const node_ptr &) {});
}
#if 0
bool art::raw_iterator::update(std::function<node_ptr(const leaf *l)> updater) {
    if (end()) return false;
    auto &el = last_el(tl);
    art::node_ptr n = el.child;
    if (n.is_leaf) {
        const art::leaf *leaf = n.peek_leaf();
        if (!leaf->expired()) {
            node_ptr new_leaf = updater(leaf);
            n = n.modify()->expand_pointers(n, {new_leaf});
            n.modify()->set_child(el.child_ix, new_leaf);
            destroy_node(n);
            return true;
        } //skip this one if it's expired
    }
    return false;
}

bool art::raw_iterator::update(int64_t ttl, bool volat) {
    return update([&](const art::leaf *l) -> node_ptr {
        auto opts = l->options();
        opts.set_volatile(volat);
        opts.set_expiry(ttl);
        return t->make_leaf(l->get_key(), l->raw_value(), opts);
    });
}

bool art::raw_iterator::update(int64_t ttl) {
    return update([&](const art::leaf *l) -> node_ptr {
        auto opts = l->options();
        opts.set_expiry(ttl);
        return t->make_leaf(l->get_key(), l->raw_value(), opts);
    });
}

bool art::raw_iterator::update(value_type value, int64_t ttl, bool volat) {
    return update([&](const art::leaf *l) -> node_ptr {
        return t->make_leaf(l->get_key(), value, ttl, volat, false);
    });
}

bool art::raw_iterator::update(value_type value) {
    return update([&](const art::leaf *l) -> node_ptr {
        return t->make_leaf(l->get_key(), value, l->expiry_ms(), l->is_volatile(), false);
    });
}
#endif
static art::trace_element first(const art::trace_element &el) {
    if (el.parent.is_leaf) return {};
    if (el.parent.null()) return {};
    auto fst = el.parent->first_index();
    return {el.parent, el.parent->get_child(fst.first), fst.first, fst.second};
}

static art::trace_element next(const art::trace_element &el) {
    if (el.parent.is_leaf) return {};
    if (el.parent.null()) return {};
    return el.parent->next(el);
}
#ifdef __UNUSED_FUNCTION__
static art::trace_element previous (const art::trace_element& el)
{
    if (el.parent.is_leaf) return {};
    if (el.parent.null()) return {};
    return el.parent->previous(el);
}
#endif
static int64_t descendants(const art::trace_element &t) {
    if (t.child.null()) return 0;
    if (t.child.is_leaf) {
        return 1;
    }
    return t.child->data().descendants;
}
#ifdef __UNUSED_FUNCTION__
static art::trace_element last(const art::trace_element& el)
{
    auto li = el.parent->last_index();
    return {el.parent,el.parent->get_child(li),li};
}
#endif
static int64_t total(const art::trace_element &start, const art::trace_element &end) {
    int64_t r = 0;
    if (start.parent.null()) return 0;
    art::trace_element i = start, e = {};
    while (i != e && i != end) {
        r += descendants(i);
        i = next(i);
    };
    return r;
}

static int64_t indexed_distance(const art::trace_list &a, const art::trace_list &b) {
    if (b.empty() || a.empty()) return 0;
    if (b.back() == a.back()) return 0;
    int64_t r = descendants(a.back());
    size_t depth = std::min(a.size(), b.size());
    for (size_t i = 0; i < depth; ++i) {
        if (a[i] == b[i]) {
            continue; // there's nothing between them
        }

        if (a[i].parent == b[i].parent) {
            r += total(next(a[i]), b[i]);
        } else {
            r += total(next(a[i]), {});
            r += total(first(b[i]), b[i]);
        }
    }

    for (size_t i = depth; i < a.size(); ++i) {
        r += total(next(a[i]), {});
    }

    for (size_t i = depth; i < b.size(); ++i) {
        r += total(first(b[i]), b[i]);
    }
    return r;
}

// computes distance while incrementing a trace list as efficiently as it can
int64_t art::fast_distance(const trace_list &ia, const trace_list &b) {
    if (ia.empty()) return 0;
    if (b.empty()) return 0;
    if (ia[0].parent != b[0].parent) return 0;
    return indexed_distance(ia, b);
}

int64_t art::raw_iterator::distance(const iterator &other) const {
    if (!ok() || !other.ok()) return 0;
    iterator a = *this;
    const auto end_key = other.key();
    int64_t r = 0;
    while (a.ok() && a.key() <= end_key) {
        //log_encoded_key(a.key());
        ++r;
        auto kprev = a.key();
        a.next();
        if (a.ok() && a.key() < kprev) {
            abort_with("invalid key order");
        }
    }
    return r;
}

int64_t art::raw_iterator::distance(value_type other, bool traced) const {
    if (!ok()) return 0;
    iterator a = *this;
    int64_t r = 0;
    auto prev = a.key();
    while (a.ok() && a.key() <= other) {
        if (traced)
            log_encoded_key(a.key());
        if (a.key() < prev) {
            log_encoded_key(a.key());
            log_encoded_key(prev);
            abort_with("invalid key order");
        }
        prev = a.key();
        ++r;
        a.next();
    }
    return r;
}

int64_t art::raw_iterator::fast_distance(const iterator &other) const {
    return art::fast_distance(this->tl, other.tl);
}

/*
 * The trace is the path from the root to the current leaf. Everything to the right
 * of that path, level by level, is what comes after the current key. So: climb from
 * the leaf, and at each level add up the `descendants` of the siblings to the right
 * until one of them holds the key we want. Then go down into that sibling the same
 * way, picking at each node the child whose count covers what is left. The trace
 * built on the way down is an ordinary one, so next() and previous() work after it.
 */
int64_t art::raw_iterator::skip(int64_t n) {
    if (n <= 0 || !ok())
        return 0;
    // a tree of one key keeps its leaf as the root and has no trace to climb.
    // There is nothing after it
    if (tl.empty()) {
        c = nullptr;
        return 0;
    }
    int64_t left = n;   // keys still to move past, counting the one we land on
    size_t level = tl.size();
    while (level > 0) {
        // ::next, the file's sibling step - a bare next() here is the member
        trace_element s = ::next(tl[level - 1]);
        while (s.valid()) {
            int64_t d = descendants(s);
            if (left > d) {
                left -= d;
                s = ::next(s);
                continue;
            }
            tl.resize(level - 1);
            tl.push_back(s);
            const size_t s_depth = tl.size();
            int64_t idx = left - 1;  // position inside s, from 0
            while (!s.child.is_leaf) {
                trace_element u = first_child_off(s.child);
                while (u.valid()) {
                    int64_t du = descendants(u);
                    if (idx < du)
                        break;
                    idx -= du;
                    u = ::next(u);
                }
                if (!u.valid()) {
                    // the counts said the key was in here and it isn't. Don't guess:
                    // go to the first key under s and walk the rest of the way
                    barch::err({"iterator skip: node counts disagree with the tree"});
                    tl.resize(s_depth);
                    extend_trace_min(t->get_root(), tl);
                    c = last_node(tl);
                    int64_t moved = n - left + 1;
                    for (int64_t i = 0; i < left - 1; ++i) {
                        if (!next())
                            return moved;
                        ++moved;
                    }
                    return n;
                }
                tl.push_back(u);
                s = u;
            }
            c = s.child;
            return n;
        }
        --level;
    }
    tl.clear();
    c = nullptr;
    return n - left;
}

void art::raw_iterator::log_trace() const {
    size_t ctr = 0;
    barch::log({"=======-iterator trace-========"});
    barch::log({"  tree size: ", this->t->get_tree_size()});
    log_encoded_key(key());
    for (auto &el: tl) {
        auto tp = el.parent->type();
        auto checked = el.parent->check_data();
        barch::log({++ctr, "address:", el.parent.logical.address(), "type:", el.parent->data().type, "child index:",
                el.child_ix, el.k, tp, checked});
    }
    barch::log({"=====-end iterator trace-======"});
}

/**
 * Returns the minimum valued leaf
 */
art::node_ptr art::minimum(const art::tree *t) {
    ++statistics::min_ops;
    try {
        auto l = inner_minimum(t->root);
        if (l.null()) return nullptr;
        return l;
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return nullptr;
}

/**
 * Returns the maximum valued leaf
 */
art::node_ptr art::maximum(const art::tree *t) {
    ++statistics::max_ops;
    try {
        auto l = inner_maximum(t->root);
        if (l.null()) return nullptr;
        return l;
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return nullptr;
}

static unsigned longest_common_prefix(const art::leaf *l1, const art::leaf *l2, int depth) {
    const unsigned min_len = std::min<unsigned>(l1->key_len(), l2->key_len());
    if (depth < 0 || (unsigned) depth >= min_len)
        return 0;
    const unsigned char *k1 = l1->key() + depth;
    const unsigned char *k2 = l2->key() + depth;
    const unsigned max_cmp = min_len - (unsigned) depth;
    unsigned idx = 0;
    for (; idx < max_cmp; idx++) {
        if (k1[idx] != k2[idx])
            return idx;
    }
    return idx;
}


/**
 * Calculates the index at which the prefixes mismatch directly over encoded_data.
 */
static int direct_prefix_mismatch(const art::tree *t, uint64_t addr, const art::node_data *d,
                                  art::value_type key, unsigned depth) {
    if (depth >= key.length())
        return 0;
    const unsigned plen = d->prefix_len();
    const unsigned kd = key.length() - depth;
    const unsigned max_cmp = std::min<unsigned>(std::min<unsigned>(art::max_prefix_llength, plen), kd);
    unsigned idx = 0;
    for (; idx < max_cmp; idx++) {
        if (d->partial[idx] != key.bytes[depth + idx])
            return (int) idx;
    }
    if (plen > art::max_prefix_llength) {
        const uint64_t leaf_addr = direct_minimum_addr(t, addr, false);
        if (!leaf_addr)
            return (int) idx;
        const auto *l = t->get_leaves().read<art::leaf>(logical_address{leaf_addr, const_cast<art::tree *>(t)});
        const unsigned min_len = std::min<unsigned>(l->key_len(), key.length());
        if (depth >= min_len)
            return (int) idx;
        const unsigned char *lk = l->key();
        const unsigned full_cmp = std::min<unsigned>(plen, min_len - depth);
        for (; idx < full_cmp; idx++) {
            if (lk[depth + idx] != key.bytes[depth + idx])
                return (int) idx;
        }
    }
    return (int) idx;
}

template<typename PtrT>
static inline uint64_t direct_alloc_node4_typed(art::tree *t, uint64_t l1_addr, uint8_t k1,
                                                uint64_t l2_addr, uint8_t k2,
                                                unsigned lcp, const uint8_t *prefix_src) {
    using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
    logical_address naddr{t};
    auto *ed = reinterpret_cast<ED *>(t->get_nodes().new_address(naddr, sizeof(ED)));
    ed->type = art::node_4;
    ed->pointer_size = sizeof(PtrT);
    ed->occupants = 2;
    ed->descendants = 2;
    ed->set_prefix_len(lcp);
    if (lcp) {
        std::memcpy(ed->partial, prefix_src, std::min<unsigned>(art::max_prefix_llength, lcp));
    }
    if (k1 <= k2) {
        ed->keys[0] = k1; ed->types[0] = leaf_type; ed->children.data[0] = static_cast<PtrT>(l1_addr);
        ed->keys[1] = k2; ed->types[1] = leaf_type; ed->children.data[1] = static_cast<PtrT>(l2_addr);
    } else {
        ed->keys[0] = k2; ed->types[0] = leaf_type; ed->children.data[0] = static_cast<PtrT>(l2_addr);
        ed->keys[1] = k1; ed->types[1] = leaf_type; ed->children.data[1] = static_cast<PtrT>(l1_addr);
    }
    ++statistics::n4_nodes;
    ++t->owned.n4;
    return naddr.address();
}

static inline uint64_t direct_alloc_node4_two_leaves(art::tree *t, uint64_t l1_addr, uint8_t k1,
                                                     uint64_t l2_addr, uint8_t k2,
                                                     unsigned lcp, const uint8_t *prefix_src) {
    constexpr uint64_t max32 = static_cast<uint64_t>(std::numeric_limits<int32_t>::max());
    if (l1_addr < max32 && l2_addr < max32) {
        return direct_alloc_node4_typed<int32_t>(t, l1_addr, k1, l2_addr, k2, lcp, prefix_src);
    }
    return direct_alloc_node4_typed<uintptr_t>(t, l1_addr, k1, l2_addr, k2, lcp, prefix_src);
}

template<typename PtrT>
static inline bool direct_try_add_leaf_typed(art::tree *t, uint8_t *raw, uint8_t type,
                                             uint8_t c, uint64_t leaf_addr) {
    switch (type) {
        case art::node_4: {
            using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            const unsigned occ = ed->occupants;
            if (occ >= 4) return false;
            unsigned idx = 0;
            while (idx < occ && ed->keys[idx] < c) ++idx;
            if (idx < occ) {
                std::memmove(ed->keys + idx + 1, ed->keys + idx, occ - idx);
                std::memmove(ed->types + idx + 1, ed->types + idx, occ - idx);
                std::memmove(ed->children.data + idx + 1, ed->children.data + idx, (occ - idx) * sizeof(PtrT));
            }
            ed->keys[idx] = c;
            ed->types[idx] = leaf_type;
            ed->children.data[idx] = static_cast<PtrT>(leaf_addr);
            ++ed->occupants;
            ++ed->descendants;
            return true;
        }
        case art::node_16: {
            using ED = typename art::encoded_node_content<16, 16, art::node_16, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            const unsigned occ = ed->occupants;
            if (occ >= 16) return false;
            unsigned idx = 0;
            while (idx < occ && ed->keys[idx] < c) ++idx;
            if (idx < occ) {
                std::memmove(ed->keys + idx + 1, ed->keys + idx, occ - idx);
                std::memmove(ed->types + idx + 1, ed->types + idx, occ - idx);
                std::memmove(ed->children.data + idx + 1, ed->children.data + idx, (occ - idx) * sizeof(PtrT));
            }
            ed->keys[idx] = c;
            ed->types[idx] = leaf_type;
            ed->children.data[idx] = static_cast<PtrT>(leaf_addr);
            ++ed->occupants;
            ++ed->descendants;
            return true;
        }
        case art::node_48: {
            using ED = typename art::encoded_node_content<48, 256, art::node_48, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            if (ed->occupants >= 48) return false;
            const unsigned pos = static_cast<unsigned>(simd::first_byte_eq(ed->types, 48, 0));
            if (pos >= 48) return false;
            ed->keys[c] = static_cast<uint8_t>(pos + 1);
            ed->types[pos] = leaf_type;
            ed->children.data[pos] = static_cast<PtrT>(leaf_addr);
            ++ed->occupants;
            ++ed->descendants;
            return true;
        }
        case art::node_256: {
            using ED = typename art::encoded_node_content<256, 0, art::node_256, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            ed->types[c] = leaf_type;
            ed->children.data[c] = static_cast<PtrT>(leaf_addr);
            ++ed->occupants;
            ++ed->descendants;
            ++statistics::node256_occupants;
            ++t->owned.occupants;
            return true;
        }
        default:
            abort_with("invalid node type");
    }
}

static inline bool direct_try_add_leaf(art::tree *t, uint64_t node_addr, uint8_t c, uint64_t leaf_addr) {
    auto *raw = t->get_nodes().modify<uint8_t>(logical_address{node_addr, t});
    auto *d = reinterpret_cast<art::node_data *>(raw);
    if (d->pointer_size == 4) {
        if (leaf_addr >= static_cast<uint64_t>(std::numeric_limits<int32_t>::max()))
            return false;
        return direct_try_add_leaf_typed<int32_t>(t, raw, d->type, c, leaf_addr);
    }
    if (d->pointer_size == 8) {
        return direct_try_add_leaf_typed<uintptr_t>(t, raw, d->type, c, leaf_addr);
    }
    abort_with("invalid pointer size");
}

template<typename PtrT>
static inline void direct_set_child_typed(uint8_t *raw, uint8_t type, unsigned pos,
                                          uint64_t child_addr, bool child_is_leaf, int64_t desc_delta) {
    switch (type) {
        case art::node_4: {
            using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            ed->children.data[pos] = static_cast<PtrT>(child_addr);
            ed->types[pos] = child_is_leaf ? leaf_type : non_leaf_type;
            if (desc_delta) ed->descendants += desc_delta;
            return;
        }
        case art::node_16: {
            using ED = typename art::encoded_node_content<16, 16, art::node_16, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            ed->children.data[pos] = static_cast<PtrT>(child_addr);
            ed->types[pos] = child_is_leaf ? leaf_type : non_leaf_type;
            if (desc_delta) ed->descendants += desc_delta;
            return;
        }
        case art::node_48: {
            using ED = typename art::encoded_node_content<48, 256, art::node_48, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            ed->children.data[pos] = static_cast<PtrT>(child_addr);
            ed->types[pos] = child_is_leaf ? leaf_type : non_leaf_type;
            if (desc_delta) ed->descendants += desc_delta;
            return;
        }
        case art::node_256: {
            using ED = typename art::encoded_node_content<256, 0, art::node_256, PtrT>::encoded_data;
            auto *ed = reinterpret_cast<ED *>(raw);
            ed->children.data[pos] = static_cast<PtrT>(child_addr);
            ed->types[pos] = child_is_leaf ? leaf_type : non_leaf_type;
            if (desc_delta) ed->descendants += desc_delta;
            return;
        }
        default:
            abort_with("invalid node type");
    }
}

static inline bool direct_try_set_child(art::tree *t, uint64_t parent_addr, unsigned pos,
                                        uint64_t child_addr, bool child_is_leaf, int64_t desc_delta) {
    auto *raw = t->get_nodes().modify<uint8_t>(logical_address{parent_addr, t});
    auto *d = reinterpret_cast<art::node_data *>(raw);
    if (d->pointer_size == 4) {
        if (child_addr >= static_cast<uint64_t>(std::numeric_limits<int32_t>::max()))
            return false;
        direct_set_child_typed<int32_t>(raw, d->type, pos, child_addr, child_is_leaf, desc_delta);
        return true;
    }
    if (d->pointer_size == 8) {
        direct_set_child_typed<uintptr_t>(raw, d->type, pos, child_addr, child_is_leaf, desc_delta);
        return true;
    }
    abort_with("invalid pointer size");
}

/**
 * determines if the currently allocated leaf can be overwritten directly or needs to
 * be reallocated
 * @param dl leaf to be replaced
 * @param value new value to change
 * @param options expiry info
 * @return true if the value.size is the same as current leaf and no expiry is set
 */
bool art::is_leaf_direct_replacement(const art::leaf* dl, art::value_type value, const art::key_options &options) {
    const bool want_expiry = (options.is_keep_ttl() && !dl->is_tomb())
        ? (dl->expiry_ms() > 0)
        : (options.get_expiry() > 0);
    return dl->val_len() == value.size && !dl->expired() && want_expiry == dl->is_expiry();
}

/**
 * handles replacement and sets last_leaf_added to the leaf that was changed
 * @param t the tree
 * @param options contains expiry and volatility info
 * @param n the current leaf
 * @param ref outgoing new leaf (for the root leaf base case)
 * @param key key
 * @param value value
 * @param old indicates
 * @param replace option to replace leaf
 * @param fc function called when replacement happens
 * @return null or the old value that has to be removed
 */

static art::node_ptr handle_leaf_replacement(
    art::tree *t,
    const art::key_options &options,
    art::node_ptr n,
    art::node_ptr &ref,
    art::value_type key,
    art::value_type value,
    int replace,
    const art::NodeResult &fc
    ) {
    if (replace) {
        // call back indicates actual replacement
        fc(n);
        // a replacement is not a read - see node_ptr::modify_leaf
        art::leaf *dl = n.modify_leaf();
        if (art::is_leaf_direct_replacement(dl,value,options))
        {
            t->replace_leaf_in_place(dl, value, options);
            t->last_leaf_added = n; // tje
        }
        else
        {
            // resolve KEEPTTL and allocate before clearing dl's tomb flag so OOM
            // leaves the old tomb intact - TODO 1172, 1173
            const auto resolved = art::resolved_replace_options(dl, options);
            ref = t->tree_make_leaf(key, value,
                resolved.get_expiry(),
                resolved.is_volatile(),
                resolved.is_compressed());
            // re-resolve n after tree_make_leaf: arena growth may mremap dl - TODO 1173
            t->erase_tomb(n.modify_leaf());
            t->last_leaf_added = ref;
            ++statistics::leaf_nodes_replaced;
            return n; // the old val (n) will be removed by caller
        }
    }else {
        t->last_leaf_added = n;
    }
    return nullptr;
}

static art::node_ptr iterative_insert(
    art::tree *t,
    const art::key_options &options,
    art::value_type key,
    art::value_type value,
    int replace,
    int &old_val,
    const art::NodeResult &fc) {
    // Pure POD frame: zero stack initialization on entry (unlike node_ptr arrays).
    struct frame {
        logical_address::AddressIntType addr;
        unsigned pos;
    };
    frame fixed_frames[256];
    std::vector<frame> dyn_frames;
    size_t depth_frames = 0;
    auto push_frame = [&](logical_address::AddressIntType addr, unsigned pos) {
        if (depth_frames < 256) [[likely]] {
            fixed_frames[depth_frames++] = {addr, pos};
        } else {
            if (dyn_frames.empty())
                dyn_frames.assign(fixed_frames, fixed_frames + 256);
            dyn_frames.push_back({addr, pos});
            ++depth_frames;
        }
    };
    auto frame_at = [&](size_t i) -> frame& {
        return dyn_frames.empty() ? fixed_frames[i] : dyn_frames[i];
    };

    uint64_t addr = t->root.null() ? 0 : t->root.logical.address();
    bool is_lf = t->root.is_leaf;
    uint64_t new_sub_addr = 0;
    bool new_sub_is_leaf = false;
    bool sub_changed = false;
    art::node_ptr replaced_old{};
    int depth = 0;
    const auto &nodes = t->get_nodes();
    const auto &leaves = t->get_leaves();

    for (;;) {
        if (!addr) {
            art::node_ptr l = t->tree_make_leaf(key, value, options);
            t->last_leaf_added = l;
            new_sub_addr = l.logical.address();
            new_sub_is_leaf = true;
            sub_changed = true;
            break;
        }
        if (is_lf) {
            const art::leaf *l = leaves.read<art::leaf>(logical_address{addr, t});
            if (l->get_key() == key) {
                old_val = 1;
                art::node_ptr n = logical_address{addr, t};
                art::node_ptr ref = n;
                replaced_old = handle_leaf_replacement(t, options, n, ref, key, value, replace, fc);
                if (ref != n) {
                    new_sub_addr = ref.logical.address();
                    new_sub_is_leaf = ref.is_leaf;
                    sub_changed = true;
                }
                break;
            }
            art::node_ptr l2 = t->tree_make_leaf(key, value, options);
            // Re-resolve l1 after tree_make_leaf: arena growth may mremap - TODO 1173.
            // Free l2 if node allocation throws before linking - TODO 1196.
            const uint64_t l2_addr = l2.logical.address();
            uint64_t n4_addr = 0;
            try {
                const art::leaf *l1p = leaves.read<art::leaf>(logical_address{addr, t});
                const art::leaf *l2p = leaves.read<art::leaf>(logical_address{l2_addr, t});
                const unsigned longest_prefix = longest_common_prefix(l1p, l2p, depth);
                const uint8_t k1 = l1p->key()[depth + longest_prefix];
                const uint8_t k2 = l2p->key()[depth + longest_prefix];
                n4_addr = direct_alloc_node4_two_leaves(
                    t, addr, k1, l2_addr, k2, longest_prefix, key.bytes + depth);
            } catch (...) {
                art::free_leaf_node(l2);
                t->last_leaf_added = nullptr;
                throw;
            }
            t->last_leaf_added = l2;
            new_sub_addr = n4_addr;
            new_sub_is_leaf = false;
            sub_changed = true;
            break;
        }

        const auto *raw = nodes.read<uint8_t>(logical_address{addr, t});
        const auto *d = reinterpret_cast<const art::node_data *>(raw);
        const unsigned plen = d->prefix_len();
        if (plen) {
            const int prefix_diff = direct_prefix_mismatch(t, addr, d, key, (unsigned) depth);
            if ((uint32_t) prefix_diff < plen) {
                art::node_ptr n = art::resolve_read_node(logical_address{addr, t});
                art::node_ptr new_leaf = make_leaf(*t, key, value, options);
                // free new_leaf if alloc_node_ptr throws before linking - TODO 1196
                art::node_ptr ref{};
                try {
                    ref = t->alloc_node_ptr(initial_node_ptr_size, art::initial_node, {n, new_leaf});
                } catch (...) {
                    art::free_leaf_node(new_leaf);
                    t->last_leaf_added = nullptr;
                    throw;
                }
                t->last_leaf_added = new_leaf;
                // Do not hold references to n->data() across add_child(), which can remap the arena - TODO 1282.
                uint8_t old_partial[art::max_prefix_llength]{};
                unsigned old_plen = 0;
                {
                    const auto &ndat = n->data();
                    old_plen = ndat.prefix_len();
                    memcpy(old_partial, ndat.partial, art::max_prefix_llength);
                }
                {
                    auto &rdat = ref.modify()->data();
                    rdat.set_prefix_len(prefix_diff);
                    memcpy(rdat.partial, old_partial,
                           std::min<int>(art::max_prefix_llength, prefix_diff));
                }
                const unsigned new_plen = old_plen - (prefix_diff + 1);
                if (old_plen <= art::max_prefix_llength) {
                    const auto ck = old_partial[prefix_diff];
                    ref.modify()->add_child(ck, ref, n); // descendants of n added to ref
                    auto &modn = n.modify()->data();
                    modn.set_prefix_len(new_plen);
                    memmove(modn.partial, old_partial + prefix_diff + 1,
                            std::min<unsigned>(art::max_prefix_llength, new_plen));
                } else {
                    const auto *l = inner_minimum(n).const_leaf();
                    const auto ck = l->get_key()[depth + prefix_diff];
                    uint8_t next_partial[art::max_prefix_llength]{};
                    const unsigned copy_len = std::min<unsigned>(art::max_prefix_llength, new_plen);
                    memcpy(next_partial, l->key() + depth + prefix_diff + 1, copy_len);
                    ref.modify()->add_child(ck, ref, n);
                    auto &modn = n.modify()->data();
                    modn.set_prefix_len(new_plen);
                    memcpy(modn.partial, next_partial, copy_len);
                }
                ref.modify()->add_child(key[depth + prefix_diff], ref, new_leaf);
                ++ref.modify()->data().descendants; // new_leaf
                new_sub_addr = ref.logical.address();
                new_sub_is_leaf = false;
                sub_changed = true;
                break;
            }
            depth += (int) plen;
        }

        const uint8_t c = key[depth];
        unsigned pos = 0;
        uint64_t next_addr = 0;
        bool next_is_lf = false;
        bool found = false;
        if (d->pointer_size == 4) {
            found = direct_step_by_type<int32_t>(raw, d->type, c, (unsigned) depth, next_addr, next_is_lf, &pos);
        } else if (d->pointer_size == 8) {
            found = direct_step_by_type<uintptr_t>(raw, d->type, c, (unsigned) depth, next_addr, next_is_lf, &pos);
        } else {
            abort_with("invalid pointer size");
        }
        if (found) {
            push_frame(addr, pos);
            addr = next_addr;
            is_lf = next_is_lf;
            ++depth;
            continue;
        }

        art::node_ptr l = t->tree_make_leaf(key, value, options);
        try {
            if (direct_try_add_leaf(t, addr, c, l.logical.address())) {
                t->last_leaf_added = l;
                break;
            }
            // Fallback for node growth (4->16->48->256) or 4->8 pointer expansion.
            art::node_ptr n = art::resolve_read_node(logical_address{addr, t});
            art::node_ptr ref = n;
            n.modify()->add_child(c, ref, l);
            t->last_leaf_added = l;
            ++ref.modify()->data().descendants;
            if (ref != n) {
                new_sub_addr = ref.logical.address();
                new_sub_is_leaf = ref.is_leaf;
                sub_changed = true;
            }
        } catch (...) {
            // free l if CoW or node growth threw before linking - TODO 1196
            art::free_leaf_node(l);
            t->last_leaf_added = nullptr;
            throw;
        }
        break;
    }

    const bool added = (old_val == 0);
    for (size_t i = depth_frames; i > 0; --i) {
        auto &f = frame_at(i - 1);
        if (!sub_changed) {
            if (added) {
                ++t->get_nodes().modify<art::node_data>(logical_address{f.addr, t})->descendants;
                continue;
            }
            break;
        }
        if (direct_try_set_child(t, f.addr, f.pos, new_sub_addr, new_sub_is_leaf, added ? 1 : 0)) {
            sub_changed = false;
            continue;
        }
        art::node_ptr orig = art::resolve_read_node(logical_address{f.addr, t});
        art::node_ptr new_sub = new_sub_is_leaf
            ? art::node_ptr{logical_address{new_sub_addr, t}}
            : art::resolve_read_node(logical_address{new_sub_addr, t});
        art::node_ptr cur = orig;
        auto *cm = cur.modify();
        if (!cm->ok_children({new_sub})) {
            art::node_ptr ref = cur;
            cur = cm->expand_pointers(ref, {new_sub});
            cm = cur.modify();
        }
        cm->set_child(f.pos, new_sub);
        if (added)
            ++cm->data().descendants;
        if (cur != orig) {
            new_sub_addr = cur.logical.address();
            new_sub_is_leaf = cur.is_leaf;
        } else {
            sub_changed = false;
        }
    }
    if (sub_changed) {
        t->root = new_sub_is_leaf
            ? art::node_ptr{logical_address{new_sub_addr, t}}
            : art::resolve_read_node(logical_address{new_sub_addr, t});
    }
    return replaced_old;
}

/**
 * inserts a new value into the art tree
 * @arg t the tree
 * @arg key the key
 * @arg value opaque value.
 * @arg fc os the callback when node is replaced
 * @return true if the item was inserted or replaced
 * throws on not enough memory or a value that does not fit
 */
bool art::insert
( art::tree *t
 , const art::key_options &options
 , art::value_type key
 , art::value_type value
 , bool replace
 , const art::NodeResult &fc) {
        int old_val = 0;
        if (key.size + value.size > maximum_allocation_size) {
            throw_exception<std::runtime_error>("value too large");
        }
        art::require_terminated_key(key);

        art::node_ptr old = iterative_insert(t, options, key, value, replace ? 1 : 0, old_val, fc);

        if (!old_val) {
            t->size.store(t->size.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
            ++statistics::insert_ops;
            ++statistics::new_keys_added;

        } else {
            ++statistics::set_ops;
            ++statistics::keys_replaced;
        }
        if (!old.null()) {
            if (!old.is_leaf) {
                abort_with("not a leaf");
            }
            free_leaf_node(old);
        }
        return true;
}

bool art::insert(art::tree *t, const art::key_options &options, art::value_type key, art::value_type value,
                const art::NodeResult &fc) {
    return insert(t, options, key, value, true, fc);
}

/**
 * inserts a new value into the art tree (no replace)
 * @arg t the tree
 * @arg key the key
 * @arg key_len the length of the key
 * @arg value opaque value.
 * @return null if the item was newly inserted, otherwise
 * the old value pointer is returned.
 */
void art::insert_no_replace(art::tree *t, const art::key_options &options, art::value_type key, art::value_type value,
                           const art::NodeResult &fc) {
    ++statistics::insert_ops;
    if (key.size + value.size > maximum_allocation_size) {
        throw_exception<std::runtime_error>("value too large");
    }
    art::require_terminated_key(key);
    int old_val = 0;
    art::node_ptr r = iterative_insert(t, options, key, value, 0, old_val, fc);
    if (r.null() && !old_val) {
        t->size.store(t->size.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
}


enum class direct_remove_status { done, collapsed, fallback };

template<typename PtrT>
static inline direct_remove_status direct_try_remove_child_typed(
    art::tree *t, uint64_t node_addr, uint8_t type, unsigned pos, uint8_t c,
    uint64_t &new_sub_addr, bool &new_sub_is_leaf) {
    auto &nodes = t->get_nodes();
    switch (type) {
        case art::node_4: {
            using ED = typename art::encoded_node_content<4, 4, art::node_4, PtrT>::encoded_data;
            const auto *ced = reinterpret_cast<const ED *>(nodes.read<uint8_t>(logical_address{node_addr, t}));
            const unsigned occ = ced->occupants;
            if (occ == 2) {
                const unsigned surv = (pos == 0) ? 1u : 0u;
                const uint64_t surv_addr = static_cast<uint64_t>(ced->children.data[surv]);
                const bool surv_is_lf = (ced->types[surv] == leaf_type);
                const unsigned p_len = ced->prefix_len();
                const uint8_t p_key = ced->keys[surv];
                uint8_t p_partial[art::max_prefix_llength];
                std::memcpy(p_partial, ced->partial, art::max_prefix_llength);
                if (!surv_is_lf) {
                    auto *child_d = nodes.modify<art::node_data>(logical_address{surv_addr, t});
                    uint8_t merged[art::max_prefix_llength]{};
                    unsigned prefix = p_len;
                    std::memcpy(merged, p_partial, std::min<unsigned>(prefix, art::max_prefix_llength));
                    if (prefix < art::max_prefix_llength) {
                        merged[prefix] = p_key;
                        ++prefix;
                    }
                    if (prefix < art::max_prefix_llength) {
                        const unsigned sub_prefix = std::min<unsigned>(
                            child_d->prefix_len(), art::max_prefix_llength - prefix);
                        std::memcpy(merged + prefix, child_d->partial, sub_prefix);
                        prefix += sub_prefix;
                    }
                    std::memcpy(child_d->partial, merged, std::min<unsigned>(prefix, art::max_prefix_llength));
                    child_d->set_prefix_len(child_d->prefix_len() + p_len + 1);
                }
                --statistics::n4_nodes;
                --t->owned.n4;
                nodes.free(logical_address{node_addr, t}, sizeof(ED));
                new_sub_addr = surv_addr;
                new_sub_is_leaf = surv_is_lf;
                return direct_remove_status::collapsed;
            }
            if (occ <= 2) return direct_remove_status::fallback;
            auto *ed = reinterpret_cast<ED *>(nodes.modify<uint8_t>(logical_address{node_addr, t}));
            const unsigned tail = occ - 1;
            if (pos < tail) {
                std::memmove(ed->keys + pos, ed->keys + pos + 1, tail - pos);
                std::memmove(ed->types + pos, ed->types + pos + 1, tail - pos);
                std::memmove(ed->children.data + pos, ed->children.data + pos + 1, (tail - pos) * sizeof(PtrT));
            }
            ed->keys[tail] = 0;
            ed->types[tail] = 0;
            ed->children.data[tail] = 0;
            --ed->occupants;
            --ed->descendants;
            return direct_remove_status::done;
        }
        case art::node_16: {
            using ED = typename art::encoded_node_content<16, 16, art::node_16, PtrT>::encoded_data;
            const auto *ced = reinterpret_cast<const ED *>(nodes.read<uint8_t>(logical_address{node_addr, t}));
            const unsigned occ = ced->occupants;
            if (occ <= 4) return direct_remove_status::fallback;
            auto *ed = reinterpret_cast<ED *>(nodes.modify<uint8_t>(logical_address{node_addr, t}));
            const unsigned tail = occ - 1;
            if (pos < tail) {
                std::memmove(ed->keys + pos, ed->keys + pos + 1, tail - pos);
                std::memmove(ed->types + pos, ed->types + pos + 1, tail - pos);
                std::memmove(ed->children.data + pos, ed->children.data + pos + 1, (tail - pos) * sizeof(PtrT));
            }
            ed->keys[tail] = 0;
            ed->types[tail] = 0;
            ed->children.data[tail] = 0;
            --ed->occupants;
            --ed->descendants;
            return direct_remove_status::done;
        }
        case art::node_48: {
            using ED = typename art::encoded_node_content<48, 256, art::node_48, PtrT>::encoded_data;
            const auto *ced = reinterpret_cast<const ED *>(nodes.read<uint8_t>(logical_address{node_addr, t}));
            if (ced->occupants <= 13) return direct_remove_status::fallback;
            auto *ed = reinterpret_cast<ED *>(nodes.modify<uint8_t>(logical_address{node_addr, t}));
            ed->keys[c] = 0;
            ed->children.data[pos] = 0;
            ed->types[pos] = 0;
            --ed->occupants;
            --ed->descendants;
            return direct_remove_status::done;
        }
        case art::node_256: {
            using ED = typename art::encoded_node_content<256, 0, art::node_256, PtrT>::encoded_data;
            const auto *ced = reinterpret_cast<const ED *>(nodes.read<uint8_t>(logical_address{node_addr, t}));
            if (ced->occupants <= 38) return direct_remove_status::fallback;
            auto *ed = reinterpret_cast<ED *>(nodes.modify<uint8_t>(logical_address{node_addr, t}));
            ed->children.data[c] = 0;
            ed->types[c] = 0;
            --ed->occupants;
            --ed->descendants;
            --statistics::node256_occupants;
            --t->owned.occupants;
            return direct_remove_status::done;
        }
        default:
            abort_with("invalid node type");
    }
}

static inline direct_remove_status direct_try_remove_child(
    art::tree *t, uint64_t node_addr, unsigned pos, uint8_t c,
    uint64_t &new_sub_addr, bool &new_sub_is_leaf) {
    const auto *d = t->get_nodes().read<art::node_data>(logical_address{node_addr, t});
    if (d->pointer_size == 4) {
        return direct_try_remove_child_typed<int32_t>(t, node_addr, d->type, pos, c, new_sub_addr, new_sub_is_leaf);
    }
    if (d->pointer_size == 8) {
        return direct_try_remove_child_typed<uintptr_t>(t, node_addr, d->type, pos, c, new_sub_addr, new_sub_is_leaf);
    }
    abort_with("invalid pointer size");
}

// Direct iterative delete over encoded_data without node_ptr proxies or
// t->trace allocations - TODO 1280.
static uint64_t iterative_delete(art::tree *t, art::value_type key) {
    if (!t || t->root.null())
        return 0;
    const auto &nodes = t->get_nodes();
    const auto &leaves = t->get_leaves();
    const unsigned klen = key.length();

    uint64_t addr = t->root.logical.address();
    if (t->root.is_leaf) {
        const auto *lf = leaves.read<art::leaf>(logical_address{addr, t});
        const unsigned lkl = lf->key_len();
        if (lkl == klen && (lkl == 0 || std::memcmp(lf->key(), key.bytes, lkl) == 0)) {
            t->root = nullptr;
            return addr;
        }
        return 0;
    }

    struct frame {
        logical_address::AddressIntType addr;
        unsigned pos;
    };
    frame fixed_frames[256];
    std::vector<frame> dyn_frames;
    size_t depth_frames = 0;
    auto push_frame = [&](logical_address::AddressIntType faddr, unsigned fpos) {
        if (depth_frames < 256) [[likely]] {
            fixed_frames[depth_frames++] = {faddr, fpos};
        } else {
            if (dyn_frames.empty())
                dyn_frames.assign(fixed_frames, fixed_frames + 256);
            dyn_frames.push_back({faddr, fpos});
            ++depth_frames;
        }
    };
    auto frame_at = [&](size_t i) -> frame & {
        return dyn_frames.empty() ? fixed_frames[i] : dyn_frames[i];
    };

    unsigned depth = 0;
    for (;;) {
        if (depth >= key.size)
            return 0;
        const auto *raw = nodes.read<uint8_t>(logical_address{addr, t});
        const auto *d = reinterpret_cast<const art::node_data *>(raw);
        const unsigned plen = d->prefix_len();
        if (plen) {
            if (plen >= key.size - depth)
                return 0;
            const unsigned cmp = std::min<unsigned>(art::max_prefix_llength, plen);
            for (unsigned i = 0; i < cmp; ++i) {
                if (d->partial[i] != key.bytes[depth + i])
                    return 0;
            }
            depth += plen;
        }
        const uint8_t c = key.bytes[depth];
        unsigned pos = 0;
        uint64_t next_addr = 0;
        bool next_is_lf = false;
        bool found = false;
        if (d->pointer_size == 4) {
            found = direct_step_by_type<int32_t>(raw, d->type, c, depth, next_addr, next_is_lf, &pos);
        } else if (d->pointer_size == 8) {
            found = direct_step_by_type<uintptr_t>(raw, d->type, c, depth, next_addr, next_is_lf, &pos);
        } else {
            abort_with("invalid pointer size");
        }
        if (!found)
            return 0;
        if (!next_is_lf) {
            push_frame(addr, pos);
            addr = next_addr;
            ++depth;
            continue;
        }

        const auto *lf = leaves.read<art::leaf>(logical_address{next_addr, t});
        const unsigned lkl = lf->key_len();
        if (lkl != klen || (lkl != 0 && std::memcmp(lf->key(), key.bytes, lkl) != 0))
            return 0;

        uint64_t new_sub_addr = 0;
        bool new_sub_is_leaf = false;
        bool sub_changed = false;
        const auto st = direct_try_remove_child(t, addr, pos, c, new_sub_addr, new_sub_is_leaf);
        if (st == direct_remove_status::collapsed) {
            sub_changed = true;
        } else if (st == direct_remove_status::fallback) {
            art::node_ptr n = art::resolve_read_node(logical_address{addr, t});
            art::node_ptr ref = n;
            n.modify()->remove(ref, pos, c);
            if (!ref.null() && !ref.is_leaf) {
                --t->get_nodes().modify<art::node_data>(ref.logical)->descendants;
            }
            if (ref != n) {
                new_sub_addr = ref.null() ? 0 : ref.logical.address();
                new_sub_is_leaf = ref.is_leaf;
                sub_changed = true;
            }
        }

        for (size_t i = depth_frames; i > 0; --i) {
            auto &f = frame_at(i - 1);
            if (!sub_changed) {
                --t->get_nodes().modify<art::node_data>(logical_address{f.addr, t})->descendants;
                continue;
            }
            if (direct_try_set_child(t, f.addr, f.pos, new_sub_addr, new_sub_is_leaf, -1)) {
                sub_changed = false;
                continue;
            }
            art::node_ptr orig = art::resolve_read_node(logical_address{f.addr, t});
            art::node_ptr new_sub = new_sub_is_leaf
                ? art::node_ptr{logical_address{new_sub_addr, t}}
                : art::resolve_read_node(logical_address{new_sub_addr, t});
            art::node_ptr cur = orig;
            auto *cm = cur.modify();
            if (!cm->ok_children({new_sub})) {
                art::node_ptr ref = cur;
                cur = cm->expand_pointers(ref, {new_sub});
                cm = cur.modify();
            }
            cm->set_child(f.pos, new_sub);
            --cm->data().descendants;
            if (cur != orig) {
                new_sub_addr = cur.logical.address();
                new_sub_is_leaf = cur.is_leaf;
            } else {
                sub_changed = false;
            }
        }
        if (sub_changed) {
            if (!new_sub_addr) {
                t->root = nullptr;
            } else {
                t->root = new_sub_is_leaf
                    ? art::node_ptr{logical_address{new_sub_addr, t}}
                    : art::resolve_read_node(logical_address{new_sub_addr, t});
            }
        }
        return next_addr;
    }
}

/**
 * Deletes a value from the ART tree
 * @arg t The tree
 * @arg key The key
 * @arg key_len The length of the key
 * @return nullptr if the item was not found, otherwise
 * the value pointer is returned.
 */
void art::erase(art::tree *t, art::value_type key) {
    erase(t, key, [](const art::node_ptr & unused(n)) {
    });
}

void art::erase(art::tree *t, art::value_type key, const art::NodeResult &fc) {
    ++statistics::delete_ops;
    try {
        if (key.size > maximum_allocation_size) {
            throw_exception<std::runtime_error>("value too large");
        }
        const uint64_t leaf_addr = iterative_delete(t, key);
        if (leaf_addr) {
            art::node_ptr l = logical_address{leaf_addr, t};
            t->erase_tomb(l.l());
            t->size.fetch_sub(1, std::memory_order_relaxed);
            if (!l.const_leaf()->expired())
                fc(l);
            free_leaf_node(l);
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
}

// Recursively iterates over the tree
#if 0
static int recursive_iter(art::node_ptr n, art::CallBack cb, void *data) {
    // Handle base cases
    if (n.null()) return 0;
    if (n.is_leaf) {
        const art::leaf *l = n.const_leaf();
        ++statistics::iter_ops;
        return cb(data, l->get_key(), l->raw_value());
    }

    int idx, res;
    switch (n->type()) {
        case art::node_4:
            for (int i = 0; i < n->data().occupants; i++) {
                res = recursive_iter(n->get_child(i), cb, data);
                if (res) return res;
            }
            break;

        case art::node_16:
            for (int i = 0; i < n->data().occupants; i++) {
                res = recursive_iter(n->get_child(i), cb, data);
                if (res) return res;
            }
            break;

        case art::node_48:
            for (int i = 0; i < 256; i++) {
                idx = n->get_key(i);
                if (!idx) continue;

                res = recursive_iter(n->get_child(idx - 1), cb, data);
                if (res) return res;
            }
            break;

        case art::node_256:
            for (int i = 0; i < 256; i++) {
                if (!n->has_child(i)) continue;
                res = recursive_iter(n->get_child(i), cb, data);
                if (res) return res;
            }
            break;

        default:
            abort_with("unknown or invalid node type");
    }
    return 0;
}
#endif

/**
 * Iterates through the entries pairs in the map,
 * invoking a callback for each. The call back gets a
 * key, value for each and returns an integer stop value.
 * If the callback returns non-zero, then the iteration stops.
 * @arg t The tree to iterate over
 * @arg cb The callback function to invoke
 * @arg data Opaque handle passed to the callback
 * @return 0 on success, or the return of the callback.
 */
#if 0
int art::iter(art::tree *t, art::CallBack cb, void *data) {
    ++statistics::iter_start_ops;
    try {
        if (!t) {
            return -1;
        }
        return recursive_iter(t->root, cb, data);
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
        return -1;
    }
}

/**
 * Checks if a leaf prefix matches
 * @return 0 on success.
 */
static int leaf_prefix_compare(const art::leaf *n, art::value_type prefix) {
    // Fail if the key length is too short
    if (n->key_len() < (uint32_t) prefix.length()) return 1;

    // Compare the keys
    return memcmp(n->key(), prefix.bytes, prefix.length());
}
#endif
/**
 * Iterates through the entries pairs in the map,
 * invoking a callback for each that matches a given prefix.
 * The call back gets a key, value for each and returns an integer stop value.
 * If the callback returns non-zero, then the iteration stops.
 * @arg t The tree to iterate over
 * @arg prefix The prefix of keys to read
 * @arg prefix_len The length of the prefix
 * @arg cb The callback function to invoke
 * @arg data Opaque handle passed to the callback
 * @return 0 on success, or the return of the callback.
 */
#if 0 // replaced by iterator in iterator.h
int art::iter_prefix(art::tree *t, art::value_type key, art::CallBack cb, void *data) {
    ++statistics::iter_start_ops;
    try {
        if (!t) {
            return -1;
        }
        if (key.size > maximum_allocation_size) {
            throw_exception<std::runtime_error>("value too large");
        }

        art::node_ptr n = t->root;
        unsigned prefix_len, depth = 0;
        while (!n.null()) {
            // Might be a leaf
            if (n.is_leaf) {
                // Check if the expanded path matches
                if (0 == leaf_prefix_compare(n.const_leaf(), key)) {
                    const auto *l = n.const_leaf();
                    return cb(data, l->get_key(), l->raw_value());
                }
                return 0;
            }

            // If the depth matches the prefix, we need to handle this node
            if (depth == key.length()) {
                const art::leaf *l = inner_minimum(n).const_leaf();
                if (0 == leaf_prefix_compare(l, key))
                    return recursive_iter(n, cb, data);
                return 0;
            }

            // Bail if the prefix does not match
            if (n->data().prefix_len()) {
                prefix_len = prefix_mismatch(n, key, depth);

                // Guard if the mis-match is longer than the max_prefix_llength
                if (prefix_len > n->data().prefix_len()) {
                    prefix_len = n->data().prefix_len();
                }

                // If there is no match, search is terminated
                if (!prefix_len) {
                    return 0;

                    // If we've matched the prefix, iterate on this node
                } else if (depth + prefix_len == key.length()) {
                    return recursive_iter(n, cb, data);
                }

                // if there is a full match, go deeper
                depth = depth + n->data().prefix_len();
            }

            // Recursively search
            n = find_child(n, key[depth]);
            depth++;
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return 0;
}
#endif
/*
 * The insert side of the terminator rule that s_filter_key enforces on the way
 * in. Insert is reachable without s_filter_key, and a key without its trailing
 * NUL would be stored one byte short - see the declaration in art.h and TODO 448.
 */
void art::require_terminated_key(value_type key) {
    if (key.size == 0 || key.bytes == nullptr || key.bytes[key.size - 1] != 0) {
        throw_exception<std::runtime_error>("key is not NUL terminated");
    }
}
art::value_type art::s_filter_key(std::string& temp_key, value_type key) {
    if (key.size > maximum_allocation_size) {
        throw_exception<std::runtime_error>("key too large");
    }
    if (key.size <= 1) {
        throw_exception<std::runtime_error>("key too short");
    }
    if (!key.bytes) {
        throw_exception<std::runtime_error>("key is NULL");
    }
    if (memchr(key.bytes, 0, key.size-1)) {
        throw_exception<std::runtime_error>("key contains a null interior byte");
    }
    if (key.bytes[key.size - 1] != 0) {
        temp_key = {key.chars(), key.size};// copy the data so that we don't cause potential buffer overflow
        return  {temp_key.data(),temp_key.size()+1}; // include the null term
    }


    return key;
}

void art::tree::update_trace(int direction) {
#if 1
    // this loop is extremely effective at detecting any kind of corruption in the tree
    // although it has a performance penalty
    if (!trace.empty()) {
        if (trace[0].parent != root) {
            barch::log({"trace root invalid for",nodes.get_name()});
            abort_with("invalid trace root");
        }
        auto trd = trace[0].parent->data().descendants;
        if (trd + direction != size) {
            barch::err({"descendant count invalid", trd, "!=", size.load(std::memory_order_relaxed)});
            abort_with("invalid descendant count");
        }
        for (auto &ut: trace) {
            ut.parent.modify()->data().descendants += direction;
        }
        trd = trace[0].parent->data().descendants;
        if (trd != size) {
            barch::err({"descendant count invalid", trd, "!=", size.load(std::memory_order_relaxed)});
            abort_with("invalid descendant count");
        }
    }
#endif
}
static bool each_leaf_addr(const art::tree* t, uint64_t addr, bool is_lf,
                           const std::function<bool(const art::leaf &)> &cb);

template<unsigned SIZE, unsigned KEYS, uint8_t NT, typename PtrT>
static bool each_leaf_encoded(const art::tree* t, const uint8_t* raw,
                              const std::function<bool(const art::leaf &)> &cb) {
    using ED = typename art::encoded_node_content<SIZE, KEYS, NT, PtrT>::encoded_data;
    const auto* ed = reinterpret_cast<const ED*>(raw);
    if constexpr (NT == art::node_4 || NT == art::node_16) {
        const unsigned occ = ed->occupants;
        for (unsigned i = 0; i < occ; ++i) {
            const uint64_t v = static_cast<uint64_t>(ed->children.data[i]);
            if (v && !each_leaf_addr(t, v, ed->types[i] == leaf_type, cb))
                return false;
        }
    } else if constexpr (NT == art::node_48) {
        for (unsigned i = 0; i < 256; ++i) {
            const uint8_t slot = ed->keys[i];
            if (!slot) continue;
            const unsigned idx = static_cast<unsigned>(slot - 1);
            const uint64_t v = static_cast<uint64_t>(ed->children.data[idx]);
            if (v && !each_leaf_addr(t, v, ed->types[idx] == leaf_type, cb))
                return false;
        }
    } else if constexpr (NT == art::node_256) {
        for (unsigned i = 0; i < 256; ++i) {
            const uint64_t v = static_cast<uint64_t>(ed->children.data[i]);
            if (v && !each_leaf_addr(t, v, ed->types[i] == leaf_type, cb))
                return false;
        }
    }
    return true;
}

template<typename PtrT>
static bool each_leaf_by_type(const art::tree* t, const uint8_t* raw, uint8_t type,
                              const std::function<bool(const art::leaf &)> &cb) {
    switch (type) {
        case art::node_4:   return each_leaf_encoded<4,   4,   art::node_4,   PtrT>(t, raw, cb);
        case art::node_16:  return each_leaf_encoded<16,  16,  art::node_16,  PtrT>(t, raw, cb);
        case art::node_48:  return each_leaf_encoded<48,  256, art::node_48,  PtrT>(t, raw, cb);
        case art::node_256: return each_leaf_encoded<256, 0,   art::node_256, PtrT>(t, raw, cb);
        default:
            abort_with("unknown or invalid node type");
    }
}

static bool each_leaf_addr(const art::tree* t, uint64_t addr, bool is_lf,
                           const std::function<bool(const art::leaf &)> &cb) {
    if (!addr) return true;
    auto* ap = const_cast<art::tree*>(t);
    if (is_lf)
        return cb(*t->get_leaves().read<art::leaf>(logical_address{addr, ap}));
    const auto* raw = t->get_nodes().read<uint8_t>(logical_address{addr, ap});
    const auto* d = reinterpret_cast<const art::node_data*>(raw);
    if (d->pointer_size == 4)
        return each_leaf_by_type<int32_t>(t, raw, d->type, cb);
    if (d->pointer_size == 8)
        return each_leaf_by_type<uintptr_t>(t, raw, d->type, cb);
    abort_with("invalid pointer size");
}

void art::each_leaf(const tree *t, const std::function<bool(const leaf &)> &cb) {
    if (t && !t->root.null())
        each_leaf_addr(t, t->root.logical.address(), t->root.is_leaf, cb);
}

// because we reserve a number of threads for glob matching
// we don't want to concurrently start too many globs. Never destroyed, since a
// glob can run on a thread nobody joins before exit - TODO 57, 533. (libstdc++'s
// mutex has no destructor anyway, so this is for the other standard libraries)
static std::mutex& glob_queue() {
    static auto* m = new std::mutex;
    return *m;
}

void art::glob(tree * t, const keys_spec &spec, value_type pattern, bool value,
               const std::function<bool(const leaf &l)> &cb) {
    try {
        // make sure only one call can use the intensive KEYS without blocking other requests
        std::unique_lock guard(glob_queue());
        // iterate_pages runs the callback below on several threads at once, so the
        // count every one of them bumps is atomic - TODO 500. As a plain int64_t the
        // increments raced, lost some, and max_count cut off in the wrong place
        std::atomic<int64_t> counter{0};
        // compressed values the walk couldn't read - TODO 518
        std::atomic<uint64_t> unreadable{0};
        // this is a multi-threaded iterator and care should be taken
        auto on_page = [&](size_t size, size_t unused(page), const heap::buffer<uint8_t> &data)-> bool {
                if (!size) return true;
                auto i = data.begin();
                auto e = i + size;
                std::string tmp;
                while (i < e) {
                    if ((size_t) (e - i) < sizeof(leaf)) {
                        throw std::runtime_error("art::glob: truncated leaf");
                    }
                    const leaf *l = (const leaf *) i;
                    const size_t step = l->next_leaf();
                    if (l->key_len() > size || step == 0 || (size_t) (e - i) < step) {
                        throw std::runtime_error("art::glob: key too long");
                    }
                    // what a GET sees and nothing else - TODO 915, 1127
                    if (l->live()) {
                        if (!spec.count
                            && counter.fetch_add(1, std::memory_order_relaxed) + 1 > spec.max_count) {
                            return false;
                        }

                        value_type td;
                        if (value) {
                            td = l->raw_value();
                            if (l->is_compressed()) {
                                /*
                                 * This runs on a worker thread from iterate_pages, where
                                 * an exception is std::terminate. decompress throws since
                                 * TODO 518, so a value that can't be read is counted and
                                 * skipped, and said once when the walk is done
                                 */
                                try {
                                    td = dictionary::decompress(t->name, td);
                                } catch (const std::exception&) {
                                    unreadable.fetch_add(1, std::memory_order_relaxed);
                                    i += step;
                                    continue;
                                }
                            }
                        }else {

                            if (tstring == *l->key())
                            {
                                td = l->get_clean_key();
                                // get_clean_key steps over the leading type byte but keeps
                                // the stored length, so the trailing terminator is still on
                                // the end - leaving it there stops any pattern anchored at
                                // the end of the key from matching
                                if (td.size) --td.size;
                            }else {
                                // matched by the name a container belongs to rather than
                                // by each entry under it - see DONE 51. The name is the
                                // decoded string rather than a slice of the key, because
                                // an ordered set's index holds it in a different position
                                // and only the decoded forms agree - see DONE 62
                                tmp = encoded_container_name(l->get_key());
                                if (tmp.empty()) {
                                    if (art::is_container_lead(*l->get_key().bytes)) {
                                        i += step;      // the member index names nothing
                                        continue;
                                    }
                                    tmp = encoded_key_as_string(l->get_key());
                                }
                                td = tmp;
                            }
                        }
                        if (1 == glob::stringmatchlen(pattern, td, 0)) {
                            if (!cb(*l)) {
                                return false;
                            }
                        }
                    }
                    i += step;
                }

                return true;
            };
        t->get_leaves().iterate_pages(t->latch, on_page);
        if (const auto n = unreadable.load(std::memory_order_relaxed)) {
            barch::err({"a value match in", t->name, "skipped", n,
                        "compressed values it could not read"});
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
}
void art::values(tree * t, const keys_spec &spec, value_type pattern,
               const std::function<bool(const leaf &l)> &cb) {
    try {
        // make sure only one call can use the intensive KEYS without blocking other requests
        std::unique_lock guard(glob_queue());
        // iterate_pages runs the callback below on several threads at once, so the
        // count every one of them bumps is atomic - TODO 500. As a plain int64_t the
        // increments raced, lost some, and max_count cut off in the wrong place
        std::atomic<int64_t> counter{0};
        std::atomic<uint64_t> unreadable{0};
        // this is a multi-threaded iterator and care should be taken
        t->get_leaves().iterate_pages(t->latch,
            [&](size_t size, size_t unused(padd), const heap::buffer<uint8_t> &page)-> bool {
                if (!size) return true;
                auto i = page.begin();
                auto e = i + size;
                while (i < e) {
                    if ((size_t) (e - i) < sizeof(leaf)) {
                        throw std::runtime_error("art::values: truncated leaf");
                    }
                    const leaf *l = (const leaf *) i;
                    const size_t step = l->next_leaf();
                    if (l->key_len() > size || step == 0 || (size_t) (e - i) < step) {
                        throw std::runtime_error("art::glob: key too long");
                    }
                    // a tomb holds no value to match - TODO 1127
                    if (l->live()) {
                        if (!spec.count
                            && counter.fetch_add(1, std::memory_order_relaxed) + 1 > spec.max_count) {
                            return false;
                        }

                        value_type td = l->raw_value();
                        if (l->is_compressed()) {
                            try {
                                td = dictionary::decompress(t->name, td);
                            } catch (const std::exception&) {
                                unreadable.fetch_add(1, std::memory_order_relaxed);
                                i += step;
                                continue;
                            }
                        }
                        if (1 == glob::stringmatchlen(pattern, td, 0)) {
                            if (!cb(*l)) {
                                return false;
                            }
                        }
                    }
                    i += step;
                }

                return true;
            });
        if (const auto n = unreadable.load(std::memory_order_relaxed)) {
            barch::err({"a value match in", t->name, "skipped", n,
                        "compressed values it could not read"});
        }
    } catch (const std::bad_alloc& e) {
        no_memory(e, __FILE__, __LINE__);
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
}

static void log_trace(const art::tree* t , const std::string& name, const art::trace_list& tl)  {
    size_t ctr = 0;
    barch::log({"====-tree trace-",name,"===="});
    barch::log({"  tree size: ", t->size.load(std::memory_order_relaxed)});
    for (auto &el: tl) {
        auto tp = el.parent->type();
        auto checked = el.parent->check_data();
        barch::log({++ctr, "address:", el.parent.logical.address(), "type:", el.parent->data().type, "child index:",
                el.child_ix, "k",el.k,"tp", tp, "checked", checked});
        if (el.child.is_leaf) {
            auto l = el.child.const_leaf();
            //art::log({++ctr, "address:", el.child.logical.address(), "type:", "leaf","value size",l->get_value().size});
            log_encoded_key(l->get_key());

        }
    }
    barch::log({"=====-end tree trace-======"});
}
void art::tree::log_trace() const {
    ::log_trace(this, "trace", trace);
}
