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

/**
 * find first not less than
 */
static art::trace_element lower_bound_child(const art::node_ptr &n,
    const unsigned char *key,
    unsigned key_len,
    unsigned depth,
    int *is_equal) {
    unsigned char c = 0x00;
    if (n.null()) return {};
    if (n.is_leaf) return {};

    c = key[std::min(depth, key_len)];
    auto r = n->lower_bound_child(c);
    if (is_equal)
        *is_equal = r.second;
    return r.first;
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
// virtual calls - TODO 1278.
template<unsigned SIZE, unsigned KEYS, uint8_t NT, typename PtrT>
static inline bool direct_step_child(const uint8_t* raw, uint8_t c,
                                     uint64_t& next_addr, bool& next_is_leaf) {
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
    next_addr = v;
    next_is_leaf = (ed->types[idx] == leaf_type);
    return true;
}

template<typename PtrT>
static inline bool direct_step_by_type(const uint8_t* raw, uint8_t type, uint8_t c,
                                       unsigned depth, uint64_t& next_addr, bool& next_is_leaf) {
    switch (type) {
        case art::node_4:   return direct_step_child<4,   4,   art::node_4,   PtrT>(raw, c, next_addr, next_is_leaf);
        case art::node_16:  return direct_step_child<16,  16,  art::node_16,  PtrT>(raw, c, next_addr, next_is_leaf);
        case art::node_48:  return direct_step_child<48,  256, art::node_48,  PtrT>(raw, c, next_addr, next_is_leaf);
        case art::node_256: return direct_step_child<256, 0,   art::node_256, PtrT>(raw, c, next_addr, next_is_leaf);
        default:
            abort_with(depth == 0 ? "invalid root node" : "invalid node type");
    }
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
    // Handle base cases
    if (n.null()) return nullptr;
    if (n.is_leaf) return n;
    return inner_maximum(n->last());
}


// Find the minimum leaf under a node
static art::node_ptr inner_minimum(const art::node_ptr &n) {
    // Handle base cases
    if (n.null()) return nullptr;
    if (n.is_leaf) return n;
    return inner_minimum(n->get_child(n->first_index().first));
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
static int compare_prefix(const art::node_ptr& n, art::value_type key, unsigned depth) {
    const auto& d = n->data();
    const unsigned stored = std::min<unsigned>(art::max_prefix_llength, d.prefix_len());
    const unsigned matched = n->check_prefix(key.bytes, key.length(), depth);
    if (matched != stored) {
        // diverged inside the part the node does hold, or the key ended there
        if (depth + matched >= key.length()) return 1;
        return (int) d.partial[matched] - (int) key.bytes[depth + matched];
    }
    if (d.prefix_len() <= stored)
        return 0;                                  // the whole prefix was checked
    const art::node_ptr min = inner_minimum(n);
    if (!min.is_leaf) return 0;                    // nothing to compare against
    const art::value_type below = min.peek_leaf()->get_key();
    for (unsigned at = stored; at < d.prefix_len(); ++at) {
        const unsigned pos = depth + at;
        if (pos >= key.length()) return 1;         // the key is a prefix of these
        if (pos >= below.length()) return 0;       // cannot tell; treat as a match
        if (below.bytes[pos] != key.bytes[pos])
            return (int) below.bytes[pos] - (int) key.bytes[pos];
    }
    return 0;
}

static art::node_ptr inner_lower_bound_notrace(const art::tree *t, art::value_type key) {
    if (!t->root.null() && !t->root.is_leaf && t->root->data().type > 4u) {
        abort_with("invalid root node");
    }
    constexpr unsigned k_path = 64;
    struct search_path {
        art::trace_element el[k_path];
        std::vector<art::trace_element> dyn;
        unsigned n{0};
        void clear() {
            n = 0;
            dyn.clear();
        }
        void push(const art::trace_element& te) {
            if (dyn.empty()) {
                if (n < k_path) [[likely]] {
                    el[n++] = te;
                    return;
                }
                dyn.assign(el, el + k_path);
            }
            dyn.push_back(te);
            ++n;
        }
        art::trace_element& back() {
            return dyn.empty() ? el[n - 1] : dyn[n - 1];
        }
        void pop() {
            if (!dyn.empty())
                dyn.pop_back();
            --n;
        }
    };
    static thread_local search_path sp;
    sp.clear();

    auto path_extend_min = [&]() -> bool {
        if (sp.n == 0) {
            auto te = first_child_off(t->root);
            if (te.empty()) return false;
            sp.push(te);
        }
        for (;;) {
            auto c = sp.back().child;
            if (c.null()) return false;
            if (c.is_leaf) return true;
            auto u = first_child_off(c);
            if (u.empty()) return false;
            sp.push(u);
        }
    };
    auto path_increment = [&]() -> bool {
        while (sp.n) {
            auto npt = increment_te(sp.back());
            if (!npt.valid()) {
                sp.pop();
            } else {
                sp.back() = npt;
                break;
            }
        }
        if (sp.n == 0) return false;
        return path_extend_min();
    };

    art::node_ptr n = t->root;
    unsigned depth = 0;
    int is_equal = 0;

    while (!n.null()) {
        if (n.is_leaf) {
            auto l = n.peek_leaf();
            if (sp.n == 0)
                return (l->get_key() < key || l->expired()) ? nullptr : n;
            for (uint64_t i = 0;; ++i) {
                auto c = sp.back().child;
                if (!c.is_leaf) return nullptr;
                l = c.peek_leaf();
                if (l->get_key() < key || l->expired()) {
                    if (!path_increment()) return nullptr;
                } else {
                    break;
                }
                if (i > statistics::max_spin) {
                    statistics::max_spin = i;
                }
            }
            return sp.back().child;
        }
        auto &d = n->data();
        if (d.prefix_len()) {
            // the whole prefix, including the part too long for the node to hold
            const int side = compare_prefix(n, key, depth);
            if (side != 0) {
                art::node_ptr mx = inner_maximum(t->root);
                if (mx.is_leaf && mx.peek_leaf()->get_key() < key) {
                    return nullptr;
                }
                /*
                 * The prefix diverges, so every key under this node is on one
                 * side of the search key - and which side decides where to look.
                 * See TODO 322.
                 *
                 * Both ways used to fall through to the extend-to-minimum plus
                 * forward walk at the bottom, which is correct and is why a
                 * listing that steps over a subtree cost as much as reading it:
                 * landing on a subtree's minimum and incrementing out of it
                 * touches every key in it. A subtree greater than the key still
                 * wants its minimum; one less than the key wants the key after
                 * it, which is one increment at this level rather than a walk
                 * through everything below.
                 */
                if (side < 0) {
                    if (!path_increment()) return nullptr;
                }
                break;
            }
            depth += d.prefix_len();
            if (depth >= key.size) {
                break;
            }
        }

        art::trace_element te = lower_bound_child(n, key.bytes, key.length(), depth, &is_equal);
        if (te.child.null()) {
            art::node_ptr mx = inner_maximum(t->root);
            if (mx.is_leaf && mx.peek_leaf()->get_key() < key) {
                return nullptr;
            }
            if (!path_increment()) return nullptr;
            break;
        }
        sp.push(te);
        /*
         * `lower_bound_child` is a true lower bound, so a child that is not equal
         * is strictly greater - and the path to here matched the key byte for
         * byte, so every key under that child is greater than the key. Its
         * minimum is the answer and there is nothing below to search.
         *
         * This used to step back to the previous child and walk forward from its
         * minimum instead. Same answer, and O(that subtree) to reach it: in the
         * trace version below, that walk was 71% of the time a directory listing
         * spent. See TODO 322.
         */
        if (!is_equal) {
            break;
        }
        n = te.child;
        depth++;
    }
    if (!path_extend_min()) return nullptr;
    for (uint64_t i = 0;; ++i) {
        auto c = sp.back().child;
        if (!c.is_leaf) return nullptr;
        auto l = c.peek_leaf();
        if (l->get_key() < key || l->expired()) {
            if (!path_increment()) return nullptr;
        } else {
            break;
        }
        if (i > statistics::max_spin) {
            statistics::max_spin = i;
        }
    }
    return sp.back().child;
}

/*
 * peek_leaf throughout, for the same reason as the notrace twin above: these are
 * the candidates being compared, not the answer. This is the one a GET miss goes
 * through, which is how a lookup that found nothing still managed to mark three
 * leaves as recently used. See TODO 306.
 */
static art::node_ptr inner_lower_bound(art::trace_list &trace, const art::tree *t, art::value_type key) {
    if (!t->root.null() && !t->root.is_leaf && t->root->data().type > 4u) {
        abort_with("invalid root node");
    }
    art::node_ptr n = t->root;
    unsigned depth = 0;
    int is_equal = 0;

    while (!n.null()) {
        if (n.is_leaf) {
            // Check if the expanded path matches
            auto l = n.peek_leaf();
            if (trace.empty())
                return (l->get_key() < key ||  l->expired()) ? nullptr : n;
            for (uint64_t i=0;;++i) {
                auto c = last_el(trace).child;
                if (!c.is_leaf) return nullptr;
                l = c.peek_leaf();
                if (l->get_key() < key ||  l->expired()) {
                    if (!increment_trace(t->root, trace)) return nullptr;
                }else {
                    break;
                }
                if (i > statistics::max_spin) {
                    statistics::max_spin = i;
                }
            }
            n = last_el(trace).child;
            return n;
        }
        auto &d = n->data();
        if (d.prefix_len()) {
            const int side = compare_prefix(n, key, depth);
            if (side != 0) {
                art::node_ptr mx = inner_maximum(t->root);
                if (mx.is_leaf && mx.peek_leaf()->get_key() < key) {
                    return nullptr;
                }
                /*
                 * The prefix diverges, so every key under this node is on one
                 * side of the search key - and which side decides where to look.
                 * See TODO 322.
                 *
                 * Both ways used to fall through to the extend-to-minimum plus
                 * forward walk at the bottom, which is correct and is why a
                 * listing that steps over a subtree cost as much as reading it:
                 * landing on a subtree's minimum and incrementing out of it
                 * touches every key in it. A subtree greater than the key still
                 * wants its minimum; one less than the key wants the key after
                 * it, which is one increment at this level rather than a walk
                 * through everything below.
                 */
                if (side < 0) {
                    if (!increment_trace(t->root, trace)) return nullptr;
                }
                break;
            }
            depth += d.prefix_len();
            if (depth >= key.size) {
                break;
            }
        }

        art::trace_element te = lower_bound_child(n, key.bytes, key.length(), depth, &is_equal);
        if (te.child.null()) {
            // there may be no lower bound on this node
            art::node_ptr mx = inner_maximum(t->root);
            if (mx.is_leaf && mx.peek_leaf()->get_key() < key) {
                return nullptr;
            }
            if (!increment_trace(t->root, trace)) return nullptr;
            break;
            //return nullptr;
        }
        trace.push_back(te);
        /*
         * `lower_bound_child` is a true lower bound, so a child that is not equal
         * is strictly greater - and the path to here matched the key byte for
         * byte, so every key under that child is greater than the key. Its
         * minimum is the answer and there is nothing below to search.
         *
         * This used to step back to the previous child and walk forward from its
         * minimum instead. Same answer, and O(that subtree) to reach it: in the
         * trace version below, that walk was 71% of the time a directory listing
         * spent. See TODO 322.
         */
        if (!is_equal) {
            break;
        }
        n = te.child;
        depth++;
    }
    if (!extend_trace_min(t->root, trace)) return nullptr;
    for (uint64_t i = 0;; ++i) {
        auto c = last_el(trace).child;
        if (!c.is_leaf) return nullptr;
        auto l = c.peek_leaf();
        if (l->get_key() < key ||  l->expired()) {
            if (!increment_trace(t->root, trace)) return nullptr;
        }else {
            break;
        }
        if (i > statistics::max_spin) {
            statistics::max_spin = i;
        }
    }
    n = last_el(trace).child;


    return n;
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
    unsigned max_cmp = min_len - (unsigned) depth;
    unsigned idx;
    for (idx = 0; idx < max_cmp; idx++) {
        if (l1->key()[depth + idx] != l2->key()[depth + idx])
            return idx;
    }
    return idx;
}


/**
 * Calculates the index at which the prefixes mismatch
 */
;

static int prefix_mismatch(const art::node_ptr &n, art::value_type key, unsigned depth) {
    if (depth >= key.length())
        return 0;
    unsigned kd = key.length() - depth;
    unsigned max_cmp = std::min<unsigned>(std::min<unsigned>(art::max_prefix_llength, n->data().prefix_len()), kd);
    unsigned idx;
    auto &dat = n->data();
    for (idx = 0; idx < max_cmp; idx++) {
        if (dat.partial[idx] != key[depth + idx])
            return (int) idx;
    }

    // If the prefix is short we can avoid finding a leaf
    if (dat.prefix_len() > art::max_prefix_llength) {
        // Prefix is longer than what we've checked, find a leaf
        const art::leaf *l = inner_minimum(n).const_leaf();
        const unsigned min_len = std::min<unsigned>(l->key_len(), key.length());
        if (depth >= min_len)
            return (int) idx;
        max_cmp = min_len - depth;
        for (; idx < max_cmp; idx++) {
            if (l->key()[idx + depth] != key[depth + idx])
                return (int) idx;
        }
    }
    return (int) idx;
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

    art::node_ptr n = t->root;
    art::node_ptr new_sub{};
    bool sub_changed = false;
    art::node_ptr replaced_old{};
    int depth = 0;

    for (;;) {
        if (n.null()) {
            new_sub = t->tree_make_leaf(key, value, options);
            t->last_leaf_added = new_sub;
            sub_changed = true;
            break;
        }
        if (n.is_leaf) {
            const art::leaf *l = n.cl();
            if (l->compare(key) == 0) {
                old_val = 1;
                art::node_ptr ref = n;
                replaced_old = handle_leaf_replacement(t, options, n, ref, key, value, replace, fc);
                if (ref != n) {
                    new_sub = ref;
                    sub_changed = true;
                }
                break;
            }
            art::node_ptr l1 = n;
            art::node_ptr l2 = t->tree_make_leaf(key, value, options);
            // free l2 if node allocation throws before l2 is linked into the tree - TODO 1196
            art::node_ptr ref{};
            try {
                ref = t->alloc_node_ptr(initial_node_ptr_size, art::initial_node, {l1, l2});
                auto *nm = ref.modify();
                l = n.const_leaf();
                const unsigned longest_prefix = longest_common_prefix(l, l2.const_leaf(), depth);
                nm->data().set_prefix_len(longest_prefix);
                memcpy(nm->data().partial, key.bytes + depth,
                       std::min<unsigned>(art::max_prefix_llength, longest_prefix));
                nm->add_child(l->get_key()[depth + longest_prefix], ref, l1);
                nm = ref.modify();
                ++nm->data().descendants; // l1
                const auto l2k = l2.const_leaf()->get_key()[depth + longest_prefix];
                nm->add_child(l2k, ref, l2);
                ++ref.modify()->data().descendants; // l2
            } catch (...) {
                if (!ref.null())
                    art::free_node(ref);
                art::free_leaf_node(l2);
                t->last_leaf_added = nullptr;
                throw;
            }
            t->last_leaf_added = l2;
            new_sub = ref;
            sub_changed = true;
            break;
        }

        auto *nm = n.modify();
        auto &d = nm->data();
        if (d.prefix_len()) {
            const int prefix_diff = prefix_mismatch(n, key, depth);
            if ((uint32_t) prefix_diff < d.prefix_len()) {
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
                auto *rnm = ref.modify();
                rnm->data().set_prefix_len(prefix_diff);
                auto &modn = n.modify()->data();
                memcpy(rnm->data().partial, modn.partial,
                       std::min<int>(art::max_prefix_llength, prefix_diff));
                if (modn.prefix_len() <= art::max_prefix_llength) {
                    const auto ck = modn.partial[prefix_diff];
                    rnm->add_child(ck, ref, n); // descendants of n added to ref
                    modn.set_prefix_len(modn.prefix_len() - (prefix_diff + 1));
                    memmove(modn.partial, modn.partial + prefix_diff + 1,
                            std::min<int>(art::max_prefix_llength, modn.prefix_len()));
                } else {
                    modn.set_prefix_len(modn.prefix_len() - (prefix_diff + 1));
                    const auto *l = inner_minimum(n).const_leaf();
                    const auto ck = l->get_key()[depth + prefix_diff];
                    rnm->add_child(ck, ref, n);
                    memcpy(modn.partial, l->key() + depth + prefix_diff + 1,
                           std::min<int>(art::max_prefix_llength, modn.prefix_len()));
                }
                ref.modify()->add_child(key[depth + prefix_diff], ref, new_leaf);
                ++ref.modify()->data().descendants; // new_leaf
                new_sub = ref;
                sub_changed = true;
                break;
            }
            depth += d.prefix_len();
        }

        const unsigned pos = nm->index(key[depth]);
        const art::node_ptr child = nm->get_node(pos);
        if (!child.null()) {
            push_frame(n.logical.address(), pos);
            n = child;
            ++depth;
            continue;
        }

        art::node_ptr l = t->tree_make_leaf(key, value, options);
        art::node_ptr ref = n;
        try {
            nm->add_child(key[depth], ref, l);
        } catch (...) {
            // free l if node growth in add_child threw before linking - TODO 1196
            art::free_leaf_node(l);
            t->last_leaf_added = nullptr;
            throw;
        }
        t->last_leaf_added = l;
        ++ref.modify()->data().descendants;
        if (ref != n) {
            new_sub = ref;
            sub_changed = true;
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
        art::node_ptr orig = art::resolve_read_node(logical_address{f.addr, t});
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
            new_sub = cur;
        } else {
            sub_changed = false;
        }
    }
    if (sub_changed) {
        t->root = new_sub;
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


static void remove_child(art::node_ptr n, art::node_ptr &ref, unsigned char c, unsigned pos) {
    n.modify()->remove(ref, pos, c);
}

static const art::node_ptr recursive_delete(art::tree *t, art::node_ptr n, art::node_ptr &ref, art::value_type key,
                                            int depth) {
    // Search terminated
    if (n.null()) return nullptr;
    if (key.size > maximum_allocation_size) {
        throw_exception<std::runtime_error>("value too large");
    }
    // Handle hitting a leaf node
    if (n.is_leaf) {
        const art::leaf *l = n.const_leaf();
        if (l->compare(key.bytes, key.length(), depth) == 0) {
            ref = nullptr;
            return n;
        }
        return nullptr;
    }

    // Bail if the prefix does not match
    auto &d = n->data();
    if (d.prefix_len()) {
        unsigned prefix_len = n->check_prefix(key.bytes, key.length(), depth);
        if (prefix_len != std::min<unsigned>(art::max_prefix_llength, d.prefix_len())) {
            return nullptr;
        }
        depth += d.prefix_len();
    }

    // Match art::search (line 859): a key shorter than the compressed prefix
    // cannot exist below this node - TODO 1084.
    if ((size_t) depth >= key.size) {
        return nullptr;
    }

    // Find child node
    auto k = key[depth];
    unsigned idx = n->index(key[depth]);
    art::node_ptr child = n->get_node(idx);
    if (child.null())
        return nullptr;
    t->push_trace({n, child, idx, k});
    // If the child is leaf, delete from this node
    if (child.is_leaf) {
        const art::leaf *l = child.const_leaf();
        if (l->compare(key.bytes, key.length(), depth) == 0) {
            art::node_ptr ref_bef = ref;
            remove_child(n, ref, key[depth], idx);
            if (ref_bef != ref) {
                t->pop_trace();
                if (!ref.is_leaf)
                    t->push_trace({ref, child, idx, k});
            }
            return child;
        }
        return nullptr;
    } else {
        // Recurse

        art::node_ptr new_child = child;
        auto r = recursive_delete(t, child, new_child, key, depth + 1);
        if (new_child != child) {
            if (!n->ok_child(new_child)) {
                ref = n.modify()->expand_pointers(ref, {new_child});
                ref.modify()->set_child(idx, new_child);
            } else
                n.modify()->set_child(idx, new_child);
        }
        return r;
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
        t->clear_trace();
        art::node_ptr l = recursive_delete(t, t->root, t->root, key, 0);
        if (!l.null()) {
            t->erase_tomb(l.l());
            t->size.fetch_sub(1, std::memory_order_relaxed);
            t->update_trace(-1);
            if (!l.const_leaf()->expired())
                fc(l);
            free_node(l);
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
