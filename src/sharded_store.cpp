//
// Created by teejip on 8/1/26.
//
// The sharding layer. Every algorithm here was previously open coded inside whichever
// command needed it - see the class comment in sharded_store.h for why they moved.
//

#include "rpc/server.h"
#include "sharded_store.h"
#include "dictionary_compressor.h"
#include "abstract_shard.h"

#include <algorithm>
#include <optional>

#include "art/iterator.h"
#include "tx_reads.h"
#include "keys.h"
#include "statistics.h"
#include "configuration.h"
#include "key_hash.h"
#include "aof_log.h"
#include "lzr_log.h"

namespace barch {

/**
 * route to the shard owning `key` and lock it, making sure the route is still true once
 * the lock is held.
 *
 * Routing and locking cannot be one step, so there is always a gap between deciding
 * which shard owns a key and holding the lock that stops it changing. Hash routing does
 * not care, because a key's shard is a pure function of the key and nothing can move it.
 * A range sharded space rebalances, so between the two the boundary can move and leave
 * the caller holding a lock on a shard the key no longer belongs to - which would insert
 * a key where nothing will ever look for it, or report a live key as absent.
 *
 * Re-reading the routing table under the lock closes that. If it still says this shard,
 * no rebalance can take the key out of it while the lock is held, because a rebalance
 * changes the table only while holding a write lock on every shard whose span changes.
 * If it says another shard, the boundary moved in between: drop the lock and go again.
 * The retry cannot spin for long - it takes another rebalance of this key's boundary to
 * lose a second time, and those are bounded by the maintenance interval.
 */
template<typename Lock>
static shard_ptr route_locked(const sharded_store& store, art::value_type key,
                              std::optional<Lock>& held, shard_ptr first = {}) {
    for (;;) {
        // through shard_for rather than the key space, because that is the routing
        // primitive the class is meant to be specialised on. A read that already
        // looked the shard up for its bloom check hands it in, so the key is
        // routed once and not twice - TODO 848. route_moved below still checks it
        auto t = first ? std::move(first) : store.shard_for(key);
        if (!t) return t;
        // a script's explicit lock is already holding this shard, so taking it again
        // would be EDEADLK on this thread - and a *different* shard is the cross shard
        // case that has to fail loudly rather than deadlock. See TODO 98 F6
        if (shard_already_held(store.space().get(), t.get()))
            return t;
        held.emplace(t);
        if (!store.space()->route_moved(key, t)) {
            return t;
        }
        held.reset();
    }
}

shard_hold& shard_hold::current() {
    static thread_local shard_hold held{};
    return held;
}

uint64_t visible_keys_holding_lock(const shard_ptr& t) {
    const uint64_t all = t->get_size();
    if (!t->opt_ordered_keys)
        return all;
    // meta keys sort above every other key, so they're the one range [13, 14).
    // Two bytes each: a key of one is refused as too short, and no stored key
    // has a zero byte inside it, so 1 comes before anything that follows the lead
    const char lo_b[2] = {(char) art::tmeta, 1}, hi_b[2] = {(char) (art::tmeta + 1), 1};
    art::raw_iterator i(t, art::value_type{lo_b, 2});
    if (!i.ok())
        return all;
    int64_t meta = 0;
    art::raw_iterator j(t, art::value_type{hi_b, 2});
    if (!j.ok()) {
        j.last();
        ++meta;
    }
    meta += i.fast_distance(j);
    return meta > 0 && (uint64_t) meta <= all ? all - (uint64_t) meta : all;
}

bool shard_already_held(const void* space, const void* shard) {
    const auto& held = shard_hold::current();
    if (held.covers(space, shard))
        return true;
    if (held.conflicts(space, shard)) {
        // naming both is the point: "a second shard" means nothing to someone who
        // cannot see the routing, and the whole reason this is an error rather than a
        // wait is that there is no way out of it once two scripts have one each
        throw cross_shard_lock(
            "FUNCTION a locked region reached a second shard. A script may hold one "
            "shard, or the whole space, never two - put the keys in one container if "
            "they have to be locked together");
    }
    return false;
}

/*
 * The same question from inside the two lock types, which only have the shard. Which
 * space it's in is answered by the held space itself: shard numbers wrap in
 * key_space::get_ref, so a shard of another space never comes back as itself. See
 * TODO 497.
 */
bool region_holds(const abstract_shard* t) {
    const auto& held = shard_hold::current();
    if (!held.space || !t)
        return false;
    // shard_hold keeps the space untyped; it's always a key_space, set in s.locked
    auto* space = static_cast<key_space*>(const_cast<void*>(held.space));
    if (space->get_ref(t->get_shard_number()) != t)
        return false;               // another space, locked the ordinary way
    return shard_already_held(held.space, t);
}

/*
 * A shard and everything it depends on, the shard itself first - TODO 701. A chain
 * deeper than one (c on b on a) is what a transaction's version stack is.
 */
static heap::vector<shard_ptr> chain_of(const shard_ptr& shard) {
    heap::vector<shard_ptr> out;
    for (auto s = shard; s; s = s->sources())
        out.push_back(s);
    return out;
}

/*
 * A shard's levels for a walk: its chain, and inside a transaction the snapshot's layers
 * between the overlay and the space it reads through to, oldest first - TODO 701. The
 * overlay's leaf wins, then the oldest layer's, which is the key as the snapshot saw it,
 * then the space's. The walk holds the space's shards, and a layer shard is only written
 * by a writer of the space's shard with its number, so the layers hold still too.
 */
static heap::vector<shard_ptr> levels_of(const shard_ptr& shard) {
    auto chain = chain_of(shard);
    auto* log = barch::tx_reading();
    if (!log || chain.size() < 2)
        return chain;
    heap::vector<shard_ptr> layers;
    log->layers_under(shard.get(), layers);
    if (layers.empty())
        return chain;
    heap::vector<shard_ptr> out;
    out.reserve(chain.size() + layers.size());
    out.push_back(chain.front());
    for (auto& l : layers)
        out.push_back(std::move(l));
    for (size_t i = 1; i < chain.size(); ++i)
        out.push_back(chain[i]);
    return out;
}

/*
 * An iterator on the first leaf at or past lower, expired ones included - TODO 1128.
 * art's lower bound steps over expired leaves. A merge needs them: an overdue key in
 * an upper level must still hide the key below it. So step back over what the lower
 * bound skipped. The walk drops the overdue key itself later, through live().
 */
static art::raw_iterator start_at(const shard_ptr& s, art::value_type lower, bool upper = true) {
    art::raw_iterator it(s, lower);
    // a bottom level hides nothing, so it skips the step back
    if (!upper || lower.empty())
        return it;
    art::raw_iterator p = it;
    bool moved = it.ok() ? p.previous() : p.last();
    while (moved && p.ok() && !(p.key() < lower)) {
        it = p;
        moved = p.previous();
    }
    return it;
}

/*
 * One iterator over a shard and its whole chain, in key order. On equal keys the
 * merge hands out the first iterator's, so the shard nearest the top wins, a tomb
 * there included, which the walks skip - TODO 701. It used to take one level, so a
 * walk of c on b on a never saw a.
 */
art::merge_iterator make_merged(const shard_ptr& shard, art::value_type lower) {
    heap::vector<art::raw_iterator> each;
    const auto levels = levels_of(shard);
    for (size_t i = 0; i < levels.size(); ++i)
        each.push_back(start_at(levels[i], lower, i + 1 < levels.size()));
    return art::merge_iterator(each);
}

/** the smallest key of any level of a shard's chain, a layer's included - TODO 701 */
static bool chain_first_key(const shard_ptr& t, std::string& first) {
    bool any = false;
    for (const auto& s : levels_of(t)) {
        auto m = s->raw_minimum();
        if (!m.is_leaf)
            continue;
        const auto k = m.const_leaf()->get_key();
        if (!any || k < art::value_type{first.data(), first.size()}) {
            first.assign(k.chars(), k.size);
            any = true;
        }
    }
    return any;
}

void live_keys(const shard_ptr& t, art::value_type from, const live_cb& cb) {
    // art::raw_iterator(t) doesn't stand on the first key (it finds the minimum but never
    // fills the trace it walks from), so an open start begins at the smallest key
    std::string first;
    if (from.empty()) {
        if (!chain_first_key(t, first))
            return;
        from = art::value_type{first.data(), first.size()};
    }
    for (auto m = make_merged(t, from); m.ok(); m.next()) {
        const auto n = m.current();
        if (!n.peek_leaf()->live())
            continue;
        if (!cb(m.key(), n))
            return;
    }
}

/*
 * Whether a shard's node counts say what a walk of it would see - TODO 1127. The
 * merge drops tombs and overdue keys and folds in a source, and `descendants` knows
 * about none of them. With no source and no expiring leaf, the tree size and the
 * live size only differ by the tombs.
 */
bool counts_are_live(const shard_ptr& t) {
    return !t->sources() && t->get_tree_size() == t->get_size() && !t->may_hold_expiring();
}

/** keys in [lo, hi) a client sees through a shard's chain: each once, live only - TODO 701, 1127 */
static int64_t merged_count(const shard_ptr& t, art::value_type lo, art::value_type hi, bool skip_meta) {
    int64_t n = 0;
    live_keys(t, lo, [&](art::value_type k, const art::node_ptr&) {
        if (!hi.empty() && !(k < hi))
            return false;
        if (!(skip_meta && k.size && art::is_meta_lead(k.bytes[0])))
            ++n;
        return true;
    });
    return n;
}

/*
 * merged_count for an unordered chain - TODO 1142. Its plain keys sit in the hash,
 * which has no order to merge by, so each level's leaves are walked instead. A
 * live leaf counts when no level above holds its key, a tomb there included.
 */
static int64_t unordered_merged_count(const shard_ptr& t, bool skip_meta) {
    const auto levels = levels_of(t);
    int64_t n = 0;
    for (size_t i = 0; i < levels.size(); ++i) {
        levels[i]->raw_leaves([&](const art::leaf& l) {
            if (!l.live())
                return;
            const auto k = l.get_key();
            if (skip_meta && k.size && art::is_meta_lead(k.bytes[0]))
                return;
            for (size_t j = 0; j < i; ++j)
                if (!levels[j]->raw_leaf(k).null())
                    return;
            ++n;
        });
    }
    return n;
}

/*
 * The smallest and largest key a client sees through a shard's chain - TODO 701, 1127.
 * The top level holding a key decides. A tomb there, or a key past its expiry, means
 * the key isn't there. min is the first key live_keys hands out. max steps down, each
 * time to the largest key below the last one any level has, until the leaf that wins
 * it is live. A chain of one level is a plain shard, so every shard goes through here.
 */
static bool chain_minimum(const shard_ptr& t, std::string& out) {
    bool found = false;
    live_keys(t, {}, [&](art::value_type k, const art::node_ptr&) {
        out.assign(k.chars(), k.size);
        found = true;
        return false;
    });
    return found;
}

static bool chain_maximum(const shard_ptr& t, std::string& out, art::value_type below = {}) {
    const auto levels = levels_of(t);
    // with `below`, the largest live key under it - MAX keeps clear of functions and
    // meta keys that way
    std::string bound(below.chars(), below.size);
    bool bounded = !below.empty();
    for (;;) {
        std::string best;
        bool found = false, hidden = false;
        for (const auto& s : levels) {
            if (!s->get_tree_size())
                continue;
            art::node_ptr n;
            if (!bounded) {
                n = s->raw_maximum();
            } else {
                // a lower bound, so the one before it is the largest below the bound.
                // art's lower bound steps over expired leaves, so it can land past one
                // at the bound, or off the end. Step back until under it - TODO 1127
                const art::value_type b{bound.data(), bound.size()};
                art::raw_iterator it(s, b);
                if (it.ok() ? (!it.previous() || !it.ok()) : (!it.last() || !it.ok()))
                    continue;
                while (it.ok() && !(it.key() < b))
                    if (!it.previous()) break;
                if (!it.ok() || !(it.key() < b))
                    continue;
                n = it.current();
            }
            if (!n.is_leaf)
                continue;
            const auto k = n.const_leaf()->get_key();
            if (bounded && !(k < art::value_type{bound.data(), bound.size()}))
                continue;
            // only a larger key replaces it, so on equal keys the top level's stays
            if (!found || art::value_type{best.data(), best.size()} < k) {
                best.assign(k.chars(), k.size);
                hidden = !n.const_leaf()->live();
                found = true;
            }
        }
        if (!found)
            return false;
        if (!hidden) {
            out = std::move(best);
            return true;
        }
        bound = std::move(best);
        bounded = true;
    }
}

sharded_store::sharded_store(key_space_ptr space) : owned(std::move(space)), spc(owned) {
    if (!spc) {
        throw_exception<std::runtime_error>("sharded_store: no key space");
    }
}

sharded_store::sharded_store(const key_space_ptr& space, borrow_t) : spc(space) {
    if (!spc) {
        throw_exception<std::runtime_error>("sharded_store: no key space");
    }
}

sharded_store::sharded_store(const sharded_store& o) : owned(o.spc), spc(owned) {
}

size_t sharded_store::shard_count() const {
    return spc->get_shard_count();
}

size_t sharded_store::size() const {
    return spc->get_local() ? spc->get_local()->get_size() : 0;
}

shard_ptr sharded_store::shard_for(art::value_type key) const {
    return spc->get(key);
}

shard_ptr sharded_store::shard_for(art::value_type key, uint64_t kh) const {
    return spc->get(key, kh);
}

shard_ref sharded_store::shard_ref_for(art::value_type key, uint64_t kh) const {
    return spc->get_ref(key, kh);
}

const heap::vector<shard_ptr>& sharded_store::shards() const {
    return spc->get_shards();
}

// ---- single key ----

bool sharded_store::search(art::value_type key, const node_cb& cb) const {
    // hashed once, for the route and for the shard's hash set - TODO 849
    const uint64_t kh = barch::key_hash(key.chars(), key.size);
    return search(key, kh, shard_for(key, kh), cb);
}

bool sharded_store::search(art::value_type key, uint64_t kh, shard_ptr t, const node_cb& cb) const {
    // a shard with sources cannot answer from its own bloom filter alone, because the
    // key may only exist upstream
    auto ruled_out = [&key](const shard_ptr& t) {
        return !t->sources() && t->has_static_bloom_filter() && !t->is_bloom(key);
    };
    if (!t) return false;

    const bool moves = spc->routes_move();
    // where routing cannot move a key the filter is worth reading before taking the
    // lock, because a miss saves the lock entirely. Where it can, a filter read off the
    // shard that used to own the key says nothing, so it waits until the route is settled
    if (!moves && ruled_out(t)) {
        return false;
    }
    std::optional<read_lock> release;
    t = route_locked<read_lock>(*this, key, release, std::move(t));
    if (!t) return false;
    if (moves && ruled_out(t)) {
        return false;
    }
    auto r = t->search(key, kh);
    if (r.null() || r.cl()->is_tomb()) {
        return false;
    }
    cb(r);
    return true;
}

bool sharded_store::search(art::value_type key, uint64_t kh, shard_ref t, const node_cb& cb) const {
    if (!t) return false;
    // a moving route is checked again under the lock, and that path owns its shard
    if (spc->routes_move())
        return search(key, kh, shard_for(key, kh), cb);
    if (!t->sources() && t->has_static_bloom_filter() && !t->is_bloom(key))
        return false;
    std::optional<ref_read_lock> release;
    if (!shard_already_held(spc.get(), t))
        release.emplace(t);
    auto r = t->search(key, kh);
    if (r.null() || r.cl()->is_tomb()) {
        return false;
    }
    cb(r);
    return true;
}

bool sharded_store::search_leaf(art::value_type key, uint64_t kh, shard_ref t, leaf_node_fn cb, void* ctx) const {
    if (!t) return false;
    if (spc->routes_move()) {
        // settle the route under the read lock before consulting the bloom filter
        // or searching, matching search() and exists() - TODO 1179
        std::optional<read_lock> release;
        auto owned = route_locked<read_lock>(*this, key, release, shard_for(key, kh));
        if (!owned) return false;
        if (!owned->sources() && owned->has_static_bloom_filter() && !owned->is_bloom(key))
            return false;
        auto r = owned->search(key, kh);
        if (r.null()) return false;
        const art::leaf* cl = r.const_leaf();
        if (cl->is_tomb()) return false;
        cb(ctx, cl, r);
        return true;
    }
    if (!t->sources() && t->has_static_bloom_filter() && !t->is_bloom(key))
        return false;
    std::optional<ref_read_lock> release;
    if (!shard_already_held(spc.get(), t))
        release.emplace(t);
    auto r = t->search(key, kh);
    if (r.null()) return false;
    const art::leaf* cl = r.const_leaf();
    if (cl->is_tomb()) return false;
    cb(ctx, cl, r);
    return true;
}

/**
 * A locked shard's answer. `beneath` gives it for a key the shard doesn't hold and
 * has a source for.
 */
template<typename Found, typename Beneath>
static inline sharded_store::read_state state_here(const shard_ptr& t, art::value_type key,
                                                   const Found& cb, const Beneath& beneath) {
    using read_state = sharded_store::read_state;
    // local_leaf rather than search, because `shard::search` erases a tomb to null
    // before a caller can see it - which is right for a command that wants the value
    // and is exactly the difference this function exists to report. The foreign path
    // reads it the same way, for the same reason
    auto r = t->raw_leaf(key);
    /*
     * A shard over a source (DEPENDS, a transaction's overlay) - TODO 707: a tomb here
     * is a key deleted, not a cached miss, and a key it doesn't hold is read from the
     * source, through shard::search, which tells a transaction's read log. This read
     * only ever looked at the shard itself, so barch.store.get on a dependent space
     * didn't see what was beneath it.
     */
    if (auto src = t->sources()) {
        if (!r.null()) {
            auto mine = r.const_leaf();
            if (mine->is_tomb() || mine->expired())
                return read_state::absent;
            cb(r);
            return read_state::present;
        }
        return beneath(src);
    }
    if (r.null())
        return read_state::absent;
    auto cl = r.const_leaf();
    if (cl->expired())
        return read_state::absent;      // a lapsed tomb is askable again, so unknown
    if (cl->is_tomb())
        return read_state::tombed;
    cb(r);
    return read_state::present;
}

/** search_state's answer from a shard that's locked */
template<typename Found>
static inline sharded_store::read_state state_here(const shard_ptr& t, art::value_type key,
                                                   const Found& cb) {
    using read_state = sharded_store::read_state;
    return state_here(t, key, cb, [&](const shard_ptr&) {
        auto r = t->search(key);
        if (r.null())
            return read_state::absent;
        cb(r);
        return read_state::present;
    });
}

/** `here` run on key's shard, under its read lock */
template<typename Here>
static sharded_store::read_state state_routed(const sharded_store& store, art::value_type key,
                                              const Here& here) {
    using read_state = sharded_store::read_state;
    auto ruled_out = [&key](const shard_ptr& t) {
        return !t->sources() && t->has_static_bloom_filter() && !t->is_bloom(key);
    };
    auto moves = store.space()->opt_range_sharded;
    auto t = store.shard_for(key);
    if (!t) return read_state::absent;
    if (!moves && ruled_out(t)) {
        return read_state::absent;
    }
    std::optional<read_lock> release;
    t = route_locked<read_lock>(store, key, release, std::move(t));
    if (!t) return read_state::absent;
    if (moves && ruled_out(t)) {
        return read_state::absent;
    }
    return here(t);
}

sharded_store::read_state sharded_store::search_state(art::value_type key,
                                                     const node_cb& cb) const {
    return state_routed(*this, key, [&](const shard_ptr& t) { return state_here(t, key, cb); });
}

value_pin*& value_pin_sink() noexcept {
    thread_local value_pin* sink = nullptr;
    return sink;
}

sharded_store::read_state sharded_store::read_through(art::value_type key, const value_cb& cb) const {
    auto* pin = value_pin_sink();
    // owner is the shard whose latch covers n, or null where nothing may pin it
    auto lend = [&cb, pin](const art::node_ptr& n, const shard_ptr& owner) {
        const auto* l = n.const_leaf();
        auto v = l->get_value();
        if (pin) {
            pin->clear();
            if (owner && !l->is_compressed() && !l->expiry_ms() && !l->is_volatile()) {
                pin->shard = owner;
                pin->epoch = owner->get_latch().epoch();
                pin->leaf = n.logical;
            }
        }
        if (l->is_compressed())
            v = dictionary::decompress(art::space_of(n), v);
        cb(v);
    };
    /*
     * What shard::through_source would answer, without its copy into the overlay and
     * without telling the read log - TODO 962. The cursor's range covers both.
     */
    auto beneath = [&](const shard_ptr& t, const shard_ptr& src) {
        if (!t->opt_ordered_keys)
            return read_state::absent;  // shard::search doesn't read through one
        std::string kbuf;
        const auto stored = art::s_filter_key(kbuf, key);
        if (auto* log = tx_reading()) {
            bool present = false;
            auto kept = [&](art::value_type v) {
                present = true;
                cb(v);
            };
            if (log->as_of_value(src.get(), stored, std::ref(kept)))
                return present ? read_state::present : read_state::absent;
        }
        auto r = src->search(stored);
        if (r.null() || !r.is_leaf)
            return read_state::absent;
        const auto* l = r.const_leaf();
        if (l->is_tomb() || l->expired())
            return read_state::absent;
        // the read lock took src with t, and a writer to it takes its latch. A source
        // with one of its own may have found it deeper down
        lend(r, src->sources() ? nullptr : src);
        return read_state::present;
    };
    if (pin)
        pin->clear();
    return state_routed(*this, key, [&](const shard_ptr& t) {
        // an overlay changes under a shared latch, so its own values aren't pinned
        auto here = [&](const art::node_ptr& n) { lend(n, t->sources() ? nullptr : t); };
        return state_here(t, key, here, [&](const shard_ptr& src) { return beneath(t, src); });
    });
}

void sharded_store::search_states(const art::value_type* keys, size_t n,
                                  const state_cb& cb) const {
    size_t next = 0;
    auto each = [&](size_t i, const shard_ptr& t) {
        // with_keys_read passes over a key that has no shard
        for (; next < i; ++next) cb(next, read_state::absent, nullptr);
        next = i + 1;
        if (!t || (!t->sources() && t->has_static_bloom_filter() && !t->is_bloom(keys[i]))) {
            cb(i, read_state::absent, nullptr);
            return;
        }
        bool found = false;
        const auto state = state_here(t, keys[i], [&](const art::node_ptr& node) {
            found = true;
            cb(i, read_state::present, node);
        });
        if (!found) cb(i, state, nullptr);
    };
    with_keys_read(keys, n, std::ref(each));
    for (; next < n; ++next) cb(next, read_state::absent, nullptr);
}

bool sharded_store::exists(art::value_type key) const {
    auto ruled_out = [&key](const shard_ptr& t) {
        return !t->sources() && t->has_static_bloom_filter() && !t->is_bloom(key);
    };
    auto t = shard_for(key);
    if (!t) return false;
    const bool moves = spc->routes_move();
    if (!moves && ruled_out(t)) {
        return false;
    }
    std::optional<read_lock> release;
    t = route_locked<read_lock>(*this, key, release, std::move(t));
    if (!t) return false;
    if (moves && ruled_out(t)) {
        return false;
    }
    return !t->search(key).null();
}

namespace {
    /*
     * A single-key write to a replicated space, under way - TODO 632. Its key is
     * held pending in its shard, so a second write to it waits, and the shard's
     * raft_commit lets the latch go while the entry commits (see abstract_shard).
     * Made before the latch is taken and gone after it's let go: declared ahead of
     * the storage_release, it's destroyed after it. Not for the commit thread's
     * own applies, nor inside a region, which holds the latch for others.
     */
    struct narrowed_write {
        barch::shard_ptr t{};
        std::string key{};
        narrowed_write(const barch::shard_ptr& shard, art::value_type k) {
            if (!shard || !shard->raft || repl::applying_now() || barch::region_holds(shard.get()))
                return;
            key.assign(k.chars(), k.size);
            shard->narrow_begin(key);
            t = shard;
            barch::cluster::set_narrowing(t.get());
        }
        ~narrowed_write() {
            if (!t) return;
            barch::cluster::set_narrowing(nullptr);
            t->narrow_end(key);
        }
        narrowed_write(const narrowed_write&) = delete;
        narrowed_write& operator=(const narrowed_write&) = delete;
    };
}

bool sharded_store::insert(const art::key_options& opts, art::value_type key,
                           art::value_type value, bool update, const art::NodeResult& fc) {
    narrowed_write narrowed(shard_for(key), key);
    std::optional<storage_release> release;
    auto t = route_locked<storage_release>(*this, key, release);
    if (!t) return false;
    return t->opt_insert(opts, key, value, update, fc);
}

bool sharded_store::add(const art::key_options& opts, art::value_type key,
                        art::value_type value, const art::NodeResult& fc) {
    narrowed_write narrowed(shard_for(key), key);
    std::optional<storage_release> release;
    auto t = route_locked<storage_release>(*this, key, release);
    if (!t) return false;
    return t->insert(opts, key, value, false, fc);
}

bool sharded_store::remove(art::value_type key, const art::NodeResult& fc) {
    narrowed_write narrowed(shard_for(key), key);
    std::optional<storage_release> release;
    auto t = route_locked<storage_release>(*this, key, release);
    if (!t) return false;
    return t->remove(key, fc);
}

bool sharded_store::update(art::value_type key, const updater_fn& updater) {
    narrowed_write narrowed(shard_for(key), key);
    std::optional<storage_release> release;
    auto t = route_locked<storage_release>(*this, key, release);
    if (!t) return false;
    return t->update(key, updater);
}

void sharded_store::with_key_write(art::value_type key, const shard_fn& fn) {
    std::optional<storage_release> release;
    auto t = route_locked<storage_release>(*this, key, release);
    if (!t) return;
    fn(t);
}

/**
 * Two keys at once, for the commands that move a value from one to another.
 *
 * The order is by shard number, never by which key the caller named first - see the rule
 * in keyspace_locks.h. RENAME a->b and RENAME b->a run concurrently often enough to find
 * a hand chosen order, and when both keys land on the same shard it is locked once, since
 * taking a shard's write lock twice waits on itself.
 *
 * The route is re-checked after the locks are held, the way route_locked does it: on a
 * range sharded space a key's shard can move under a router, so a route that changes
 * between deciding and locking means dropping both and trying again. Two locks make that
 * slightly more likely and no harder - the retry cannot spin, because moving a key needs
 * the very locks being held.
 */
void sharded_store::with_two_keys_write(art::value_type a, art::value_type b,
                                        const two_shard_fn& fn) {
    for (;;) {
        auto sa = shard_for(a);
        auto sb = shard_for(b);
        if (!sa || !sb) return;

        if (sa == sb) {
            std::optional<storage_release> one;
            auto t = route_locked<storage_release>(*this, a, one);
            if (!t) return;
            if (shard_for(b) != t) {
                continue;   // b moved out from under us
            }
            fn(t, t);
            return;
        }

        // lowest shard number first, whatever order the caller named them in
        auto first = sa->get_shard_number() <= sb->get_shard_number() ? sa : sb;
        auto second = first == sa ? sb : sa;
        storage_release lock_first(first);
        storage_release lock_second(second);
        if (shard_for(a) != sa || shard_for(b) != sb) {
            continue;   // a boundary moved between routing and locking
        }
        // two shards changed as one: neither may save without the other now -
        // TODO 519. Counted under both latches, which is what a save checks under
        spc->note_cross_shard_write();
        fn(sa, sb);
        return;
    }
}

void sharded_store::with_key_read(art::value_type key, const shard_fn& fn) const {
    std::optional<read_lock> release;
    auto t = route_locked<read_lock>(*this, key, release);
    if (!t) return;
    fn(t);
}

/*
 * One run of keys under one set of locks. False, holding nothing and having called
 * fn for none of them, when the run has to go the one key at a time way.
 */
static bool keys_read_run(const sharded_store& store, const art::value_type* keys, size_t n,
                          const sharded_store::key_shard_fn& fn, size_t first) {
    enum { most = 32 };
    shard_ptr owner[most];
    // the distinct shards, to be locked in shard number order - keyspace_locks.h
    abstract_shard* order[most];
    size_t shards = 0;
    for (size_t i = 0; i < n; ++i) {
        owner[i] = store.shard_for(keys[i]);
        if (!owner[i] || owner[i]->sources()) return false;
        abstract_shard* s = owner[i].get();
        if (std::find(order, order + shards, s) == order + shards) order[shards++] = s;
    }
    std::sort(order, order + shards, [](const abstract_shard* a, const abstract_shard* b) {
        return a->get_shard_number() < b->get_shard_number();
    });
    std::optional<read_lock> held[most];
    for (size_t j = 0; j < shards; ++j) {
        for (size_t i = 0; i < n; ++i) {
            if (owner[i].get() == order[j]) { held[j].emplace(owner[i]); break; }
        }
    }
    for (size_t i = 0; i < n; ++i) {
        if (store.space()->route_moved(keys[i], owner[i])) return false;
    }
    for (size_t i = 0; i < n; ++i) owner[i]->prefetch_search(keys[i], 0);
    for (size_t i = 0; i < n; ++i) owner[i]->prefetch_search(keys[i], 1);
    for (size_t i = 0; i < n; ++i) fn(first + i, owner[i]);
    return true;
}

void sharded_store::with_keys_read(const art::value_type* keys, size_t n,
                                   const key_shard_fn& fn) const {
    enum { run = 32 };
    // a locked region or a commit holds shards already. route_locked knows how
    // to work around those, so leave it to with_key_read
    const auto& hold = shard_hold::current();
    const bool held = hold.space || hold.some;
    for (size_t at = 0; at < n; at += run) {
        const size_t len = std::min<size_t>(run, n - at);
        if (!held && len > 1 && keys_read_run(*this, keys + at, len, fn, at)) continue;
        for (size_t i = at; i < at + len; ++i) {
            with_key_read(keys[i], [&](const shard_ptr& t) { fn(i, t); });
        }
    }
}

// the same route, lock, re-route rule as route_locked above, for the callers that need
// to hold the lock past the end of a callback

sharded_store::write_locked_shard sharded_store::write_locked(art::value_type key) const {
    for (;;) {
        auto t = shard_for(key);
        write_guard g(t);
        if (!spc->route_moved(key, t)) return {t, std::move(g)};
    }
}

sharded_store::read_locked_shard sharded_store::read_locked(art::value_type key) const {
    for (;;) {
        auto t = shard_for(key);
        read_guard g(t);
        if (!spc->route_moved(key, t)) return {t, std::move(g)};
    }
}

sharded_store::write_guard sharded_store::lock_key_write(art::value_type key) const {
    for (;;) {
        auto t = shard_for(key);
        write_guard g(t);
        // the callers of this route again under the lock to get at the shard, so the
        // route has to be settled before it is handed over
        if (!spc->route_moved(key, t)) return g;
    }
}

sharded_store::write_guard sharded_store::lock_space_write() const {
    return write_guard(spc);
}

sharded_store::read_guard sharded_store::lock_space_read() const {
    return read_guard(spc);
}

void sharded_store::with_container_write(art::value_type container, const shard_fn& fn) {
    with_key_write(container, fn);
}

void sharded_store::with_container_read(art::value_type container, const shard_fn& fn) const {
    with_key_read(container, fn);
}

// ---- whole space ----

void sharded_store::each_shard(const shard_fn& fn) const {
    for (const auto& t : shards()) {
        fn(t);
    }
}

/*
 * A walk that takes the shard latches can't start under config_mutex - TODO 847.
 * Shard code reads settings under its latch, so the two orders deadlock. Thrown
 * every time, not only when the timing lines up, so a test sees it.
 */
static void refuse_under_config() {
    if (barch::config_held_by_this_thread())
        throw_exception<std::logic_error>("shard latches taken under config_mutex");
}

void sharded_store::each_shard_write(const shard_fn& fn) const {
    refuse_under_config();
    for (const auto& t : shards()) {
        if (shard_already_held(space().get(), t.get())) {
            fn(t);
            continue;
        }
        storage_release release(t);
        fn(t);
    }
}

void sharded_store::each_shard_read(const shard_fn& fn) const {
    refuse_under_config();
    for (const auto& t : shards()) {
        if (shard_already_held(space().get(), t.get())) {
            fn(t);
            continue;
        }
        read_lock release(t);
        fn(t);
    }
}

void sharded_store::each_shard_parallel(const shard_fn& fn) const {
    // shard_thread_processor caps how many run at once. one thread per shard would be
    // 347 of them on a default space, which is what LOAD and RELOAD used to do
    const auto& all = shards();
    shard_thread_processor(all.size(), [&all, &fn](size_t i) {
        fn(all[i]);
    });
}

bool sharded_store::freeze_space(uint64_t* mark, uint64_t* crossed) const {
    for (;;) {
        shard_ptr busy;
        bool in_transaction = false;
        bool run_under_way = false;
        {
            write_guard all = lock_space_write();
            /*
             * Not partway through a run from a Raft log - TODO 673. One that starts
             * after this can't write until the shards are let go, so the freeze holds
             * none of it. One already under way is waited for below, with nothing held.
             */
            run_under_way = space()->log_run_under_way();
            if (!run_under_way) {
                each_shard([&](const shard_ptr& t) {
                    if (!busy && t->frozen_for_save()) busy = t;
                    if (t->in_transaction()) in_transaction = true;
                });
            }
            if (in_transaction)
                return false;
            if (!run_under_way && !busy) {
                if (mark)
                    *mark = space()->get_change_log() ? space()->get_change_log()->mark() : 0;
                // after this lock's own count, since taking it counted one
                if (crossed && space()->cross_shard_writes())
                    *crossed = space()->cross_shard_writes()->writes.load(std::memory_order_relaxed);
                each_shard([&](const shard_ptr& t) {
                    // nothing else is frozen and nothing is in a transaction,
                    // so every one of these freezes
                    if (t->freeze_for_save_holding_lock(true) != abstract_shard::save_freeze::frozen)
                        abort_with("a shard would not freeze under the space lock");
                });
                return true;
            }
        }
        if (run_under_way) {
            space()->wait_log_runs();
            continue;
        }
        // another save's freeze; it merges when its files are written
        busy->wait_for_frozen_save();
    }
}

size_t sharded_store::save_space() const {
    std::atomic<size_t> errors = 0;
    const sharded_store& store = *this;
    const auto& save_log = store.space()->get_change_log();
    uint64_t saved_through = 0;
    /*
     * The lowest mark any shard's new files hold - TODO 740. A shard inside a
     * transaction saves the space as it was at BEGIN, so its files stop at
     * BEGIN's mark, which can be before `saved_through`. The checkpoint is held
     * to this, or the trim after it drops writes made since BEGIN that are in no
     * file yet, and a kill -9 loses them.
     */
    std::atomic<uint64_t> files_hold = UINT64_MAX;
    const auto count_failure = [&](const shard_ptr& shard, bool ok) {
        if (!ok) {
            err({"could not save", shard->get_shard_number()});
            ++errors;
            return;
        }
        const uint64_t at = shard->files_log_mark.load(std::memory_order_relaxed);
        uint64_t was = files_hold.load(std::memory_order_relaxed);
        while (at < was && !files_hold.compare_exchange_weak(was, at, std::memory_order_relaxed)) {
        }
    };

    /*
     * A hash sharded space saves a shard at a time while nothing has written to
     * two shards as one since its last whole save - TODO 519. After one has, a
     * shard at a time could put one side of it in the files and not the other,
     * so it saves the way a stateful space does.
     */
    const auto& crossing = store.space()->cross_shard_writes();
    const auto crossed = [&]() { return crossing && crossing->unsaved(); };
    // the count the files will hold once every shard is written, when they're one moment
    uint64_t whole_at = 0;
    bool whole = store.space()->is_stateful_sharding() || crossed();
    if (!whole) {
        /*
         * Where the log is before anything is saved. Each shard freezes on its
         * own while writes carry on, so a write to a shard that's already frozen
         * is in the log and in no file. The checkpoint below covers this mark and
         * not "everything so far", or the trim right after it would drop those
         * writes and a crash would lose them - TODO 452.
         */
        saved_through = save_log ? save_log->mark() : 0;
        store.each_shard_parallel([&](const shard_ptr& shard) {
            count_failure(shard, shard->save(true));
        });
        if (crossed()) {
            /*
             * One came in while the shards were saving. Every shard that saved
             * after it refused (shard::save checks under its latch), and the
             * ones before it saved what was there before it, so what's written
             * is all from before. The whole save below goes over all of them,
             * and the refusals weren't failures.
             */
            errors = 0;
            files_hold = UINT64_MAX;
            whole = true;
        }
    }
    if (whole) {
        /*
         * A stateful method moves keys between shards, so the files have to be
         * one moment or a key can land in two of them or in neither. Every shard
         * is frozen under one space write lock - a short one, for the CoW maps and
         * the state that isn't pages - and the files are written after it's let
         * go, while writes carry on into the CoW pages - TODO 465. Under that
         * lock no write is half done, so the log mark is exactly what the files
         * hold.
         */
        const bool in_transaction = !store.freeze_space(save_log ? &saved_through : nullptr, &whole_at);
        if (!in_transaction) {
            store.each_shard_parallel([&](const shard_ptr& shard) {
                count_failure(shard, shard->write_frozen());
            });
        } else {
            /*
             * A transaction's CoW maps are its own, so there's nothing to freeze
             * with. Every shard held shared for the whole write, the way it was
             * before TODO 465: slower for writers, but it's one moment. The
             * workers save on this thread's hold rather than their own: the latch
             * prefers writers, so a worker asking for it again waits behind a
             * queued writer, which waits on this - TODO 462.
             */
            read_guard held = store.lock_space_read();
            saved_through = save_log ? save_log->mark() : 0;
            // no write of any shard can run under this, cross shard or not
            if (crossing)
                whole_at = crossing->writes.load(std::memory_order_relaxed);
            store.each_shard_parallel([&](const shard_ptr& shard) {
                count_failure(shard, shard->save_holding_lock(true));
            });
        }
    }
    /*
     * The checkpoint goes here and nowhere else - TODO 355.
     *
     * It says every write up to `saved_through` is in the shard files, so it can
     * only be written when every shard of the space is on disk. That is true here and
     * only here: the interval save in shard.cpp saves one shard at a time, so a
     * checkpoint after one of those would claim the whole space was saved when
     * fifteen of seventeen shards had not been. (A range-sharded space doesn't
     * save one shard at a time - its maintenance calls this instead.)
     *
     * And only when nothing failed. A checkpoint after a partial save is a lie
     * that survives a crash, and a replay believing it skips records that are
     * still the only copy of what they describe.
     *
     * The trim right after is what bounds the file: everything the checkpoint
     * covers is in the shard files now, so it does not need to be in the log
     * as well.
     */
    if (errors == 0) {
        // the files are one moment up to `whole_at`, so a shard may save alone
        // again until the next write that changes two - TODO 519. Never
        // backwards: a save that started earlier can finish later
        if (whole && crossing) {
            uint64_t was = crossing->saved.load(std::memory_order_relaxed);
            while (was < whole_at
                   && !crossing->saved.compare_exchange_weak(was, whole_at, std::memory_order_relaxed)) {
            }
        }
        if (save_log) {
            saved_through = std::min(saved_through, files_hold.load(std::memory_order_relaxed));
            try {
                save_log->checkpoint(store.space()->space_name(), saved_through);
                save_log->trim_to_last_checkpoint();
            } catch (const std::exception& e) {
                // the save worked; the log bookkeeping did not, and saying so is
                // better than failing a save that is already on disk
                err({"saved, but could not checkpoint the change log:", e.what()});
            }
        }
    }
    return errors;
}

void sharded_store::clear_space() const {
    write_guard all = lock_space_write();
    /*
     * A Raft space - TODO 610. A cleared space can't be put back, so the record
     * goes to the group first and the space is cleared once it has committed.
     * Applying the record on the other members comes back through here with
     * repl::applying set, and clears directly.
     */
    if (!repl::applying_now() && space()->raft_groups().size() > 1) {
        // one record can't clear a space whose shards commit in different groups,
        // all or nothing - TODO 615
        throw_exception<std::runtime_error>(
            "ERR a space split over several raft groups can't be cleared in one step");
    }
    if (auto raft = space()->get_raft(); raft && !repl::applying_now()) {
        aof::record r;
        r.type = aof::record_type::clear;
        r.space = space()->space_name();
        r.shard_count = (uint32_t) shards().size();
        std::vector<uint8_t> encoded;
        aof::encode(r, encoded);
        std::string why;
        if (raft->commit(std::string((const char*) encoded.data(), encoded.size()), 0, why, true)
                != cluster::binding::result::committed)
            throw_exception<std::runtime_error>(why.c_str());
    }
    if (const auto& change_log = space()->get_change_log())
        change_log->append_clear(space()->space_name(), (uint32_t) shards().size());
    each_shard([](const shard_ptr& shard) { shard->clear_holding_lock(); });
    // reset stale range boundaries on an unshared space (keep them if shared) - TODO 1188
    space()->refit_routes(shards());
    // the dictionary key went with everything else - TODO 527
    dictionary::forget(space()->get_name());
    if (repl::capturing()) {
        // the whole space at this point in the writes, as the log has it - TODO 498
        aof::record r;
        r.type = aof::record_type::clear;
        r.space = space()->space_name();
        r.shard_count = (uint32_t) shards().size();
        std::vector<uint8_t> encoded;
        aof::encode(r, encoded);
        repl::record(r.space, std::string((const char*) encoded.data(), encoded.size()));
    } else {
        repl::note_unpublished();           // TODO 505
    }
}

// ---- ordered fan out ----

/**
 * true when the shards are a partition of the key order, so that shard number and key
 * order agree and the operations below can walk shards instead of merging them.
 *
 * A space with a pull source is excluded even when it is range sharded: the keys it
 * answers for are not all its own, and the ones upstream are not part of the partition.
 */
bool sharded_store::ordered_shards() const {
    return spc->is_range_sharded() && !spc->source();
}

/**
 * true when the space has a source and every level under it is cut by the very table
 * it routes by - TODO 771. That's a transaction's overlay on a range sharded space, or
 * DEPENDS between two of them. A source holds still while a level shares its table,
 * so shard N's whole chain holds only the keys of shard N's span. The walks can then
 * go shard by shard through the chains, like the ordered paths, instead of merging
 * every shard's chain.
 */
static bool ordered_chains(const key_space_ptr& spc) {
    if (!spc->is_range_sharded() || !spc->source())
        return false;
    const auto table = spc->routes().get();
    const size_t n = spc->get_shard_count();
    for (auto s = spc->source(); s; s = s->source())
        if (!s->is_range_sharded() || s->routes().get() != table || s->get_shard_count() != n)
            return false;
    return true;
}

/**
 * Shared locks on a run of an ordered space's shards, held until the read is done -
 * TODO 703.
 *
 * The ordered reads below used to hold every shard of the space to read a few of them,
 * so a small RANGE waited on a write anywhere in it. The run is enough because of the
 * rule in range_index.h: a boundary only moves while both shards beside it are write
 * locked. So with shards a..s held:
 *
 *  - nothing below a holds a key at or past a's boundary, and that boundary can't move.
 *    If a fresh route of lo still says a, nothing below a is needed;
 *  - nothing above s holds a key below the first boundary above s, and that can't move
 *    down either. A fresh route of hi says whether the walk has to take s + 1.
 *
 * Empty shards inside the run are taken too. They have no boundary in the table, and a
 * rebalance can fill one while the walk is below it.
 *
 * Shards are only ever taken upwards, the order every lock over more than one shard of a
 * space is taken in (keyspace_locks.h). A read that looks downwards, maximum and
 * maximum_below, widens its run by letting go and taking a longer one.
 */
class ordered_run {
public:
    explicit ordered_run(const sharded_store& store) : store(store), all(store.shards()) {}

    /** shards a..b and nothing else. false, holding nothing, if the space isn't ordered now */
    bool take(size_t a, size_t b) {
        release();
        for (size_t s = a; s <= b && s < all.size(); ++s)
            held.emplace_back(all[s]);
        first = a;
        last = std::min(b, all.size() - 1);
        // a DEPENDS waits for every shard, so once one is held the source can't change
        if (!store.ordered_shards()) {
            release();
            return false;
        }
        return true;
    }

    /** from the shard that owns lo, checked again under its lock. An empty lo is shard 0 */
    bool from(art::value_type lo) {
        for (int tries = 0;; ++tries) {
            // a route that keeps moving under a busy rebalance: shard 0 needs no check
            const size_t a = lo.empty() || tries > 8 ? 0 : range_index::route(*table(), lo);
            if (!take(a, a)) return false;
            // above a is fine too: a was emptied upwards, and the walk goes up anyway
            if (a == 0 || range_index::route(*table(), lo) >= a) return true;
        }
    }

    /** takes the next shard up if any key below hi can be in it. An empty hi is no bound */
    bool more(art::value_type hi = {}) {
        if (last + 1 >= all.size()) return false;
        if (!hi.empty() && range_index::route(*table(), hi) <= last) return false;
        held.emplace_back(all[last + 1]);
        ++last;
        return true;
    }

    [[nodiscard]] size_t bottom() const { return first; }
    [[nodiscard]] size_t top() const { return last; }
    [[nodiscard]] const shard_ptr& shard(size_t s) const { return all[s]; }
    [[nodiscard]] range_index::table_ptr table() const { return store.space()->routes().get(); }

    void release() {
        while (!held.empty()) held.pop_back();
    }
    ~ordered_run() { release(); }

private:
    const sharded_store& store;
    const heap::vector<shard_ptr>& all;
    heap::vector<read_lock> held;
    size_t first = 0, last = 0;
};

/*
 * Every shard's visible keys under one hold, for a space whose shards are ordered.
 * Held together, as COUNT holds its run. One at a time, a rebalance between a shard
 * counted and one not counted yet lost its keys from the answer or counted them
 * twice - TODO 857, 862, 703. false, counting nothing, if the space isn't ordered.
 */
static bool ordered_shard_keys(const sharded_store& store, uint64_t& keys) {
    if (!store.ordered_shards() || store.shards().empty())
        return false;
    refuse_under_config();
    ordered_run run(store);
    if (!run.take(0, store.shards().size() - 1))
        return false;
    keys = 0;
    for (size_t s = 0; s <= run.top(); ++s)
        keys += visible_keys_holding_lock(run.shard(s));
    return true;
}

uint64_t sharded_store::shard_keys() const {
    uint64_t keys = 0;
    if (ordered_shard_keys(*this, keys))
        return keys;
    each_shard_read([&keys](const shard_ptr& t) {
        keys += visible_keys_holding_lock(t);
    });
    return keys;
}

int64_t sharded_store::visible_size() const {
    int64_t size = 0;
    if (uint64_t keys = 0; ordered_shard_keys(*this, keys))
        return (int64_t) keys + (int64_t) space()->hash_buf_size();
    // get_size only reads counters, and read_lock still takes the source chain shared,
    // which get_size recurses into
    each_shard_read([&](const shard_ptr& t) {
        // the keys a client can see, meta keys left out - TODO 548. Through a chain the
        // counters add up every level, shadowed keys and tombs too, so the walk counts
        // instead - TODO 701; a space with no source still only reads counters
        if (t->sources() && t->opt_ordered_keys)
            size += merged_count(t, {}, {}, true);
        else if (t->sources())
            size += unordered_merged_count(t, true);
        else
            size += (int64_t) visible_keys_holding_lock(t);
    });
    return size + (int64_t) space()->hash_buf_size();
}

/**
 * The run for a read that looks down from the shard owning bound, or from the top shard
 * when bound is empty: that shard and a few below it, widened until `look` finds an
 * answer or the run reaches shard 0. look is asked shard by shard from the top.
 * @return false if the space stopped being ordered, and then nothing was asked
 */
static bool ordered_downwards(ordered_run& run, size_t n, art::value_type bound,
                              const std::function<bool(const shard_ptr&)>& look, bool& found) {
    found = false;
    for (size_t width = 1;; width *= 4) {
        const size_t b = bound.empty() ? n - 1 : range_index::route(*run.table(), bound);
        const size_t a = b + 1 > width ? b + 1 - width : 0;
        if (!run.take(a, b)) return false;
        // a boundary above b moved below bound before the locks: start again
        if (!bound.empty() && range_index::route(*run.table(), bound) > b) continue;
        for (size_t s = b + 1; s-- > a;) {
            if (look(run.shard(s))) {
                found = true;
                return true;
            }
        }
        if (a == 0) return true;
    }
}

bool sharded_store::minimum(const key_cb& cb) const {
    // both shared, but still a pair, so it takes the same canonical order everything
    // else does rather than source-then-self by habit
    if (ordered_shards()) {
        // the smallest key in the space is the smallest key of the first shard that has
        // one - no other shard can hold anything below it. Held from shard 0 up to that
        // one, not the whole space - TODO 703
        ordered_run run(*this);
        if (run.from({})) {
            do {
                const auto& t = run.shard(run.top());
                std::string k;
                if (!chain_minimum(t, k)) continue;
                cb(art::value_type{k.data(), k.size()});
                return true;
            } while (run.more());
            return false;
        }
    }
    ks_two held(spc->source(), ks_mode::shared, spc, ks_mode::shared);
    // each shard through its chain, a transaction's snapshot included, held above -
    // TODO 701. A shard of one level is its own chain, so tombs and overdue keys are
    // skipped the same way in every shard - TODO 1127
    std::string the_min;
    bool any = false;
    for (const auto& t : shards()) {
        std::string k;
        if (chain_minimum(t, k) && (!any || k < the_min)) {
            the_min = std::move(k);
            any = true;
        }
    }
    // what a transaction saw: nothing below the smallest, for its phantom check - TODO 701
    if (auto* log = barch::tx_reading()) {
        std::string past = the_min;
        past.push_back('\0');
        log->saw_range(spc.get(), {}, !any ? art::value_type{} : art::value_type{past.data(), past.size()});
    }
    if (!any) return false;
    cb(art::value_type{the_min.data(), the_min.size()});
    return true;
}

bool sharded_store::maximum_below(art::value_type bound, const key_cb& cb) const {
    std::string best;
    bool found = false;
    // through the shard's chain, live keys only - TODO 1127
    auto consider = [&](const shard_ptr& t) -> bool {
        std::string k;
        if (!chain_maximum(t, k, bound)) return false;
        if (!found || best < k) {
            best = std::move(k);
            found = true;
        }
        return true;
    };
    if (ordered_shards()) {
        // shards hold contiguous spans in order, so the first one down from the shard
        // owning the bound with anything below it holds the largest. Only the shards
        // looked at are held - TODO 703
        ordered_run run(*this);
        bool any = false;
        if (ordered_downwards(run, shards().size(), bound, consider, any)) {
            if (!any) return false;
            cb(art::value_type{best});
            return true;
        }
    }
    ks_shared kss(spc->source());
    ks_shared ksl(spc);
    for (const auto& t : shards()) {
        consider(t);
    }
    if (!found) return false;
    cb(art::value_type{best});
    return true;
}

bool sharded_store::maximum(const key_cb& cb) const {
    if (ordered_shards()) {
        // the top shard with anything live in it, holding only the shards down to it -
        // TODO 703, 1127
        ordered_run run(*this);
        bool any = false;
        auto look = [&cb](const shard_ptr& t) -> bool {
            std::string k;
            if (!chain_maximum(t, k)) return false;
            cb(art::value_type{k.data(), k.size()});
            return true;
        };
        if (ordered_downwards(run, shards().size(), {}, look, any))
            return any;
    }
    ks_shared kss(spc->source());
    ks_shared ksl(spc);
    // each shard through its chain, as minimum does - TODO 701, 1127
    std::string the_max;
    bool any = false;
    for (const auto& t : shards()) {
        std::string k;
        if (chain_maximum(t, k) && (!any || the_max < k)) {
            the_max = std::move(k);
            any = true;
        }
    }
    // what a transaction saw: nothing above the largest - TODO 701
    if (auto* log = barch::tx_reading())
        log->saw_range(spc.get(), art::value_type{the_max.data(), the_max.size()}, {});
    if (!any) return false;
    cb(art::value_type{the_max.data(), the_max.size()});
    return true;
}

/*
 * The first key a read sees in one shard at or past key, or past it with `after` -
 * TODO 1127. Through the shard's chain, so LB and UB see a DEPENDS source too.
 */
static bool live_from(const shard_ptr& t, art::value_type key, bool after, std::string& out) {
    bool found = false;
    live_keys(t, key, [&](art::value_type k, const art::node_ptr&) {
        if (k < key || (after && k == key))
            return true;
        out.assign(k.chars(), k.size);
        found = true;
        return false;
    });
    return found;
}

/* LB and UB, one walk: the smallest key a read sees at or past key, or past it */
static bool bound_of(const sharded_store& st, art::value_type key, bool after,
                     const sharded_store::key_cb& cb) {
    if (st.ordered_shards()) {
        // a bound in the shard that owns key, and then up the shards from there.
        // Nothing below that shard can answer at all, so no other shard is asked or held
        // - TODO 703.
        //
        // The owning shard can still miss: key falling inside a shard's span is not a
        // promise that the shard holds anything at or above key within it. Shard 0
        // holding {a, b} and shard 1 holding {m, n} owns "c" and has no answer for it -
        // "m" does. Every key in a shard above is larger than key, so the first one up
        // with anything live in it answers.
        ordered_run run(st);
        if (run.from(key)) {
            do {
                std::string k;
                if (!live_from(run.shard(run.top()), key, after, k)) continue;
                cb(art::value_type{k.data(), k.size()});
                return true;
            } while (run.more());
            return false;
        }
    }
    ks_shared kss(st.space()->source());
    ks_shared ksl(st.space());
    std::string best;
    bool any = false;
    for (const auto& t : st.shards()) {
        std::string k;
        if (live_from(t, key, after, k) && (!any || k < best)) {
            best = std::move(k);
            any = true;
        }
    }
    if (!any) return false;
    cb(art::value_type{best.data(), best.size()});
    return true;
}

bool sharded_store::lower_bound(art::value_type key, const key_cb& cb) const {
    return bound_of(*this, key, false, cb);
}

bool sharded_store::upper_bound(art::value_type key, const key_cb& cb) const {
    return bound_of(*this, key, true, cb);
}

static int64_t chain_count(const shard_ptr& t, art::value_type lo, art::value_type hi);

int64_t sharded_store::count(art::value_type lo, art::value_type hi) const {
    int64_t total = 0;
    auto count_in = [&lo, &hi](const shard_ptr& t) -> int64_t {
        // node counts include tombs and overdue keys; a walk does not - TODO 1127
        if (!counts_are_live(t))
            return merged_count(t, lo, hi, false);
        int64_t count = 0;
        art::raw_iterator i(t, lo);
        art::raw_iterator j(t, hi);
        if (i.ok() && !j.ok()) {
            j.last(); // last key in the range
            ++count;
        }
        if (i.ok() && j.ok()) {
            count += i.fast_distance(j);
        }
        return count;
    };
    // locks per shard rather than over the whole space: this only measures a distance
    // between two iterators and never hands a key back, so it does not need the space
    // to hold still as a whole
    auto space_count = [&count_in](const key_space_ptr& spce, size_t shard) -> int64_t {
        if (!spce) return 0;
        auto t = spce->get(shard);
        read_lock release(t);
        return count_in(t);
    };
    if (ordered_shards()) {
        // only the shards whose spans overlap [lo, hi) can contribute, and they are
        // consecutive: the one that owns lo through the one that owns hi. They're held
        // together, as RANGE holds them, since a rebalance moving keys from a shard not
        // counted yet into one already counted would otherwise lose them - TODO 703
        ordered_run run(*this);
        if (run.from(lo)) {
            do {
                total += count_in(run.shard(run.top()));
            } while (run.more(hi));
            return total;
        }
    }
    if (auto* log = barch::tx_reading())
        log->saw_range(spc.get(), lo, hi);         // for COMMITTX's phantom check - TODO 701
    if (ordered_chains(spc)) {
        // only the chains of the shards that own lo through hi - TODO 771
        const auto table = spc->routes().get();
        const auto& all = shards();
        const size_t top = hi.empty() ? all.size() - 1 : range_index::route(*table, hi);
        for (size_t s = lo.empty() ? 0 : range_index::route(*table, lo); s <= top && s < all.size(); ++s) {
            read_lock release(all[s]);
            total += chain_count(all[s], lo, hi);
        }
        return total;
    }
    for (const auto& t : shards()) {
        if (t->sources()) {
            // each key once through the chain, as RANGE sees it - TODO 701, 765
            read_lock release(t);
            total += chain_count(t, lo, hi);
            continue;
        }
        total += space_count(spc, t->get_shard_number());
    }
    return total;
}

/*
 * Keys in [lo, x) of one tree, measured from an iterator already standing at lo.
 * Same arithmetic count() uses, including its care for a tree of one key, which
 * has no trace for fast_distance to read.
 */
static int64_t keys_before(const shard_ptr& t, const art::raw_iterator& at_lo, art::value_type x) {
    if (!at_lo.ok())
        return 0;
    art::raw_iterator j(t, x);
    if (!j.ok()) {
        j.last();
        return 1 + at_lo.fast_distance(j);
    }
    return at_lo.fast_distance(j);
}

/** a key the levels above a chain's bottom hold - TODO 765 */
struct chain_edit {
    std::string key;
    bool seen = false;      // the top level holding it has a live leaf, not a tomb
    bool below = false;     // the bottom has it too
};

/*
 * The edits above the bottoms, for select_start to count through - TODO 770. Each
 * one moves the bottoms' count by its own amount: +1 for a key only the levels above
 * have, -1 for one they delete, 0 for one they only change.
 */
struct edit_counts {
    heap::vector<chain_edit> edits;
    heap::vector<int64_t> before;           // what edits[0, j) add to the count, once sorted

    /** sorts the edits and sums them up; a key is in one shard, so no two share one */
    void index() {
        std::sort(edits.begin(), edits.end(), [](const chain_edit& a, const chain_edit& b) {
            return a.key < b.key;
        });
        before.assign(edits.size() + 1, 0);
        for (size_t j = 0; j < edits.size(); ++j)
            before[j + 1] = before[j] + (edits[j].seen ? 1 : 0) - (edits[j].below ? 1 : 0);
    }
    static art::value_type key_of(const chain_edit& e) {
        return {e.key.data(), e.key.size()};
    }
    /** how many edits are below x, or at x too with or_at */
    size_t rank(art::value_type x, bool or_at) const {
        if (or_at)
            return std::upper_bound(edits.begin(), edits.end(), x, [](art::value_type v, const chain_edit& e) {
                return v < key_of(e);
            }) - edits.begin();
        return std::lower_bound(edits.begin(), edits.end(), x, [](const chain_edit& e, art::value_type v) {
            return key_of(e) < v;
        }) - edits.begin();
    }
    /** what the edits below x (or at x too) add to the bottoms' count */
    int64_t change(art::value_type x, bool or_at) const {
        return before[rank(x, or_at)];
    }
    /** whether a client sees x, a key the bottoms have */
    bool seen(art::value_type x) const {
        const size_t j = rank(x, false);
        return j == edits.size() || key_of(edits[j]).compare(x) != 0 || edits[j].seen;
    }
    int64_t total() const {
        return before.back();
    }
};

/** where select_start's positions part the keys: below `key`, or up to it with `after` */
struct select_boundary {
    std::string key;
    bool after = false;
};

/*
 * Where each shard's part of [lo, hi) starts once `offset` keys of the whole
 * range have gone by - the k-way version of iterator::skip. See TODO 369.
 *
 * Every shard has a window [a, b) of positions, counted from lo, that its split
 * point must lie in, starting as the whole of its part of the range. Take a key x
 * from inside the widest window and count, in every shard, the keys below it.
 * Their sum says which side of x the offset falls on, and every window shrinks to
 * that side. Hash sharding spreads keys evenly, so taking x at the point the
 * offset would land on if the spread were perfect gets close in a few rounds.
 * Whatever is left over is a short walk, which `drop` says how long to be.
 *
 * `at` comes back holding an iterator per shard at its start position.
 *
 * In a transaction the trees are the bottoms of the shards' chains, and `ed` holds
 * the keys the levels above them have - TODO 770. Every count at a pivot then has the
 * edits below it added, so the offset is in the keys a client sees, and one search
 * does what used to take a search through the edits and then this one. The windows'
 * lower ends only ever move to just past a pivot, so the start positions always part
 * the keys at one key, which `where` says, and the levels above start there too.
 * @return false when the offset is past the end of the range
 */
static bool select_start(const heap::vector<shard_ptr>& trees, art::value_type lo,
                         art::value_type hi, int64_t offset,
                         heap::vector<art::raw_iterator>& at, int64_t& drop,
                         const edit_counts* ed = nullptr, select_boundary* where = nullptr) {
    const size_t k = trees.size();
    heap::vector<art::raw_iterator> at_lo;
    heap::vector<int64_t> a(k, 0), b(k, 0), r(k, 0);
    at_lo.reserve(k);
    int64_t total = 0;
    for (size_t i = 0; i < k; ++i) {
        at_lo.emplace_back(trees[i], lo);
        b[i] = keys_before(trees[i], at_lo[i], hi);
        total += b[i];
    }
    if (ed)
        total += ed->total();
    if (offset >= total)
        return false;

    std::string pivot;
    // the last pivot found below the offset, and what the edits up to it add
    std::string low;
    bool have_low = false, exact = false;
    int64_t low_change = 0;
    // a round costs a lower bound and a count in every shard, so stop narrowing
    // once what's left to walk is about what one more round would cost
    const int64_t walk_is_cheaper = (int64_t) k * 2 + 32;
    for (int round = 0; round < 64; ++round) {
        int64_t below = 0, width = 0;
        size_t j = 0;
        for (size_t i = 0; i < k; ++i) {
            below += a[i];
            width += b[i] - a[i];
            if (b[i] - a[i] > b[j] - a[j])
                j = i;
        }
        if (width <= walk_is_cheaper)
            break;
        const int64_t w = b[j] - a[j];
        int64_t m = a[j] + (int64_t) ((double) (offset - low_change - below) / (double) width * (double) w);
        if (m < a[j]) m = a[j];
        if (m >= b[j]) m = b[j] - 1;

        art::raw_iterator pj = at_lo[j];
        if (pj.skip(m) != m || !pj.ok())
            break;
        auto x = pj.key();
        pivot.assign(x.chars(), x.size);
        art::value_type px{pivot.data(), pivot.size()};

        int64_t sum = 0;
        for (size_t i = 0; i < k; ++i) {
            int64_t ri = i == j ? m : keys_before(trees[i], at_lo[i], px);
            ri = std::max(a[i], std::min(b[i], ri));
            r[i] = ri;
            sum += ri;
        }
        // the keys a client sees below x, and whether it sees x itself
        const bool x_seen = !ed || ed->seen(px);
        if (ed)
            sum += ed->change(px, false);
        if (sum == offset && x_seen) {
            // x is the key the offset lands on: every shard starts at its count below x
            a = r;
            b = r;
            exact = true;
            break;
        }
        if (sum + (x_seen ? 1 : 0) <= offset) {
            // x and everything below it come before the offset
            a = r;
            a[j] = m + 1;
            low = pivot;
            have_low = true;
            low_change = ed ? ed->change(px, true) : 0;
        } else {
            // the offset lands below x
            b = r;
        }
    }

    int64_t start = 0;
    at.clear();
    at.reserve(k);
    for (size_t i = 0; i < k; ++i) {
        art::raw_iterator it = at_lo[i];
        if (a[i] > 0)
            it.skip(a[i]);
        at.push_back(std::move(it));
        start += a[i];
    }
    if (where) {
        where->key = exact ? pivot : have_low ? low : std::string(lo.chars(), lo.size);
        where->after = !exact && have_low;
    }
    drop = exact ? 0 : offset - start - low_change;
    return true;
}

/*
 * Counting through a chain without walking it - TODO 765.
 *
 * Inside a transaction a shard is a chain: the overlay with the transaction's writes,
 * the snapshot's layers (what other clients changed since BEGINTX, as it was), and
 * the space's own shard at the bottom. The levels above the bottom hold few keys and
 * the bottom holds nearly all of them. The bottom's node counts say how many keys it
 * has in a range, as they do outside a transaction, so only the keys above it need
 * looking at, each one an edit of the bottom: the top level holding it decides
 * whether it's seen, and the bottom may or may not have it too.
 *
 * That only holds when a walk of the bottom sees what its counts say, which is what
 * counts_are_live asks. Otherwise it's the walk, as before.
 */
/** the chain's bottom, when its node counts can stand in for a walk of it; else null */
static shard_ptr countable_bottom(const heap::vector<shard_ptr>& levels) {
    if (levels.empty() || !counts_are_live(levels.back()))
        return {};
    return levels.back();
}

/** the keys in [lo, hi) the levels above the bottom hold, in order, appended to out */
static void chain_edits(const heap::vector<shard_ptr>& levels, art::value_type lo, art::value_type hi,
                        heap::vector<chain_edit>& out) {
    if (levels.size() < 2)
        return;
    const auto& bottom = levels.back();
    heap::vector<art::raw_iterator> each;
    for (size_t i = 0; i + 1 < levels.size(); ++i)
        each.push_back(start_at(levels[i], lo));
    for (art::merge_iterator m(each, hi); m.ok(); m.next()) {
        const auto k = m.key();
        if (k < lo)
            continue;
        art::raw_iterator b(bottom, k);
        chain_edit e;
        e.key.assign(k.chars(), k.size);
        e.seen = m.current().peek_leaf()->live();
        e.below = b.ok() && b.key().compare(k) == 0;
        out.push_back(std::move(e));
    }
}

static int64_t chain_count(const shard_ptr& t, art::value_type lo, art::value_type hi) {
    // an open end goes the long way: the bottom's count needs an iterator at each end
    if (lo.empty() || hi.empty())
        return merged_count(t, lo, hi, false);
    const auto levels = levels_of(t);
    const auto bottom = countable_bottom(levels);
    if (!bottom)
        return merged_count(t, lo, hi, false);
    art::raw_iterator at_lo(bottom, lo);
    int64_t n = keys_before(bottom, at_lo, hi);
    heap::vector<chain_edit> edits;
    chain_edits(levels, lo, hi, edits);
    for (const auto& e : edits)
        n += (e.seen ? 1 : 0) - (e.below ? 1 : 0);
    return n;
}

/*
 * select_start through chains - TODO 765, 770. Where the merge starts so that
 * `offset` keys a client sees in [lo, hi) go by first.
 *
 * Every edit (a key above some bottom) moves the count the bottoms give by its own
 * amount, so select_start searches the bottoms with those added in, and says the key
 * its positions part the keys at. The levels above the bottoms start at that key too,
 * so the merge has the same keys on every level still to come, the bottom's copy of
 * an edit included, and the level above wins it as it always does.
 *
 * It used to binary-search the edits first, with a count in every bottom at each
 * step, and only then call select_start between two of them. That cost twice what a
 * far offset does outside a transaction - TODO 770.
 *
 * `each` comes back with every chain's upper levels first and the bottoms last, so on
 * equal keys an upper level wins, the way the walk's order has it.
 */
static bool select_through_chains(const heap::vector<heap::vector<shard_ptr>>& chains,
                                  art::value_type lo, art::value_type hi, int64_t offset,
                                  heap::vector<art::raw_iterator>& each, int64_t& drop) {
    heap::vector<shard_ptr> bottoms;
    edit_counts ed;
    bottoms.reserve(chains.size());
    for (const auto& chain : chains) {
        bottoms.push_back(chain.back());
        chain_edits(chain, lo, hi, ed.edits);
    }
    ed.index();
    heap::vector<art::raw_iterator> placed;
    select_boundary from;
    if (!select_start(bottoms, lo, hi, offset, placed, drop, &ed, &from))
        return false;                             // past the end of the range
    const art::value_type x{from.key.data(), from.key.size()};
    each.clear();
    for (const auto& chain : chains)
        for (size_t i = 0; i + 1 < chain.size(); ++i) {
            art::raw_iterator it = start_at(chain[i], x);   // overdue keys too - TODO 1128
            if (from.after && it.ok() && it.key().compare(x) == 0)
                it.next();
            each.push_back(std::move(it));
        }
    for (auto& it : placed)
        each.push_back(std::move(it));
    return true;
}

/*
 * range and range_entries, one walk. cb takes the key and the leaf's node, which is
 * only good while cb runs, under the walk's lock - TODO 764.
 */
template<typename F>
static void range_walk(const sharded_store& st, art::value_type lo, art::value_type hi, int64_t limit,
                       const F& cb, int64_t offset) {
    const auto& spc = st.space();
    if (st.ordered_shards()) {
        // this is most of the reason for ordering the shards in the first place.
        //
        // Because the shards are a partition of the key order, the keys come out sorted
        // from walking the shards that overlap [lo, hi) in shard number order and each
        // of those in key order. There is no striation, no merge, nothing collected and
        // nothing sorted: a key is handed to cb as it is found. The walk begins at the
        // shard that owns lo, because nothing below it can hold a key at or above lo,
        // and stops at the first key not below hi, because nothing after that one is
        // either. Those shards are the only ones it holds, each taken as the walk gets to
        // it, so a write elsewhere in the space doesn't hold it up - TODO 703.
        ordered_run run(st);
        if (run.from(lo)) {
            do {
                const auto& t = run.shard(run.top());
                art::raw_iterator i(t, lo);
                if (offset > 0 && counts_are_live(t)) {
                    // a whole shard's worth of the range is skipped by its count, and the
                    // shard the offset lands in is entered with a skip. Only where the
                    // node counts are the live keys - TODO 1127. Elsewhere the walk
                    // below drops them one by one
                    const int64_t here = keys_before(t, i, hi);
                    if (offset >= here) {
                        offset -= here;
                        continue;
                    }
                    i.skip(offset);
                    offset = 0;
                }
                for (; i.ok(); i.next()) {
                    auto k = i.key();
                    if (!(k < hi)) return;
                    if (k < lo) continue;
                    if (!i.current().peek_leaf()->live()) continue;
                    if (offset > 0) {
                        --offset;
                        continue;
                    }
                    cb(k, i.current());
                    if (--limit == 0) return;
                }
            } while (run.more(hi));
            return;
        }
    }
    ks_shared kss(spc->source());
    ks_shared ksl(spc);

    /*
     * A k-way merge across the shards and their versions - TODO 323, 701.
     *
     * Every shard is ordered, so the smallest unseen key overall is the smallest
     * of the shards' current keys: take it, hand it out, advance that shard. A
     * limit costs exactly that many steps, nothing is collected and nothing is
     * sorted.
     *
     * What was here before TODO 323 walked all the shards in lockstep in "striations" -
     * one pass took the next key from each shard - collected the lot unsorted,
     * sorted it at the end and handed out the first `limit`. The invariant it
     * claimed was that after N passes the N globally smallest keys must have been
     * seen, which is true. What it actually broke on was the optimisation on top:
     * the pass counter was jumped forward to however many keys had been collected
     * whenever a key beat everything seen so far, and collecting 347 keys (one
     * per shard) is not the same as holding the 347 smallest. So it stopped
     * early, and `RANGE` over a thousand keys with a limit of 255 came back with
     * 255 keys in order, no duplicates, and four of them missing - filled up from
     * beyond the window instead, which is what made it quiet. It had collected
     * 786 of the 1,000 keys and four of the first 255 were not among them.
     *
     * One merge_iterator does all of it now, over one iterator per shard per level of
     * its chain: every shard's top first, then the level beneath, down to the bottom.
     * A key lives in one shard, so equal keys only come from levels of one shard, and
     * the merge hands out the lowest numbered, the top. A leaf there that isn't live
     * hides the key, and is skipped here. It used to be a heap across shards of one merge per shard's chain,
     * each of which compared every level at every step.
     */
    if (hi.empty())
        return;                 // nothing is below an empty upper bound
    if (ordered_chains(spc)) {
        /*
         * A transaction on a range sharded space - TODO 771. Every level is cut by the
         * same table, so the shards that own lo through hi are walked in order, each
         * through its own chain, as the ordered path above walks them without one. A
         * shard wholly before the offset is skipped by its chain's count, and the one
         * it lands in is searched, so a far offset costs about what a near one does.
         */
        if (auto* log = barch::tx_reading())
            log->saw_range(spc.get(), lo, hi);
        const auto table = spc->routes().get();
        const auto& all = st.shards();
        int64_t drop = offset > 0 ? offset : 0;
        const size_t top = range_index::route(*table, hi);
        for (size_t s = lo.empty() ? 0 : range_index::route(*table, lo); s <= top && s < all.size(); ++s) {
            heap::vector<heap::vector<shard_ptr>> chain{levels_of(all[s])};
            heap::vector<art::raw_iterator> each;
            bool placed = false;
            if (drop > 0) {
                const int64_t here = chain_count(all[s], lo, hi);
                if (drop >= here) {
                    drop -= here;
                    continue;
                }
                // a short offset is cheaper stepped over than searched for - TODO 770
                if (!lo.empty() && drop > 256 && countable_bottom(chain.front())) {
                    if (!select_through_chains(chain, lo, hi, drop, each, drop))
                        return;
                    placed = true;
                }
            }
            if (!placed)
                for (size_t i = 0; i < chain.front().size(); ++i)
                    each.push_back(start_at(chain.front()[i], lo, i + 1 < chain.front().size()));
            for (art::merge_iterator m(each, hi); m.ok(); m.next()) {
                if (!m.current().peek_leaf()->live())
                    continue;
                const auto k = m.key();
                if (k < lo)
                    continue;
                if (drop > 0) {
                    --drop;
                    continue;
                }
                cb(k, m.current());
                if (limit > 0 && --limit == 0)
                    return;
            }
        }
        return;
    }
    heap::vector<art::raw_iterator> each;
    // keys the merge still has to throw away before handing any out
    int64_t drop = offset > 0 ? offset : 0;
    bool placed = false;
    if (drop > 0) {
        bool countable = true;
        for (const auto& t : st.shards()) {
            if (!counts_are_live(t)) {
                countable = false;
                break;
            }
        }
        if (countable) {
            if (!select_start(st.shards(), lo, hi, drop, each, drop))
                return;
            placed = true;
        } else if (!lo.empty() && drop > 256) {
            // in a transaction: the same through each shard's chain - TODO 765. A
            // short offset is cheaper stepped over than searched for
            heap::vector<heap::vector<shard_ptr>> chains;
            chains.reserve(st.shards().size());
            bool bottoms_countable = true;
            for (const auto& t : st.shards()) {
                chains.push_back(levels_of(t));
                if (!countable_bottom(chains.back())) {
                    bottoms_countable = false;
                    break;
                }
            }
            if (bottoms_countable) {
                if (!select_through_chains(chains, lo, hi, drop, each, drop))
                    return;
                placed = true;
            }
        }
    }
    if (!placed) {
        heap::vector<heap::vector<shard_ptr>> chains;
        chains.reserve(st.shards().size());
        size_t depth = 0;
        for (const auto& t : st.shards()) {
            chains.push_back(levels_of(t));
            depth = std::max(depth, chains.back().size());
        }
        each.reserve(chains.size() * depth);
        for (size_t level = 0; level < depth; ++level)
            for (const auto& chain : chains)
                if (level < chain.size())
                    each.push_back(start_at(chain[level], lo, level + 1 < chain.size()));
    }
    // what a transaction walked, for its COMMITTX to check for phantoms - TODO 701
    if (auto* log = barch::tx_reading())
        log->saw_range(spc.get(), lo, hi);
    for (art::merge_iterator m(each, hi); m.ok(); m.next()) {
        if (!m.current().peek_leaf()->live())
            continue;
        const auto k = m.key();
        if (k < lo)
            continue;
        if (drop > 0) {
            --drop;
            continue;
        }
        cb(k, m.current());
        // 0 or less means no limit, which is what the striation walk did too
        if (limit > 0 && --limit == 0)
            return;
    }
}

void sharded_store::range(art::value_type lo, art::value_type hi, int64_t limit,
                          const key_cb& cb, int64_t offset) const {
    range_walk(*this, lo, hi, limit, [&cb](art::value_type k, const art::node_ptr&) { cb(k); }, offset);
}

void sharded_store::range_entries(art::value_type lo, art::value_type hi, int64_t limit,
                                  const entry_cb& cb, int64_t offset) const {
    range_walk(*this, lo, hi, limit, cb, offset);
}

// ---- scan ----

bool sharded_store::open_scan(scan_cursor& cursor) const {
    cursor.space = spc;
    // each shard and every level of its chain, each paged on its own, and in a transaction
    // its snapshot's layers, the whole space walked for its phantom check - TODO 701
    for (size_t i = 0; i < spc->get_shard_count(); ++i)
        for (const auto& s : levels_of(spc->get(i)))
            cursor.shards.push_back(s);
    if (auto* log = barch::tx_reading())
        log->saw_range(spc.get(), {}, {});
    return true;
}

/**
 * walk what is left of the page the cursor is sitting on.
 * @return false if cb asked to stop
 */
static bool scan_page(barch::scan_cursor& cursor, const barch::shard_ptr& shard,
                      const art::scan_spec& spec, const sharded_store::scan_cb& cb) {
    if (!shard) throw_exception<std::runtime_error>("null shard");

    barch::shard_ptr dest = cursor.space->get(shard->get_shard_number());
    if (!dest) throw_exception<std::runtime_error>("scan_page: dest not found");
    const bool is_source = shard != dest;
    // the top's lock takes its whole chain, so every level above this one holds still
    read_lock release(is_source ? dest : nullptr);
    // the levels above this one, the top first - TODO 701
    heap::vector<barch::shard_ptr> above;
    if (is_source)
        for (const auto& s : levels_of(dest)) {
            if (s == shard)
                break;
            above.push_back(s);
        }

    bool keep_going = true;

    // a key from a source is only emitted when no level above has one of its own, a
    // tomb included, or the scan would report it twice, or report a deleted one
    auto emit = [&](const art::leaf* l) {
        for (const auto& s : above)
            if (s->is_present(l->get_key()))
                return;
        keep_going = cb(l->get_key());
    };

    // the position advances past every leaf, matched or not, so a resumed scan does
    // not re-examine what this pass already rejected
    auto advance = [&](const art::leaf* l, uint32_t pos) {
        cursor.pos = pos + l->next_leaf();
        return keep_going;
    };

    if (cursor.pos < cursor.bytes && cursor.page > 0) {
        if (spec.is_match) {
            std::string tmp;
            art::page_iterator_ptr(cursor.buffer.data(), cursor.buffer.size(),
                [&](const art::leaf *l, uint32_t pos) -> bool {
                    if (!l->live()) return advance(l, pos);
                    art::value_type td;
                    if (art::tstring == *l->key()) {
                        td = l->get_clean_key();
                        // get_clean_key steps over the leading type byte but keeps the
                        // stored length, so the trailing terminator is still on the end -
                        // leaving it there stops any pattern anchored at the end of the
                        // key from matching
                        if (td.size) --td.size;
                    } else {
                        // matched by the name the container belongs to, decoded rather
                        // than sliced - see DONE 62
                        tmp = encoded_container_name(l->get_key());
                        if (tmp.empty()) {
                            if (art::is_container_lead(*l->get_key().bytes)) {
                                return advance(l, pos);   // the member index
                            }
                            tmp = encoded_key_as_string(l->get_key());
                        }
                        td = tmp;
                    }

                    if (1 == glob::stringmatchlen(spec.glob_expr, td, 0)) {
                        emit(l);
                    }
                    return advance(l, pos);
                }, cursor.pos);
        } else {
            art::page_iterator_ptr(cursor.buffer.data(), cursor.buffer.size(),
                [&](const art::leaf *l, uint32_t pos) -> bool {
                    if (!l->live()) return advance(l, pos);
                    emit(l);
                    return advance(l, pos);
                }, cursor.pos);
        }
    }
    return keep_going;
}

bool sharded_store::scan(scan_cursor& cursor, const art::scan_spec& spec, const scan_cb& cb) const {
    while (!cursor.shards.empty()) {
        auto t = cursor.shards.back();

        if (t->get_size() == 0) {
            cursor.page = 0;
            cursor.shards.pop_back();
            continue;
        }

        cursor.shard = t->get_shard_number();
        do {
            if (cursor.bytes == 0) {
                cursor.buffer.clear();
                read_lock release(t);
                cursor.bytes = t->page(cursor.page, cursor.buffer);
                cursor.pos = 0;
            }
            if (!scan_page(cursor, t, spec, cb)) {
                // TODO: landing exactly on the limit with no pages left still costs one
                // more call to discover there is nothing further
                return false;
            }
            cursor.page = t->next_page(cursor.page);
            cursor.pos = 0;
            cursor.bytes = 0;
            cursor.buffer.clear();
        } while (cursor.page > 0);

        cursor.shards.pop_back();
    }
    return true;
}

bool sharded_store::leaf_page(size_t shard, size_t& page, const leaf_visit& cb) const {
    auto t = spc->get(shard);
    if (!t || t->get_size() == 0) {
        page = 0;
        return false;
    }
    heap::vector<uint8_t> buffer;
    {
        // the page is copied under the read latch and walked without it, as scan does
        read_lock release(t);
        t->page(page, buffer);
    }
    if (!buffer.empty()) {
        art::page_iterator_ptr(buffer.data(), (unsigned) buffer.size(),
            [&](const art::leaf* l, uint32_t) -> bool {
                if (l->live())
                    cb(*l);
                return true;
            });
    }
    page = t->next_page(page);
    return page > 0;
}

void sharded_store::glob(const art::keys_spec& spec, art::value_type pattern, bool by_value,
                         const leaf_cb& cb) const {
    // deliberately unlocked - each shard copies the page it is matching into a working
    // buffer first, so a leaf is only valid inside cb, and cb runs on worker threads
    auto* log = barch::tx_reading();
    if (!log) {
        for (const auto& shard : shards()) {
            shard->glob(spec, pattern, by_value, cb);
        }
        return;
    }
    /*
     * Inside a transaction - TODO 701: each shard held for reading, which takes the space
     * beneath it too, so no write moves a key from the space into a layer halfway through
     * its walk. The whole space counts as walked for COMMITTX's phantom check.
     */
    log->saw_range(spc.get(), {}, {});
    for (const auto& shard : shards()) {
        read_lock release(shard);
        shard->glob(spec, pattern, by_value, cb);
    }
}

}
