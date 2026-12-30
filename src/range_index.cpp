//
// Created by teejip on 8/2/26.
//
// Ordered range sharding. The algorithm here was settled in
// test/rangeshard_prototype.cpp before any of it was written against real shards - see
// the class comment in range_index.h for what it established and DONE 31 for what this
// had to settle on top of it.
//

#include "range_balance.h"
#include "range_index.h"

#include <algorithm>
#include <thread>

#include "art/iterator.h"
#include "configuration.h"
#include "leaf_state.h"
#include "lzr_log.h"

namespace barch {

size_t get_range_shard_budget() {
    return 64;
}

double get_range_shard_tolerance() {
    return 1.25;
}

/** how many bytes of key and value one repartition pass may hold copies of at a time */
static constexpr size_t repartition_batch_bytes = 8ull * 1024 * 1024;

// ---- the table ---------------------------------------------------------------------

range_index::range_index() : current(std::make_shared<const table>()) {
}

static bool by_key(const range_index::entry& a, const range_index::entry& b) {
    return a.value() < b.value();
}

static range_index::entry make_entry(art::value_type key, size_t shard) {
    range_index::entry e;
    route_key(key).to_vector(e.key);
    e.shard = shard;
    return e;
}

size_t range_index::upper(const table& t, art::value_type key) {
    auto k = route_key(key);
    auto it = std::upper_bound(t.begin(), t.end(), k,
                               [](art::value_type a, const entry& e) { return a < e.value(); });
    return (size_t) (it - t.begin());
}

size_t range_index::route(const table& t, art::value_type key) {
    size_t at = upper(t, key);
    if (!at) return 0;               // below every boundary: the span open at the bottom
    return t[at - 1].shard;
}

void range_index::publish(const std::shared_ptr<table>& t) {
#if BARCH_HAS_ATOMIC_SHARED_PTR
    current.store(t, std::memory_order_release);
#else
    std::atomic_store_explicit(&current, table_ptr(t), std::memory_order_release);
#endif
}

// ---- reading the shards -------------------------------------------------------------

/** the shard's own smallest key, or an empty value if it has none */
static art::value_type shard_minimum(const shard_ptr& s) {
    auto m = s->raw_minimum();
    if (!m.is_leaf) return {};
    return m.const_leaf()->get_key();
}

static art::value_type shard_maximum(const shard_ptr& s) {
    auto m = s->raw_maximum();
    if (!m.is_leaf) return {};
    return m.const_leaf()->get_key();
}

bool range_index::partitioned(const heap::vector<shard_ptr>& shards) {
    art::value_type previous_max{};
    for (const auto& s : shards) {
        auto lo = shard_minimum(s);
        if (lo.empty()) continue;               // an empty shard breaks nothing
        if (!previous_max.empty() && !(route_key(previous_max) < route_key(lo))) {
            return false;
        }
        previous_max = shard_maximum(s);
    }
    return true;
}

bool range_index::rebuild(const heap::vector<shard_ptr>& shards) {
    auto t = std::make_shared<table>();
    t->reserve(shards.size());
    for (size_t s = 1; s < shards.size(); ++s) {
        auto lo = shard_minimum(shards[s]);
        if (lo.empty()) continue;               // shard 0 has no entry, and nor does an
        t->push_back(make_entry(lo, s));        // empty shard: it owns nothing yet
    }
    // if the shards are a partition these are already in key order. Sorting anyway
    // costs nothing at this size and keeps the table well formed even when they are
    // not, so that a route is at worst wrong rather than undefined
    bool ordered = std::is_sorted(t->begin(), t->end(), by_key);
    std::sort(t->begin(), t->end(), by_key);
    publish(t);
    return ordered && partitioned(shards);
}

void range_index::refresh(const heap::vector<shard_ptr>& shards, size_t a, size_t b) {
    auto old = get();
    auto t = std::make_shared<table>();
    t->reserve(old->size() + 2);
    for (const auto& e : *old) {
        if (e.shard != a && e.shard != b) t->push_back(e);
    }
    for (size_t s : {a, b}) {
        if (s == 0) continue;
        auto lo = shard_minimum(shards[s]);
        if (lo.empty()) continue;
        t->push_back(make_entry(lo, s));
    }
    std::sort(t->begin(), t->end(), by_key);
    publish(t);
}

// ---- moving keys --------------------------------------------------------------------

// ---- the sweep ----------------------------------------------------------------------

/**
 * a shard with pull sources is left alone.
 *
 * Its contents are not all its own - a key it answers for may live upstream, and a
 * delete against it leaves a tombstone rather than removing anything - so neither its
 * size nor its minimum means what the algorithm here needs them to mean.
 */
static bool moveable(const heap::vector<shard_ptr>& shards) {
    for (const auto& s : shards) {
        if (s->sources()) return false;
    }
    return true;
}

range_index::sweep_result range_index::sweep(const heap::vector<shard_ptr>& shards,
                                             size_t budget, double tolerance,
                                             size_t max_sheds, const std::function<bool()>& held) {
    sweep_result r;
    const size_t n = shards.size();
    if (n < 2 || !moveable(shards)) return r;

    auto tree_size = [&](size_t s) -> size_t { return shards[s]->get_tree_size(); };

    while (r.sheds < max_sheds) {
        size_t total = 0;
        size_t cur = 0, least = 0;
        for (size_t i = 0; i < n; ++i) {
            total += tree_size(i);
            if (tree_size(i) > tree_size(cur)) cur = i;
            if (tree_size(i) < tree_size(least)) least = i;
        }
        if (!total) return r;
        double average = (double) total / (double) n;

        // the tolerance is a band around the average, not a ceiling over it, and the
        // second half of that is not decoration. A ceiling alone is satisfied by most of
        // the shards sitting at exactly the ceiling and the last one or two holding
        // almost nothing - the arithmetic works out and the space measures balanced with
        // a fraction of its shards unused, which is the whole point of having them
        bool over = (double) tree_size(cur) > tolerance * average;
        bool under = (double) tree_size(least) < average / tolerance;
        if (!over && !under) {
            return r;                        // balanced: nothing left to do
        }
        // start where a shed can happen, not at the first largest shard, which
        // may have only an equal neighbour - see range_balance.h, TODO 421
        cur = shed_start(n, tree_size);
        if (cur == n) {
            return r;                        // no neighbours far enough apart to move
        }

        // cascade away from the largest shard. Each hop looks at where it just pushed
        // keys, because that is the shard that may now be over in turn.
        //
        // A hop is not conditional on the shard being over the threshold, only on its
        // neighbour being meaningfully smaller. A cascade that stopped at the first
        // shard under the threshold would never reach the ones past it, which is how a
        // space ends up balanced at the bottom and empty at the top. The half way rule
        // below is what stops it: once two neighbours are within a key of each other
        // there is nothing to take, so the cascade ends on its own
        bool progressed = false;
        for (size_t step = 0; step < n && r.sheds < max_sheds; ++step) {
            bool up_ok = cur + 1 < n;
            bool down_ok = cur > 0;
            if (!up_ok && !down_ok) break;
            bool up = up_ok && (!down_ok || tree_size(cur + 1) <= tree_size(cur - 1));
            size_t other = up ? cur + 1 : cur - 1;

            // meet the neighbour half way rather than shedding down to the threshold:
            // the prototype found the latter costs moves quadratic in the shard count
            if (tree_size(cur) <= tree_size(other) + 1) break;
            size_t take = std::min(budget, (tree_size(cur) - tree_size(other)) / 2);
            if (take == 0) break;

            size_t moved = 0;
            {
                // in shard order, which is the order every other lock over more than
                // one shard of a space is taken in
                size_t lo = std::min(cur, other), hi = std::max(cur, other);
                storage_release a(shards[lo]);
                storage_release b(shards[hi]);
                // counted before `held` is asked, both seq_cst, so a hold taken now
                // either stops this shed or sees it in settle() and waits - TODO 771
                struct counted {
                    std::atomic<int>& n;
                    explicit counted(std::atomic<int>& n) : n(n) { n.fetch_add(1, std::memory_order_seq_cst); }
                    ~counted() { n.fetch_sub(1, std::memory_order_seq_cst); }
                } going(shedding);
                // asked under the locks, so a DEPENDS that took the space before this
                // pair is seen here, and one after it waits for the move - TODO 716.
                // On either side: this space a source now, or a dependant since the
                // sweep began
                if ((held && held()) || shards[lo]->sources() || shards[hi]->sources()) return r;
                // refresh even if move_keys throws mid-batch so rindex matches what moved - TODO 1181
                struct sync_routes {
                    range_index* self;
                    const heap::vector<shard_ptr>& shards;
                    size_t lo, hi;
                    size_t& moved;
                    ~sync_routes() {
                        if (moved) self->refresh(shards, lo, hi);
                    }
                } sync{this, shards, lo, hi, moved};
                leaf_state::move_from_end(shards[cur], shards[other], take, up,
                                          repartition_batch_bytes, moved);
            }
            // the locks are dropped here on purpose: a sweep with a lot to do would
            // otherwise hold two shards still for all of it
            ++r.sheds;
            r.moved += moved;
            if (!moved) break;
            progressed = true;
            cur = other;
        }
        if (!progressed) {
            return r;               // out of balance but unable to shed any further
        }
    }
    r.balanced = false;             // ran out of sheds with work still to do
    return r;
}

// ---- repartition --------------------------------------------------------------------

/**
 * boundaries that would divide the space into `n` roughly equal parts, from a sample.
 *
 * An exact answer needs the whole key space in order, which is the thing we do not have
 * and cannot afford to build. A sample gets the boundaries close, every key still lands
 * on the right side of whatever boundaries are chosen - so the result is a correct
 * partition either way - and the sweep polishes the balance afterwards.
 */
static heap::vector<heap::vector<uint8_t>> sample_boundaries(
        const heap::vector<shard_ptr>& shards, size_t n) {
    static constexpr size_t max_samples_per_shard = 4096;
    heap::vector<heap::vector<uint8_t>> sample;
    for (const auto& s : shards) {
        size_t size = s->get_tree_size();
        if (!size) continue;
        // seeded from the shard's own minimum rather than art::raw_iterator's one argument
        // form, which leaves its trace empty and walks nothing - see TODO 31
        auto first = shard_minimum(s);
        if (first.empty()) continue;
        size_t stride = std::max<size_t>(1, size / max_samples_per_shard);
        size_t at = 0;
        for (art::raw_iterator i(s, first); i.ok(); i.next()) {
            if (at++ % stride) continue;
            heap::vector<uint8_t> k;
            route_key(i.key()).to_vector(k);
            sample.push_back(std::move(k));
        }
    }
    auto key_lt = [](const heap::vector<uint8_t>& a, const heap::vector<uint8_t>& b) {
        const uint32_t na = static_cast<uint32_t>(a.size());
        const uint32_t nb = static_cast<uint32_t>(b.size());
        const uint32_t n = na < nb ? na : nb;
        const int cmp = n ? std::memcmp(a.data(), b.data(), n) : 0;
        return cmp != 0 ? cmp < 0 : na < nb;
    };
    std::sort(sample.begin(), sample.end(), key_lt);
    heap::vector<heap::vector<uint8_t>> out;
    if (sample.size() < n) return out;
    for (size_t s = 1; s < n; ++s) {
        auto at = sample[(sample.size() * s) / n];
        if (out.empty() || key_lt(out.back(), at)) out.push_back(at);
    }
    return out;
}

size_t range_index::repartition(const heap::vector<shard_ptr>& shards) {
    const size_t n = shards.size();
    if (n < 2 || !moveable(shards)) return 0;

    auto bounds = sample_boundaries(shards, n);
    auto t = std::make_shared<table>();
    for (size_t i = 0; i < bounds.size(); ++i) {
        entry e;
        e.key = bounds[i];
        e.shard = i + 1;
        t->push_back(std::move(e));
    }

    size_t moved = 0;
    try {
        leaf_state::move_routed(shards,
                                [&t](art::value_type k) { return route(*t, k); },
                                repartition_batch_bytes, moved);
    } catch (...) {
        // Earlier batches may have moved keys; refresh routes if partitioned - TODO 1195.
        if (moved) {
            try { rebuild(shards); } catch (...) {}
        }
        throw;
    }
    rebuild(shards);
    return moved;
}

void range_index::settle() const {
    while (shedding.load(std::memory_order_seq_cst) > 0)
        std::this_thread::yield();
}

// ---- fitting the shards to a table ------------------------------------------------

size_t range_index::fit(const heap::vector<shard_ptr>& shards, const table_ptr& t) {
    const size_t n = shards.size();
    if (n < 2) {
        publish(std::const_pointer_cast<table>(t));
        return 0;
    }
    size_t moved = 0;
    try {
        leaf_state::move_routed(shards,
                                [&t](art::value_type k) { return route(*t, k); },
                                repartition_batch_bytes, moved);
    } catch (...) {
        // Earlier batches may have moved keys; refresh routes if partitioned - TODO 1195.
        if (moved) {
            try { rebuild(shards); } catch (...) {}
        }
        throw;
    }
    // publish only once every shard fits `t`: if a move throws OOM partway, a retry
    // still sees rindex.get() != t and finishes moving the rest - TODO 1181
    publish(std::const_pointer_cast<table>(t));
    return moved;
}

}
