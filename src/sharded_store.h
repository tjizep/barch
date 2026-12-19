//
// Created by teejip on 8/1/26.
//

#ifndef BARCH_SHARDED_STORE_H
#define BARCH_SHARDED_STORE_H

#include <functional>

#include "art/art.h"
#include "art/iterator.h"
#include "key_space.h"
#include "keyspace_locks.h"
#include "plain_value.h"

namespace barch {

    /**
     * What a script's explicit lock is holding on this thread, so nothing takes it
     * again - see TODO 98 F6.
     *
     * The shard mutex is not recursive, so an implicit acquire inside an explicit hold
     * is EDEADLK on the calling thread rather than a slower path. Every place that
     * takes a shard lock asks here first and skips its own acquire when the shard is
     * already held.
     *
     * Thread local, which is only sound because a locked region forbids yielding: a
     * call that cannot yield cannot park, and a call that cannot park never comes back
     * on another thread. Nothing outside a locked region ever sets it, so every
     * ordinary command reads it clear and behaves exactly as it did.
     */
    struct shard_hold {
        /** the space the hold is on, null when nothing is held */
        const void* space{nullptr};
        /** the one shard held, or null when the whole space is */
        const void* shard{nullptr};
        bool all{false};
        /**
         * Or these, a commit's: the shards of the keys it read and writes - TODO 773.
         * One outside them isn't a conflict here, it's just taken the ordinary way.
         */
        const heap::vector<const void*>* some{nullptr};

        static shard_hold& current();

        /** is this shard covered by what is already held here */
        [[nodiscard]] bool covers(const void* sp, const void* sh) const {
            if (!space || space != sp) return false;
            if (some)
                return std::find(some->begin(), some->end(), sh) != some->end();
            return all || shard == sh;
        }
        /** is a hold on this space in force but not covering this shard */
        [[nodiscard]] bool conflicts(const void* sp, const void* sh) const {
            return space && space == sp && !all && !some && shard != sh;
        }
    };

    /**
     * Raised when a locked region reaches a second shard - see TODO 98 F6.
     *
     * One shard or all of them, never an arbitrary subset, because two scripts each
     * holding one shard and wanting the other is a deadlock nothing can get out of.
     * A script that wants two keys atomically can put them in one container, which
     * routes them to a single shard by name.
     */
    struct cross_shard_lock : std::runtime_error {
        explicit cross_shard_lock(const std::string& what) : std::runtime_error(what) {}
    };

    /** the check every acquire makes: skip if held, throw if it would be a second one */
    bool shard_already_held(const void* space, const void* shard);

    /**
     * The keys in this shard a client can see: its size less its meta keys -
     * TODO 548. DBSIZE counted the dictionary, and now HTTP sessions, which every
     * walk hides. The caller holds at least the shard's read latch. In an
     * unordered shard the hash is the set of keys and meta keys can't be counted
     * without a walk, so there they're still counted.
     */
    uint64_t visible_keys_holding_lock(const shard_ptr& t);

    /**
     * A view over the shards of one key space, and the only place that should know a
     * key space is sharded at all.
     *
     * Three things used to be spread across every command that touched storage, and
     * live here instead:
     *
     *  - routing. which shard owns a key. commands used to call kspace()->get(key)
     *    themselves.
     *  - fan out and cross shard ordering. a minimum is per shard, so the global
     *    minimum is a reduction over all of them; a range has to merge N ordered
     *    streams. every command that needed this open coded the loop.
     *  - locking. each operation takes the lock it needs, for exactly as long as it
     *    needs it. this is per operation and deliberately not uniform: a point read
     *    locks one shard, an ordered scan locks the whole space because it walks all
     *    of them, and glob locks nothing because it copies pages to a working buffer
     *    before matching.
     *
     * Lifetime rule for callbacks: a key or leaf handed to a callback is borrowed from
     * a leaf inside a shard, and stays valid only for the duration of the callback.
     * The lock that keeps it alive is released when the operation returns. Copy it if
     * it needs to outlive the call. This is why the ordered operations below take a
     * callback rather than returning a value_type - returning one would hand back a
     * pointer to memory the caller no longer holds a lock on.
     *
     * The class is a value, cheap to construct, and meant to be made per call. It is
     * left open on purpose: shard_for() and shards() are the two routing primitives
     * every operation here is composed from, so a later stateful implementation -
     * one that keeps a routing table for remote shards, or carries a transaction or a
     * scan cursor across calls - can override those two and inherit the rest.
     *
     * Overriding those two is not enough if a key can change shard. Hash routing
     * is a function of the key. Range routing is state: the table, and which
     * shard holds which key, change while the space runs. SAVE, LOAD, RELOAD and
     * SAVEALL freeze that state when key_space::is_stateful_sharding() is true
     * (DONE 70, 71, 72). A new method that can move a key returns true there
     * and inherits the four freezes.
     */
    /**
     * Where a scan has got to.
     *
     * Ownership is split on purpose, and this is the split:
     *
     *  - the *lifetime* is the connection's. A scan spans commands, so something has to
     *    hold this between them, and how many a connection may keep open, what they
     *    cost, and when they are dropped is connection level accounting. caller keeps a
     *    collection of these and answers CLIENT INFO and CLIENT CLEAR_ITERS from it.
     *  - the *content* is sharding state - which shards are left to walk, which page of
     *    the current one, and the copy of that page being read - so only sharded_store
     *    touches these fields. caller stores it and never looks inside.
     */
    struct scan_cursor {
        size_t shard{};
        size_t page{};
        size_t pos{};
        size_t bytes{};
        size_t id{};
        key_space_ptr space{};
        heap::vector<shard_ptr> shards{};
        heap::vector<uint8_t> buffer{};

        /** what this cursor costs: the page copy dominates, the shard list is pointers */
        [[nodiscard]] size_t memory() const {
            return sizeof(scan_cursor)
                 + buffer.capacity() * sizeof(uint8_t)
                 + shards.capacity() * sizeof(shard_ptr);
        }
    };
    typedef std::shared_ptr<scan_cursor> scan_cursor_ptr;

    class sharded_store {
    public:
        // borrowed for the duration of the call - see the lifetime rule above
        typedef std::function<void(art::value_type key)> key_cb;
        typedef std::function<bool(const art::leaf& l)> leaf_cb;
        typedef std::function<void(const art::node_ptr& found)> node_cb;
        typedef std::function<art::node_ptr(const art::node_ptr& leaf)> updater_fn;
        typedef std::function<void(const shard_ptr& shard)> shard_fn;

        explicit sharded_store(key_space_ptr space);
        /**
         * Borrows `space` instead of copying it. The caller keeps `space` alive and
         * unchanged for this store's whole life, which a command's own
         * `call.kspace()` is for that command. A copy of the pointer bumps one count
         * every connection shares, and on GET that was a top cost - TODO 842.
         */
        struct borrow_t {};
        static constexpr borrow_t borrow{};
        sharded_store(const key_space_ptr& space, borrow_t);
        virtual ~sharded_store() = default;

        // a copy always owns its pointer, so it can outlive what was borrowed
        sharded_store(const sharded_store& o);
        sharded_store& operator=(const sharded_store&) = delete;

        [[nodiscard]] const key_space_ptr& space() const { return spc; }
        [[nodiscard]] size_t shard_count() const;
        [[nodiscard]] size_t size() const;

        // ---- routing primitives: everything below is built from these two ----

        /** the shard that owns key */
        [[nodiscard]] virtual shard_ptr shard_for(art::value_type key) const;
        /** shard_for(key) with its barch::key_hash taken already - TODO 849 */
        [[nodiscard]] shard_ptr shard_for(art::value_type key, uint64_t kh) const;
        /**
         * shard_for(key, kh) borrowed, not copied - TODO 854. Good while the space is
         * held: a live space never swaps its shard objects.
         */
        [[nodiscard]] shard_ref shard_ref_for(art::value_type key, uint64_t kh) const;
        /** every shard in the space, in shard number order */
        [[nodiscard]] virtual const heap::vector<shard_ptr>& shards() const;

        /**
         * true when shard number and key order agree - a range sharded space with no
         * pull source. The ordered operations below then walk shards rather than
         * merging them, and can stop at the first shard that cannot contribute.
         */
        [[nodiscard]] bool ordered_shards() const;

        // ---- single key ----

        /**
         * find key and hand the leaf to cb under a read lock on its shard. cb is not
         * called if the key is absent, is a tombstone, or the shard's bloom filter
         * rules it out.
         * @return true if cb was called
         */
        bool search(art::value_type key, const node_cb& cb) const;
        /**
         * The live value of a key, as written - TODO 1126. cb gets the plain value
         * and the leaf under the shard's read lock. It is not called for an absent,
         * tombed or expired key: shard::search hides those. A compressed value is
         * decompressed. Readers that want the value ask here, not search().
         * @return true if cb was called
         */
        template<typename F>
        bool read_live(art::value_type key, F&& cb) const {
            return search(key, [&cb](const art::node_ptr& n) { cb(plain_value(n), n); });
        }
        /** search() with the key's hash and its first route taken already - TODO 851 */
        bool search(art::value_type key, uint64_t kh, shard_ptr t, const node_cb& cb) const;
        /** search() on a borrowed shard, from shard_ref_for - TODO 854 */
        bool search(art::value_type key, uint64_t kh, shard_ref t, const node_cb& cb) const;
        /** search() without std::function or duplicate const_leaf() - TODO 1026 */
        typedef void (*leaf_node_fn)(void* ctx, const art::leaf* l, const art::node_ptr& r);
        bool search_leaf(art::value_type key, uint64_t kh, shard_ref t, leaf_node_fn cb, void* ctx) const;
        /**
         * the same read, keeping the difference `search` throws away.
         *
         * A tomb is a *cached* miss - a foreign source was asked and had nothing - and
         * that is a different fact from a key nobody has looked for. `search` answers
         * false for both, which is right for a command that only wants the value and
         * wrong for anything that wants to know why there isn't one. See TODO 148.
         */
        enum class read_state { absent, tombed, present };
        [[nodiscard]] read_state search_state(art::value_type key, const node_cb& cb) const;
        typedef std::function<void(size_t i, read_state, const art::node_ptr&)> state_cb;
        /**
         * search_state for many keys, locked as with_keys_read locks them. cb runs
         * under those locks, once for each key and in key order. The node is only
         * there when the state is present. TODO 960
         */
        void search_states(const art::value_type* keys, size_t n, const state_cb& cb) const;
        typedef std::function<void(art::value_type)> value_cb;
        /**
         * search_state for a range cursor - TODO 962. cb gets the plain value under the
         * lock. A read beneath an overlay takes the snapshot's value and keeps nothing:
         * the cursor recorded its range when it opened.
         */
        [[nodiscard]] read_state read_through(art::value_type key, const value_cb& cb) const;

        /** true if key is present. does not read the value */
        [[nodiscard]] bool exists(art::value_type key) const;

        /** insert or replace, under a write lock on the owning shard */
        bool insert(const art::key_options& opts, art::value_type key, art::value_type value,
                    bool update, const art::NodeResult& fc);

        /** insert only if absent, under a write lock on the owning shard */
        bool add(const art::key_options& opts, art::value_type key, art::value_type value,
                 const art::NodeResult& fc);

        /** remove key, under a write lock on the owning shard */
        bool remove(art::value_type key, const art::NodeResult& fc);

        /** replace the leaf for key with whatever updater returns */
        bool update(art::value_type key, const updater_fn& updater);

        // ---- multi step escape hatch ----
        //
        // route once, take the lock once, and run fn with the owning shard. for
        // sequences that must not drop the lock in between - a read followed by a
        // conditional write, say. prefer the single operations above when one step
        // is enough: these hand out a shard, and a caller holding one is back to
        // knowing about sharding.

        void with_key_write(art::value_type key, const shard_fn& fn);
        /** the shards owning two keys, write locked in shard number order - see keyspace_locks.h */
        typedef std::function<void(const shard_ptr& a, const shard_ptr& b)> two_shard_fn;
        void with_two_keys_write(art::value_type a, art::value_type b, const two_shard_fn& fn);
        void with_key_read(art::value_type key, const shard_fn& fn) const;
        /**
         * fn(i, shard) for each keys[i], in key order, under a read lock on the
         * shard that owns it - with_key_read for many keys. It takes each shard's
         * lock once for a run of keys, in shard number order, and starts every
         * key's reads before the first search, so the misses overlap. Where that
         * isn't safe - a locked region, a shard with sources, a key that moved -
         * it is with_key_read for each key. TODO 827
         */
        typedef std::function<void(size_t i, const shard_ptr& shard)> key_shard_fn;
        void with_keys_read(const art::value_type* keys, size_t n, const key_shard_fn& fn) const;

        // ---- held locks ----
        //
        // when the lock has to span a whole command - one with several exits, or one
        // that registers a blocking callback before it returns - a callback scope will
        // not do. these hand back a guard to hold instead. routing and the choice of
        // lock still happen here; only the extent is the caller's.

        typedef ordered_lock<storage_release> write_guard;
        typedef ordered_lock<read_lock> read_guard;

        /**
         * the shard that owns a key, with a lock held on it for as long as this lives.
         * dereferences to the shard, so a body written against a routed shard needs no
         * change - only the two lines that used to route and lock by hand.
         */
        template<typename Guard>
        struct locked_shard {
            shard_ptr shard{};
            Guard guard{};
            locked_shard() = default;
            locked_shard(shard_ptr s, Guard g) : shard(std::move(s)), guard(std::move(g)) {}
            locked_shard(locked_shard&&) = default;
            locked_shard& operator=(locked_shard&&) = default;
            locked_shard(const locked_shard&) = delete;
            locked_shard& operator=(const locked_shard&) = delete;
            const shard_ptr& operator->() const { return shard; }
            const shard_ptr& ptr() const { return shard; }
            // implicit, so it passes anywhere the routed shard used to
            operator const shard_ptr&() const { return shard; }
            bool null() const { return !shard; }
        };
        typedef locked_shard<write_guard> write_locked_shard;
        typedef locked_shard<read_guard> read_locked_shard;

        /** route to key's shard and write lock it, handing back both */
        [[nodiscard]] write_locked_shard write_locked(art::value_type key) const;
        /** route to key's shard and read lock it, handing back both */
        [[nodiscard]] read_locked_shard read_locked(art::value_type key) const;

        /** write lock the shard that owns key */
        [[nodiscard]] write_guard lock_key_write(art::value_type key) const;
        /** write lock every shard in the space, in shard order */
        [[nodiscard]] write_guard lock_space_write() const;
        /** read lock every shard in the space, in shard order */
        [[nodiscard]] read_guard lock_space_read() const;

        // ---- containers ----
        //
        // a hash, ordered set or list keeps every member on the shard that owns the
        // container key, because members are composite keys built from it. so a
        // command that touches many members of one container routes once and takes one
        // lock. these are with_key_* named for that intent, and routing must be done
        // on the same bytes every time or members would scatter across shards.

        void with_container_write(art::value_type container, const shard_fn& fn);
        void with_container_read(art::value_type container, const shard_fn& fn) const;

        // ---- whole space ----
        //
        // per shard lifecycle operations - load, save, clear, transaction boundaries.
        // the lock is named in the call so the choice is visible at the call site.

        /** fn for every shard, unlocked: for operations that lock internally or need none */
        void each_shard(const shard_fn& fn) const;
        /** fn for every shard, each under its own write lock */
        void each_shard_write(const shard_fn& fn) const;
        /** fn for every shard, each under its own read lock */
        void each_shard_read(const shard_fn& fn) const;
        /**
         * How many keys a client can see in the space: DBSIZE's answer, and
         * barch.store.size()'s. Each shard is read under its read lock, because
         * a write updates the size and tombstone counters one after the other
         * and a read between the two is wrong - TODO 602. Inside a locked region
         * on one shard this throws cross_shard_lock, like any other read that
         * reaches a second shard.
         */
        [[nodiscard]] int64_t visible_size() const;
        /**
         * Each shard's visible keys, meta keys left out, added up: what SPACES,
         * SIZEALL and INFO's barch_keys report. Unlike visible_size a chain
         * isn't merged. A range sharded space is held together while it's
         * counted, as visible_size holds it - TODO 862.
         */
        [[nodiscard]] uint64_t shard_keys() const;
        /** fn for every shard, one thread per shard, unlocked. for bulk load and save */
        void each_shard_parallel(const shard_fn& fn) const;
        /**
         * save every shard, then checkpoint and trim the change log if they all
         * saved. Every shard is read locked for it when the sharding is stateful,
         * so a key can't be moved from a saved shard into an unsaved one. What
         * SAVE runs, and what a range-sharded space's maintenance runs in place of
         * the per-shard interval save - TODO 462. Returns how many shards failed.
         */
        size_t save_space() const;
        /**
         * Freeze every shard at one moment, under one short space write lock, and
         * the change log's mark with it when `mark` isn't null - TODO 465, 480.
         * Waits out another freeze. false, with nothing frozen, when a transaction
         * is open: its CoW maps are its own. Each frozen shard then needs
         * write_frozen or send_frozen, which merge and let go.
         *
         * `crossed`, when not null, gets the space's cross shard write count at
         * the same moment, which is what the files will hold - TODO 519.
         */
        bool freeze_space(uint64_t* mark, uint64_t* crossed = nullptr) const;
        /**
         * Empty every shard, and say so in the change log - TODO 478. FLUSHDB and
         * FLUSHALL. The record goes in before anything is cleared, under every
         * shard's write latch, so the log has the clear exactly where it happened
         * and a log that refuses it leaves the space as it was. Throws what the
         * log throws.
         */
        void clear_space() const;

        // ---- ordered fan out ----
        //
        // these reduce a per shard answer to a global one, and hold a shared lock
        // over the whole space while they do, because they read every shard.

        /** smallest key in the space */
        bool minimum(const key_cb& cb) const;
        /** largest key in the space */
        bool maximum(const key_cb& cb) const;
        /**
         * largest key strictly less than bound.
         *
         * `maximum` cannot answer this: it takes each shard's tree maximum, and if
         * that is past the bound there is no way back from it. An iterator can, being
         * a lower bound - position at the bound and step back once. See TODO 98 F4,
         * where it is what lets MAX answer a user who may not see the function range,
         * which sits at the top of the key order.
         */
        bool maximum_below(art::value_type bound, const key_cb& cb) const;
        /** first key not less than key */
        bool lower_bound(art::value_type key, const key_cb& cb) const;
        /** first key greater than key */
        bool upper_bound(art::value_type key, const key_cb& cb) const;

        /** number of keys in [lo, hi) */
        [[nodiscard]] int64_t count(art::value_type lo, art::value_type hi) const;

        /**
         * keys in [lo, hi) in ascending order, at most limit of them, or all of them
         * when limit is negative. cb is called under a shared lock on the space.
         *
         * `offset` leaves out that many keys from the start of the range first. Where
         * the node counts can be trusted - no pull source, no tombstones - it gets
         * there with iterator::skip rather than walking. See TODO 369.
         */
        void range(art::value_type lo, art::value_type hi, int64_t limit, const key_cb& cb,
                   int64_t offset = 0) const;
        /**
         * range, with the leaf of each key as well, for a caller that wants the value
         * from the same walk - TODO 764. The node is only good while cb runs.
         */
        typedef std::function<void(art::value_type key, const art::node_ptr& leaf)> entry_cb;
        void range_entries(art::value_type lo, art::value_type hi, int64_t limit, const entry_cb& cb,
                           int64_t offset = 0) const;

        /**
         * glob match over keys, or over values when by_value is set, calling cb for
         * each match. takes no lock: the shards copy each page to a working buffer
         * before matching, so a leaf handed to cb is valid only inside the callback.
         * cb runs on worker threads and must serialise itself.
         */
        void glob(const art::keys_spec& spec, art::value_type pattern, bool by_value,
                  const leaf_cb& cb) const;

        // ---- scan ----

        /** false to stop the scan here; the cursor keeps its place for the next call */
        typedef std::function<bool(art::value_type key)> scan_cb;

        /**
         * point a fresh cursor at every shard of the space, and at each shard's pull
         * sources, which are walked as separate shards and de-duplicated against the
         * shard that shadows them.
         * @return false if the space and its source disagree on shard count
         */
        bool open_scan(scan_cursor& cursor) const;

        /**
         * walk on from wherever the cursor is, handing each key to cb, and stopping
         * either when cb says so or when the shards run out.
         * @return true when the scan is finished and the cursor can be dropped
         */
        bool scan(scan_cursor& cursor, const art::scan_spec& spec, const scan_cb& cb) const;

        /**
         * One page of a shard's live leaves, as SCAN walks them: everything present
         * for the whole walk is seen at least once, and a leaf may be seen twice -
         * TODO 612. Expired, deleted and tombstoned leaves are left out. The leaf is
         * only valid inside `cb`. Start at page 0; false once the shard is done.
         */
        typedef std::function<void(const art::leaf& l)> leaf_visit;
        bool leaf_page(size_t shard, size_t& page, const leaf_visit& cb) const;

    protected:
        key_space_ptr owned{};   // empty when borrowed
        const key_space_ptr& spc;
    };

    /**
     * merge a shard with its pull sources into one ordered stream from lower
     */
    art::merge_iterator make_merged(const shard_ptr& shard, art::value_type lower);

    /**
     * The keys a read sees in one shard, in order, from `from` on - TODO 1127. The
     * shard's chain is merged, so a tomb or an overdue key above still hides the key
     * below it, and then only live leaves are handed out. An empty `from` starts at
     * the smallest key of any level. cb answers false to stop. The caller holds the
     * shard. MIN, MAX, LB, UB, COUNT and RANDOMKEY all walk through here.
     */
    typedef std::function<bool(art::value_type key, const art::node_ptr& n)> live_cb;
    void live_keys(const shard_ptr& shard, art::value_type from, const live_cb& cb);

    /** node counts equal what live_keys would count: no tombs, source or expiry */
    bool counts_are_live(const shard_ptr& shard);
}

#endif //BARCH_SHARDED_STORE_H
