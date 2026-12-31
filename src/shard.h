//
// Created by teejip on 10/14/25.
//

#ifndef BARCH_SHARD_H
#define BARCH_SHARD_H
/**
 * a barch shard
 */
#include <algorithm>
#include <cstdlib>
#include <atomic>
#include "art/art.h"
#include "abstract_shard.h"
#include "tx_versions.h"
#include "tx_locks.h"
#include "merge_options.h"
#include "range_index.h"   // BARCH_HAS_ATOMIC_SHARED_PTR
#include "overflow_hash.h"
#include "key_hash.h"
#include "vector_stream.h"
#include "memory_limit.h"
#include <condition_variable>
#include <memory>
#include <mutex>
#include <unordered_map>
#include "block_core.h"

namespace barch::scratch { template<typename K> class set; }
namespace barch {
    using namespace art;
    struct query_pair {
        query_pair(abstract_leaf_pair * leaves) : leaves(leaves) {}//, key(key) , value_type key
        query_pair() = default;
        query_pair& operator=(const query_pair&) = default;
        query_pair(const query_pair&) = default;
        abstract_leaf_pair * leaves{};
        //value_type key{};
    };
    /**
     * the one hash function the set agrees on, over raw key bytes. both a stored
     * hashed_key (which has to fetch its bytes through a leaf) and a key_query
     * (which already holds them) must run this, or a lookup will land in the
     * wrong bucket. It is the seeded index hash, not the routing hash - TODO 912.
     */
    inline size_t hash_key_bytes(value_type key) {
        return barch::index_hash(key.chars(), key.size);
    }

    /**
     * what the hash set stores: an address, and nothing else. the key bytes live
     * in the leaf at that address and are fetched on demand, which is what keeps
     * the index small relative to the data it indexes.
     */
    struct hashed_key {
        // we can reduce memory use by setting this to uint32_t
        // but max database size is reduced to 128 gb
        //uint64_t addr{};
        uint32_t addr{};
        node_ptr node(const abstract_leaf_pair* p) const ;
        hashed_key() = default;
        hashed_key(const hashed_key&) = default;
        hashed_key& operator=(const hashed_key&) = default;

        [[nodiscard]] const leaf* get_leaf(const query_pair& q) const;
        [[nodiscard]] value_type get_key(const query_pair& q) const;
        /** starts the read of the leaf get_key() will read. TODO 826 */
        void prefetch(const query_pair& q) const;

        hashed_key(const node_ptr& la) ;
        hashed_key(const logical_address& la) ;

        hashed_key& operator=(const node_ptr& nl);



        [[nodiscard]] size_t hash(const query_pair& q) const {
            return hash_key_bytes(get_key(q));
        }
    };

    /**
     * what a lookup is made of. it is a distinct type from hashed_key on purpose:
     * a query is the caller's own bytes, is never stored in the set, and never
     * needs an address, so it never needs the logical allocator either. that is
     * what lets read only queries run concurrently under a shared lock - the same
     * property art::search has, where the search walks the tree carrying nothing
     * but the caller's key.
     *
     * the hash is taken once, up front, because the set will ask for it on every
     * probe and the bytes cannot move underneath it during a single lookup.
     *
     * it borrows the bytes, so it must not outlive them, and in particular must
     * not be held across a call that can re-enter the shard.
     */
    struct key_query {
        value_type key{};
        size_t h{};
        key_query() = default;
        key_query(const key_query&) = default;
        key_query& operator=(const key_query&) = default;
        explicit key_query(value_type k) : key(k), h(hash_key_bytes(k)) {}
        // h is hash_key_bytes(k), taken already by the caller
        key_query(value_type k, size_t h) : key(k), h(h) {}
    };

    struct hk_hash{
        hk_hash() = default;
        hk_hash& operator=(const hk_hash&) = default;
        hk_hash(const hk_hash&) = default;
        hk_hash(query_pair& q):q(&q){}
        query_pair* q{};
        using is_transparent = void; // hash and eq agree, so heterogeneous lookup is allowed
        // wyhash output is already avalanched, so tell ankerl not to re-mix it. this
        // belonged on the hash, not on hk_eq where it was declared and never read
        using is_avalanching = void;
        size_t operator()(const hashed_key& k) const {
            if (q == nullptr) {
                abort_with("no query pair");
            }
           return k.hash(*q);
        }
        size_t operator()(const key_query& k) const {
            return k.h;
        }

    };
    struct hk_eq{
        hk_eq() = default;
        hk_eq& operator=(const hk_eq&) = default;
        hk_eq(const hk_eq&) = default;
        hk_eq(query_pair& q):q(&q){}
        query_pair* q{};
        using is_transparent = void;
        bool operator()(const hashed_key& l,const hashed_key& r) const {
            if (q == nullptr) {
                abort_with("no query pair");
            }
            return l.get_key(*q) == r.get_key(*q);
        }
        // both orders, because ankerl compares (query, stored) and the open
        // addressed part of oh::unordered_set compares (stored, query)
        bool operator()(const hashed_key& l,const key_query& r) const {
            if (q == nullptr) {
                abort_with("no query pair");
            }
            return l.get_key(*q) == r.key;
        }
        bool operator()(const key_query& l,const hashed_key& r) const {
            if (q == nullptr) {
                abort_with("no query pair");
            }
            return l.key == r.get_key(*q);
        }
        void prefetch(const hashed_key& k) const {
            if (q == nullptr) {
                abort_with("no query pair");
            }
            k.prefetch(*q);
        }
    };
    // there's a chance of false sharing so we align them on cache page boundaries alignas(con_alignment)
    struct shard : public abstract_shard, public art::tree{
    public:
    private:
        const std::string EXT = ".dat";
        bool with_stats{true};
        mutable query_pair qp{this};
        mutable hk_hash hk_h{qp};
        mutable hk_eq hk_e{qp};
        mutable oh::unordered_set<hashed_key,hk_hash, hk_eq> h{hk_e,hk_h};

        bool remove_from_unordered_set(value_type key);
        void write_extra(std::ostream& of) const ;
        void read_extra(std::istream& of);
        /** shard header framing shared by save, snapshot, freeze, begin, and load - TODO 1219 */
        void write_shard_meta(std::ostream& of, bool stats, const node_ptr& r, uint64_t sz) const;
        void read_shard_meta(std::istream& in, logical_address& out_root, bool& out_is_leaf);
        /** subtract this shard's owned counters from process globals and zero them - TODO 1221 */
        void release_owned_stats();
        // hash is an index of ART leaves. never set_hashed, never free through it.
        void hash_add_leaf(const node_ptr& leaf);
        void hash_unindex(value_type key);
        void rebuild_hybrid_index();
        /** the hash index from the leaves, after a rollback - TODO 679 */
        void rebuild_hash_index();
        /*
         * Test only: counts the tomb leaves and aborts when the count kept on
         * the tree differs. Runs when BARCH_TEST_CHECK_TOMBS is set, after a
         * load, a rollback and a defragmented page - TODO 1141.
         */
        void check_tomb_count(const char* where);
        /*
         * The shard a pull source hangs off, published by `depends()` from a
         * session thread and read by the maintenance thread through `sources()`.
         *
         * Atomic because it used to be a plain shared_ptr assigned with no latch
         * at all while `get_size()` copied it on the maintenance thread - TSan
         * caught exactly that pair in CI. Both sides are a shared_ptr, so the
         * reader was loading a control block pointer and taking a reference
         * while the writer dropped one: a use after free, not a stale read.
         * `run_defrag` holding a shared latch for its read bought nothing,
         * because the writer held no latch to be excluded by, and the command
         * side's key space lock is a different lock again. See TODO 312.
         *
         * Same shape and same fallback as `range_index::current` - GCC 11's
         * libstdc++ has no `std::atomic<std::shared_ptr>`, so the free function
         * overloads stand in. `range_index.h:25` explains the test.
         *
         * Read it through `sources()`, which loads it once. Testing one load and
         * dereferencing another is a null deref waiting for a `release()` to
         * land in between.
         */
#if BARCH_HAS_ATOMIC_SHARED_PTR
        std::atomic<shard_ptr> dependencies;
#else
        shard_ptr dependencies;
#endif
        /*
         * Whether `dependencies` is set, so a load can skip it when it isn't. Loading
         * an atomic shared_ptr takes a lock bit in that word, and every read lock
         * loads it, so all the threads reading one shard fought over it - TODO 842.
         * Written after `dependencies`, read before it.
         */
        std::atomic<bool> has_dependencies{false};
        // read by maintenance() on its own thread, through get_modifications(),
        // while writers bump them under the latch. Relaxed: the maintenance
        // check is "has anything changed since last pass", which does not need
        // an exact number. See TODO 213.
        std::atomic<uint64_t> deletes{};
        std::atomic<uint64_t> inserts{};
        uint64_t get_modifications() const ;
    public:
        void inc_keys_found() const {
            // straight into the striped counters - TODO 854. These were two atomics
            // in the shard, rolled up by maintenance(). Every thread reading the shard
            // wrote them, and they shared a cache line with fields each search reads,
            // so a GET waited on another core's copy of that line
            ++statistics::get_ops;
            ++statistics::keys_found;
        }
        void remove_leaf(const logical_address& at) override;
        size_t get_jump_size() const {
            return h.size();
        }


        /*
         * Written under the shard's lock. Atomic because in_transaction() reads it
         * without one: a Raft snapshot asks while a snapshot copy clears the shard,
         * and TSan saw it - TODO 860.
         */
        std::atomic<bool> transacted = false;
        /*
         * A save's frozen view - TODO 465. Both arenas borrowed at the freeze,
         * the way begin_leaves is at a BEGIN, plus the parts of each file that
         * aren't pages, as they were then. Set and cleared under the write latch;
         * the saving thread keeps its own reference while it writes, with no
         * latch held.
         */
        struct save_view {
            std::unique_ptr<arena::hash_arena> leaves{};
            std::unique_ptr<arena::hash_arena> nodes{};
            std::string leaves_state{};     // write_state and the stats block
            std::string nodes_state{};      // write_state
            bool empty{false};              // nothing allocated: _save writes nothing either
            uint64_t mods{0};               // modifications at the freeze
            int64_t frozen_ns{0};
            uint64_t log_mark{0};           // the change log's mark at the freeze - TODO 484
            /**
             * set by the one writer that takes it - TODO 939. A save lets the latch
             * go between its freeze and its write, and a clear and another freeze in
             * that gap leave it the next save's view to take
             */
            std::atomic<bool> claimed{false};
        };
        std::shared_ptr<save_view> saving_view{};
        /** set by FLUSHDB/FLUSHALL so SAVE writes an empty pair over old files - TODO 1232 */
        mutable std::atomic<bool> cleared_unsaved{false};
        /** moves when a clear takes the view away, so the writer can tell */
        uint64_t save_view_generation{0};
        std::atomic<bool> save_view_up{false};
        std::mutex save_view_mut{};
        std::condition_variable save_view_cv{};
        /** drop the view, under the write latch. Merges the CoW pages when `commit` */
        void end_save_view_holding_lock(bool commit);
        /** write a shard's two files as one pair; each function writes one wal */
        bool write_pair(const std::function<bool()>& leaves_wal,
                        const std::function<bool()>& nodes_wal) const;
        /*
         * Both arenas as they stood at begin, borrowed rather than copied: the
         * BEGIN-time page table over the committed pages, which nothing writes
         * until commit - TODO 416. Taken under the same latch as the CoW maps
         * are made, so no write lands in between. Gone at commit, rollback and
         * clear, before any of them can move the pages it points at.
         */
        std::unique_ptr<arena::hash_arena> begin_leaves{};
        std::unique_ptr<arena::hash_arena> begin_nodes{};
        /** moves at every begin, commit, rollback and clear, so a walk can tell */
        uint64_t tx_generation{0};
        /** the rest of the shard file as it was at begin, for a backup - TODO 416 */
        std::string begin_free_leaves{};
        std::string begin_free_nodes{};
        std::string begin_stats{};
        /** each arena's streamed prefix as it was at begin - TODO 418 */
        std::string begin_prefix_leaves{};
        std::string begin_prefix_nodes{};
        /**
         * What a save writes after each arena's pages, as it was at begin - TODO 678:
         * the leaf arena's state with the root, size, stats and extra, and the node
         * arena's state. A save during a transaction writes the BEGIN-time arenas
         * with these, the way write_frozen writes a frozen view.
         */
        std::string begin_leaves_state{};
        std::string begin_nodes_state{};
        /** the change log's mark at begin, which those carry - TODO 740 */
        uint64_t begin_log_mark{0};
        void write_stats_block(std::ostream& of, const node_ptr& r, uint64_t sz) const;
        /** one BEGIN-time page for a streaming save: its storage fields and bytes */
        bool read_stream_page(bool nodes, uint64_t generation, size_t page, std::ostream& record,
                              heap::buffer<uint8_t>& bytes, std::string& err);
        // to support a transaction
        node_ptr save_root = nullptr;
        uint64_t save_size = 0;
        uint64_t save_tombs = 0;
        node_ptr save_last_leaf = nullptr;
        vector_stream save_stats{};
        /*
         * Keeps saves, loads and clears of this shard's files and arenas apart.
         * Always taken after the latch, never before: the *_holding_lock paths
         * are called with the latch already held, so every other path has to go
         * in the same order or two of them can deadlock - TSan found load() and
         * clear_holding_lock() the other way round. A save's write step
         * (write_frozen, send_frozen) takes it with no latch at all, and lets go
         * of it before it asks for the latch again.
         */
        std::shared_mutex save_load_mutex{};

        std::atomic<size_t> queue_size{};
        // maintenance() reads these on its own thread while save() writes them
        // under save_load_mutex. Relaxed: "is it time to save" does not need
        // an exact clock. See TODO 214.
        std::atomic<int64_t> start_save_ns{};
        std::atomic<uint64_t> mods{};

        node_ptr get_root() const override {
            return root;
        }
        size_t get_queue_size() const override {
            return queue_size;
        }
        size_t inc_queue_size() override {
            return ++queue_size;
        };
        size_t dec_queue_size() override {
            return --queue_size;
        };

        void start_maintain();

        shard(const shard &) = delete;
        // standard constructor
        // None of these clear the route for their shard number any more - TODO
        // 481. The route table is the whole process's, so a shard of any space
        // being made - a space opened on a background thread, say - wiped a
        // route ADDROUTE had set for another space's shard of that number.
        shard(const node_ptr &root, uint64_t size, size_t shard_number) :
        tree{"node", shard_number, root,size}{
            abstract_shard::opt_evict_all_keys_lru = get_evict_allkeys_lru();
            abstract_shard::opt_evict_volatile_keys_lru = get_evict_volatile_lru();
            shard::apply_lru_options();
            start_maintain();

        }
        // name configurable. These start with a null root. Passing the member
        // `root` copied it from itself before it was built - TODO 841
        shard(const std::string& name, uint64_t size, size_t shard_number) :
        tree{name, shard_number, nullptr, size}{
            shard::apply_lru_options();
            start_maintain();

        }
        // special constructor for auth - does not replicate
        shard(const std::string& name,const node_ptr &root, uint64_t size, size_t shard_number) :

        tree{name, shard_number, root,size},
        with_stats(false) {
            nodes.get_main().set_check_mem(false);
            leaves.get_main().set_check_mem(false);
            //repl_client.shard = shard_number;
            shard::apply_lru_options();
            start_maintain();
        }
        // a private one-shard tree. empty, not loaded, not replicated, deleted
        // when the last pointer goes. used by barch.art() so Luau can keep a
        // working set without routing through the live space
        struct scratch_t {};
        shard(const std::string& name, scratch_t) :
        tree{name, 0, nullptr, 0} {
            opt_ordered_keys = barch::get_ordered_keys();
            opt_hybrid_keys = barch::get_hybrid_keys();
            opt_drop_on_release = true;
            shard::apply_lru_options();
        }
        // the same, as shard `number` of a space of several: an overlay's - TODO 701
        shard(const std::string& name, size_t number, scratch_t) :
        tree{name, number, nullptr, 0} {
            opt_ordered_keys = barch::get_ordered_keys();
            opt_hybrid_keys = barch::get_hybrid_keys();
            opt_drop_on_release = true;
            shard::apply_lru_options();
        }
        // a kept scratch shard's mapped and resident bytes when last asked, so a pool
        // asks the kernel again only when the mapping changes - TODO 773. Only whoever
        // holds the shard alone reads or sets them
        size_t kept_mapped{0};
        size_t kept_resident{0};
        shard& operator=(const shard&) = delete;

        ~shard() override;

        void load_hash();
        /** an old save's container keys in the hash go to the tree - TODO 1134 */
        void refile_hashed_containers(const scratch::set<std::string>& keys);
        void clear_hash() ;
        void apply_hybrid_keys() override;
        void apply_lru_options() override;
        /** publish the pull source atomically - see TODO 312 */
        void set_dependencies(const shard_ptr& source);
        /** read it once, const so the const walkers can use it too */
        [[nodiscard]] shard_ptr load_dependencies() const;
        /** true when this space compresses cold keys instead of evicting them */
        [[nodiscard]] bool compresses_cold_keys() const;
        bool remove_leaf_from_uset(value_type key) override;
        node_ptr from_unordered_set(value_type key) const;
        node_ptr from_unordered_set(value_type key, size_t h) const;
        /** leaf in this shard only; tombs stay visible. does not walk DEPENDS. */
        node_ptr raw_leaf(value_type key) override;
        void raw_leaves(const std::function<void(const leaf&)>& cb) override;
        /**
         * A shard with a source that doesn't hold `key` itself takes the source's leaf
         * as it is - TODO 701 - so a write that depends on what was there (INCR, SET GET,
         * SET KEEPTTL) sees it. Not logged or replicated: what a read sees is the same.
         * True when it copied one.
         */
        bool copy_up(value_type unfiltered_key);
        /** the source's leaf for a filtered `key`, told to a transaction reading - TODO 701 */
        node_ptr through_source(const shard_ptr& src, value_type key);
        node_ptr leaf_to_change(value_type key, bool& mine);   // TODO 737
        /**
         * Does this key live in the hash and nowhere else? An unordered shard
         * keeps plain keys in its hash and container keys in its tree. The
         * shard decides, on both its read and write paths, so no caller can
         * file a key where its reads don't look - TODO 1130.
         */
        [[nodiscard]] bool hash_only(value_type key) const {
            return !opt_ordered_keys &&
                   (old_hash_layout() || !(key.size && art::is_container_lead(key.bytes[0])));
        }
        /**
         * Test knob, TODO 1134. BARCH_TEST_OLD_HASH_LAYOUT files container keys
         * in an unordered hash too, as a script did before TODO 1130. A test
         * saves with it on, then loads without it.
         */
        static bool old_hash_layout() {
            static const bool on = std::getenv("BARCH_TEST_OLD_HASH_LAYOUT") != nullptr;
            return on;
        }
        /** empty tomb for a source miss, filed where hash_only says. */
        void insert_cached_miss(value_type key, uint64_t ttl_ms);
        /** a write or DEL of an in-flight key; the fetch must discard. */
        void cancel_flight(value_type key);
        /** UNLOAD/DROP: fail every flight. Stolen sessions are woken after the lock drops. */
        void fail_foreign(const char* msg, heap::vector<abstract_session_ptr>& sessions);

        struct foreign_flight {
            uint64_t generation{1};
            barch::mutex swig_mu{};
            enum class state { pending, cancelled, failed } state BARCH_GUARDED_BY(swig_mu){state::pending};
            std::string error BARCH_GUARDED_BY(swig_mu){};
            bool enqueued{false};
            bool owns_inflight{true};
            std::condition_variable swig_cv{};
            uint32_t swig_waiters{0};
            uint32_t resp_pending{0};
            bool finished BARCH_GUARDED_BY(swig_mu){false};

            /*
             * `finished`, `state` and `error` are the predicate a waiter blocks on,
             * and `swig_mu` is the mutex it blocks with - so they are written and
             * read through the functions below and nowhere else. TODO 402. The
             * clang check holds every use to it - TODO 1148.
             *
             * Everything that settles a flight already holds the shard's write
             * latch. That is the order everywhere: the latch first, this mutex
             * second, and no waiter takes the latch while holding this one, so the
             * pair cannot cycle.
             */

            /** settle the flight as it stands, and wake whoever is waiting on it */
            void settle() {
                {
                    barch::lock_guard lk(swig_mu);
                    finished = true;
                }
                swig_cv.notify_all();
            }
            /** settle it as failed, saying why */
            void settle_failed(std::string why) {
                {
                    barch::lock_guard lk(swig_mu);
                    state = state::failed;
                    error = std::move(why);
                    finished = true;
                }
                swig_cv.notify_all();
            }
            /** settle it as cancelled, if it's still pending; true when it was */
            bool cancel_if_pending() {
                {
                    barch::lock_guard lk(swig_mu);
                    if (state != state::pending)
                        return false;
                    ++generation;
                    state = state::cancelled;
                    finished = true;
                }
                swig_cv.notify_all();
                return true;
            }

            /** what a waiter or an eraser needs, read in one piece */
            struct settled {
                bool finished{false};
                bool failed{false};
                bool cancelled{false};
                std::string error{};
                [[nodiscard]] bool pending() const { return !failed && !cancelled; }
            };
            settled look() {
                barch::lock_guard lk(swig_mu);
                return {finished, state == state::failed, state == state::cancelled, error};
            }
        };
        heap::string_map<std::shared_ptr<foreign_flight>> flights;
        node_ptr first() const final ; // can return nullptr
        size_t page(size_t page, heap::vector<uint8_t>&)const final; // can return nullptr
        size_t next_page(size_t page ) const final; // can return nullptr
        node_ptr first(size_t start_page) const;
        bool publish(std::string host, int port) override;
        barch::latch_t& get_latch() override {
            return latch;
        }
        node_ptr make_leaf(value_type key, value_type v, key_options opts ) final;
        art::node_ptr make_leaf(value_type key, value_type v, leaf::ExpiryType ttl , bool is_volatile, bool is_compressed ) final;

        /**
         * register a pull source on this shard/tree
         * currently non-existing hosts will also be added (they can come online later)
         * but at a perf cost if keys are not found
         * keys can also be retrieved asynchronously becoming available later but at greater
         * throughput
         * @param host
         * @param port
         * @return true if host and port combo does not exist
         */

        bool pull(std::string host, int port) final;

        void run_defrag() final;

        bool save(bool stats) final;
        // TODO 522 - see orphan_log_state
        void set_orphan_log_aside() const;
        // TODO 523 - the change log on disk before the files that depend on it
        [[nodiscard]] bool sync_log_first() const;
        bool save_holding_lock(bool stats) final;
        bool save(bool stats, bool take_latch);
        save_freeze freeze_for_save_holding_lock(bool stats) final;
        bool write_frozen() final;
        /**
         * test hook, TODO 939: called by write_frozen and send_frozen between taking
         * the view and writing from it, so a test can stop two writers there
         */
        static inline void (*after_save_take_for_test)() = nullptr;
        [[nodiscard]] bool frozen_for_save() const final;
        [[nodiscard]] bool in_transaction() const final { return transacted.load(std::memory_order_acquire); }
        bool send_frozen(std::ostream* out) final;
        bool receive_files(std::istream& in, std::string& err) final;
        bool install_received_holding_lock(std::string& err) final;
        void drop_received() final;
        void wait_for_frozen_save() final;
        /** the snapshot beside a mapped arena, written at shutdown - TODO 262 */
        bool save_snapshot();
        bool _save(bool stats) const;
        /** what _load found - TODO 476. No files at all is not a failure */
        enum class load_result { loaded, nothing_on_disk, failed };
        load_result _load(bool stats);
        /**
         * The last load of this shard failed, so what's in memory isn't what
         * its files hold - TODO 501. Every path that writes the files refuses
         * while this is set, or the first save after a write would put a nearly
         * empty tree over a pair that may be fine. Only a load that works
         * clears it: LOAD once the cause is fixed, or with the files moved
         * aside, which loads as nothing on disk.
         */
        std::atomic<bool> load_failed{false};
        // said once per failed load, not on every maintenance tick
        mutable std::atomic<bool> said_load_failed{false};
        [[nodiscard]] bool refuse_save_after_failed_load() const;


        bool load(bool stats) final;
        bool load_holding_lock() final;
        bool reload() final;
        bool reload_holding_lock() final;
        void fail_load(bool holding_lock) final;



        void begin() final;
        void begin_holding_lock() final;

        void commit() final;

        void rollback() final;
        void rollback_holding_lock() final;

        void clear() final;
        void clear_holding_lock() final;
        void _clear();
        /** Empty a private shard in O(pages) while keeping mapped arena pages for pool reuse. */
        bool reset_keeping_pages();

        bool each_page(bool nodes,
                       const std::function<bool(size_t, const heap::buffer<uint8_t>&)>& f,
                       std::string& err) final;
        void start_page_walk(bool nodes, page_walk& w) final;
        void tx_state(bool& in_tx, uint64_t& generation) final;
        void tx_state_holding_lock(bool& in_tx, uint64_t& generation) final {
            in_tx = transacted;
            generation = tx_generation;
        }
        void free_list_bytes(bool nodes, std::string& out, bool& in_tx, uint64_t& generation) final;
        void stats_bytes(std::string& out, bool& in_tx, uint64_t& generation) final;
        bool stream_save(uint64_t shard_no, uint64_t shard_count, uint64_t generation,
                         std::ostream& out, std::string& err) final;
        bool stream_load(const char* data, size_t len, uint64_t shard_no,
                         uint64_t shard_count, std::string& err) final;
        int read_walk_page(const page_walk& w, size_t page, heap::buffer<uint8_t>& out,
                           std::string& err) final;

        bool insert(const key_options& options, value_type key, value_type value, bool update, const NodeResult &fc) final;

        bool hash_insert(const key_options &options, value_type key, value_type value, bool update, const NodeResult &fc) final;
        bool hash_erase(logical_address ad) final;
        bool tree_insert(const art::key_options &options, art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) final;

        bool opt_rpc_insert(const key_options& options, value_type unfiltered_key, value_type value, bool update, const NodeResult &fc) final;
        bool opt_insert(const key_options& options, value_type key, value_type value, bool update, const NodeResult &fc) final;
        /*
         * The bodies behind `opt_rpc_insert` and `remove`, which are thin
         * wrappers that record the change when it succeeded - TODO 355. Split
         * this way because both have a dozen return paths and a record at each
         * of them is a record missed at the thirteenth.
         */
        bool insert_unlogged(const key_options& options, value_type key, value_type value, bool update, const NodeResult &fc);
        bool remove_unlogged(value_type key, const NodeResult &fc);
        /*
         * What a key looked like in this shard before a logged write, so the
         * write can be taken back when the change log refuses it - TODO 460.
         * Local only: a key a pull source answers for isn't this shard's to
         * put back.
         */
        struct prior_state {
            bool present = false;
            bool tomb = false;
            std::string value{};
            key_options options{};
        };
        prior_state local_state(value_type unfiltered_key);
        /** a prior_state as one string and back, for a savepoint to keep - TODO 766 */
        static std::string pack_state(const prior_state& was);
        static prior_state unpack_state(const std::string& packed);
        /**
         * The space's versions, while it has had a transaction - TODO 701. Set by
         * key_space::versions_for_tx, cleared by the space's destructor.
         */
        std::atomic<barch::tx_versions*> versions_at{nullptr};
        /**
         * What keeps `versions_at` and `locks_at` alive while this shard is - TODO 882.
         * The space's destructor nulls the pointers, and a write that loaded one first
         * still used it. Set once, under the space's versions_mu: a space makes its
         * versions and locks once and never swaps them. Read by nothing else.
         */
        std::shared_ptr<barch::tx_versions> versions_owner;
        std::shared_ptr<barch::tx_locks> locks_owner;
        /**
         * Before a write changes `unfiltered_key`: while a snapshot is open, what it holds
         * goes in the current version's layer, unless it's already there. Called holding
         * this shard's write lock, which is the only way into its layer shard.
         */
        void version_prior(value_type unfiltered_key);
        /**
         * Before a write changes `unfiltered_key` in a transaction's overlay: the read log
         * keeps the hash of what the leaf holds, which is what was read - TODO 755. Reads
         * the key through first if the overlay doesn't have it yet, as a remove would later.
         */
        void tx_prior(value_type unfiltered_key);
        /**
         * The space's key locks, once it has had a pessimistic transaction - TODO 719.
         * Set by key_space::locks_for_tx, cleared by the space's destructor.
         */
        std::atomic<barch::tx_locks*> locks_at{nullptr};
        /**
         * Before a client's write changes `unfiltered_key`: refused (it throws) while
         * another transaction holds a lock on it. Before anything has changed, so
         * there's nothing to put back.
         */
        void lock_check(value_type unfiltered_key) const {
            if (auto* locks = locks_at.load(std::memory_order_acquire))
                locks->check_write(barch::tx_locks::key_of(unfiltered_key.chars(), unfiltered_key.size));
        }
        void restore(value_type unfiltered_key, const prior_state& was);
        void undo_refused(value_type unfiltered_key, const prior_state& was);
        /*
         * Hand the result of a write that took to replication - TODO 498. Made
         * at the same points, with the same record, as the change log, but
         * whether or not there is a log. One atomic read when nothing is
         * published.
         */
        void replicate(aof::record_type type, value_type unfiltered_key, value_type value,
                       int64_t expiry_ms, uint8_t flags);
        /** what build_record made of a write */
        enum class built { record, local_only, failed };
        /**
         * The record replicate() sends and the Raft log keeps. `local_only` is the
         * dictionary, which every node keeps its own of; `failed` is a value that
         * couldn't be decompressed for sending, with the reason in `why`.
         */
        built build_record(aof::record& r, aof::record_type type, value_type unfiltered_key,
                           value_type value, int64_t expiry_ms, uint8_t flags, std::string& why);
        /** a Raft space taking a write of its own, not one it's applying - TODO 610 */
        [[nodiscard]] bool raft_writing() const;
        /** raft_writing, with the write gathered into a batch rather than committed - TODO 665 */
        [[nodiscard]] bool raft_batching() const;
        /**
         * Hand a write to the space's Raft group and wait for it to commit, under
         * the write latch - TODO 610. Refused: the key goes back the way it was and
         * this throws. Unknown: it can't be taken back, so it stays, and this throws.
         *
         * False when a batch is being gathered on this thread (cluster::batching,
         * TODO 665): the record went into the batch and the key went back the way
         * it was, so nothing changed here and the caller's after-effects (index,
         * replica, unblocking) wait for the batch's commit to make the write.
         */
        /*
         * Also false when the write is held for the command's one entry - TODO 738: it
         * stays in the tree, and the after-effects happen once the entry commits, as
         * the lock is let go. `index_after` says whether the caller would have told the
         * index about it.
         */
        bool raft_commit(aof::record_type type, value_type unfiltered_key, value_type value,
                         int64_t expiry_ms, uint8_t flags, const prior_state& was,
                         bool index_after = true);
        /** a write held for the command's entry, and how to take it back - TODO 738 */
        struct held_write {
            std::string key{};
            prior_state was{};
            aof::record_type type{};
            bool index_after = false;
        };
        /** this thread's held writes for one shard, from its lock to letting it go */
        struct write_hold {
            const shard* in = nullptr;
            std::vector<std::string> records{};
            std::vector<held_write> writes{};
            size_t bytes = 0;
        };
        void begin_write_hold() noexcept override;
        void end_write_hold() noexcept override;
        /** this thread's hold on this shard, or null */
        write_hold* held_here();
        /**
         * Commit what's held as one entry, then do the writes' after-effects. Refused,
         * the writes are taken back, last first. False, with `why`, when it didn't
         * commit; empty after either way.
         */
        bool commit_held(write_hold& h, std::string& why);

        bool insert(value_type key, value_type value, bool update, const NodeResult &fc) final;
        bool insert(value_type key, value_type value, bool update) final;
        bool evict(value_type key) final;
        bool evict(const leaf* l) final;
        /**
         * Evict for an eviction or expiry sweep, and record it in the change log
         * - TODO 483. Without the record a restart replays the key's last SET and
         * brings it back. `evict` itself stays unlogged: defrag lifts a key out
         * with it and puts it straight back, and `restore` uses it to undo a
         * write the log refused.
         */
        bool evict_logged(const leaf* l);
        /** evictions the change log refused, so a restart will bring them back */
        std::atomic<uint64_t> unlogged_evictions{0};
        bool remove(value_type key, const NodeResult &fc) final;
        bool tree_remove(value_type key, const NodeResult &fc) final;
        void tree_insert_tomb(const key_options &options, value_type key) final;
        /**
         * Writes a tomb under a filtered key, in the hash or the tree, and counts
         * it once. Every tomb a write makes goes through here - TODO 1141.
         */
        void insert_tomb(const key_options &options, value_type key, bool in_hash);
        bool remove(value_type key) final;
        void merge(const shard_ptr& to, merge_options options, const merge_route& route = {}) final;
        void merge(merge_options options) final;
        /**
         * find a key. if the key does not exist pull sources will be queried for the key
         * if the key is no-were a null is returned
         * @param key any valid value
         * @return not null key if it exists (incl. pull sources)
         */
        node_ptr search(value_type key) final;
        void prefetch_search(value_type key, unsigned stage) const final;
        bool setBufferAt(value_type key, value_type buf, size_t offset = 0) final;
        std::pair<value_type, bool> getBufferAt(value_type key, size_t offset = 0) final;
        incr_result incrIntAt(value_type key, size_t offset, int width,
                              int64_t by, int64_t init, int64_t& out) final;
        bool is_present(value_type key) final;
        art::node_ptr raw_lower_bound(art::value_type key) final;
        art::node_ptr raw_lower_bound(art::trace_list &trace, art::value_type key) final;
        shard_ptr sources() final;
        uint64_t bytes_in_free_list() final;
        void depends(const std::shared_ptr<abstract_shard> & source) final;
        void release(const std::shared_ptr<abstract_shard> & source) final;
        void glob(const keys_spec &spec, value_type pattern, bool value, const std::function<bool(const leaf &)> &cb)  final ;
        /** the files under this shard's name, now - TODO 945 */
        void delete_files() final;
        [[nodiscard]] const std::string& space_name() const final {
            return this->name;
        }
        alloc_pair& get_ap() final {
            return *this;
        };
        const alloc_pair& get_ap() const final {
            return *this;
        };
        size_t get_shard_number() const final {
            return this->shard_number;
        }
        uint64_t get_tree_size() const final{
            uint64_t dep_size = 0; //dependencies ? dependencies->get_tree_size() : 0;
            return this->size.load(std::memory_order_relaxed) + dep_size;
        }
        uint64_t get_size() const final {
            uint64_t src_size = 0;
            auto src = load_dependencies();   // one load - see TODO 312
            if (src) {
                src_size += src->get_size(); // called recursively but no cycles
            }
            // ordered (and hybrid): ART is the set of keys, the hash is only an index.
            // unordered: plain keys are in the hash and container entries in the
            // tree, never both, so the count is the two. It was the hash alone,
            // and DBSIZE missed every container - TODO 1133
            auto total = (opt_ordered_keys ? get_tree_size() : get_hash_size() + get_tree_size()) + src_size;
            auto tombs = tomb_count();
            if (tombs > total) {
                throw_exception<std::runtime_error>("invalid tombstone count");
            }
            return  total - tombs;
        };
        bool may_hold_expiring() const final {
            return expiry_seen.load(std::memory_order_relaxed);
        }
        uint64_t get_hash_size() const final{
            uint64_t dep_size = 0;//dependencies ? dependencies->get_hash_size() : 0;
            return h.size() + dep_size;
        };
        art::node_ptr raw_minimum() const final;
        art::node_ptr raw_maximum() const final;
        art::node_ptr raw_last_added() const final {
            return last_leaf_added;
        };
        void maintenance() final;
        [[nodiscard]] bool save_due() const final;
        [[nodiscard]] bool holds_failed_load() const final { return load_failed.load(std::memory_order_acquire); }
        int range(art::value_type key, art::value_type key_end, CallBack cb, void *data) final;

        int range(art::value_type key, art::value_type key_end, LeafCallBack cb) final;

        bool update(value_type key, const std::function<node_ptr(const node_ptr &leaf)> &updater) final;
        /** update without the change log record - see update, TODO 486 */
        bool update_unlogged(value_type key, const std::function<node_ptr(const node_ptr &leaf)> &updater);

        void queue_consume() final;

        heap::string_map<heap::vector<barch::abstract_session_ptr>> blocked_sessions;
        void add_rpc_blocks(const heap::vector<std::string>& keys, const barch::abstract_session_ptr& ptr) final {
            for (auto& k: keys) {
                add_rpc_block(k,ptr);;
            }
        }
        /**
         * Take one session off the list waiting on a key.
         *
         * Every occurrence goes, not the first: a pop names its keys as the caller wrote
         * them, so `BZPOPMIN z1 z2 z2 z1 0` registers the same session against z2 twice
         * and both entries have to come off together.
         *
         * This used to erase inside a range-for over the same vector, which invalidates
         * the loop's own iterator and the one it was erasing with, and then stepped past
         * the element that moved down into the gap. With a name repeated the second entry
         * survived, and the next call_unblock on that key woke a session that had already
         * been answered - so the following park on that connection was woken by nothing
         * and answered nil, and the reply it should have had turned up one read later.
         * See DONE 124.
         */
        void unblock_key_(const std::string &k, const barch::abstract_session_ptr& ptr) {
            auto i = blocked_sessions.find(k);
            if (i == blocked_sessions.end()) return;
            auto& waiting = i->second;
            const auto gone = std::remove(waiting.begin(), waiting.end(), ptr);
            statistics::blocked_keys -= (int64_t) (waiting.end() - gone);
            waiting.erase(gone, waiting.end());
            // an empty list is a key nobody waits on, and leaving it behind grows the map
            // for the lifetime of the shard
            if (block_core::drops_list(waiting.size())) blocked_sessions.erase(i);
        }
        /**
         * Register a session as waiting on a key. At most once, however many times the
         * caller named that key.
         *
         * `BZPOPMIN z1 z2 z2 z1 0` used to put the session in z2's list twice, and
         * call_unblock walks the list calling do_block_continue on every entry - so the
         * session was signalled twice for one wake. The first signal posts the reply and
         * clears the blocks, but it posts it: the second signal runs while has_blocks is
         * still true and posts a second one. That reply finds the set already emptied by
         * the first and answers nil, so the connection ends up one reply ahead and every
         * second park on it reads the nil that belonged to nobody. See DONE 124.
         */
        void add_rpc_block(const std::string& key, const abstract_session_ptr& ptr) final{
            auto i = blocked_sessions.find(key);
            if (i != blocked_sessions.end()) {
                if (block_core::adds(std::find(i->second.begin(), i->second.end(), ptr) != i->second.end())) {
                    i->second.emplace_back(ptr);
                    ++statistics::blocked_keys;
                }
            }else {
                blocked_sessions[key] = {ptr};
                ++statistics::blocked_keys;
            }
        }

        void erase_rpc_blocks(const heap::vector<std::string>& keys, const barch::abstract_session_ptr& ptr) final {
            for (auto& k: keys) {
                unblock_key_(k, ptr);
            }
        }
        void erase_rpc_block(const std::string& key, const abstract_session_ptr& ptr) final {
            unblock_key_(key, ptr);
        }

        /**
         * call_unblock for a key the write path holds as bytes - TODO 853. Every
         * write used to copy its key into a std::string for this, a malloc and a
         * free per SET once the key passed 15 bytes, and nearly always nobody was
         * waiting. A deferred wake is still recorded: a transaction keeps it for EXEC.
         */
        void wake_key(value_type key) {
            if (blocked_sessions.empty() && !barch::wakes_deferred())
                return;
            call_unblock(std::string(key.chars(), key.size));
        }

        void call_unblock(const std::string& k) final {
            // inside a transaction the wake is held until EXEC finishes, so a client
            // waiting on this key does not get to see a half-run MULTI. See DONE 125
            if (barch::wakes_deferred()) {
                barch::defer_wake(this, k);
                return;
            }
            // the first waiter only, and the rest stay queued.
            //
            // Every waiter used to be signalled at once, and each of them posts its own
            // continuation, so which one got the data was whichever the executor happened
            // to run - four clients on one key were served in no particular order and the
            // second one was answered from the wrong key entirely. Redis serves them in
            // the order they arrived, and the way to get that is to wake one, let it take
            // what it wants, and have it pass the turn on. See DONE 127.
            auto i = blocked_sessions.find(k);
            if (i == blocked_sessions.end() || !block_core::wakes(i->second.size())) {
                return;
            }
            auto first = i->second.front();
            i->second.erase(i->second.begin());
            --statistics::blocked_keys;
            if (block_core::drops_list(i->second.size())) {
                blocked_sessions.erase(i);
            }
            first->do_block_continue(k);
        }


    };


}


/**
 * Returns the size of a shard.
 */
uint64_t shard_size(barch::shard *t);


#endif //BARCH_SHARD_H