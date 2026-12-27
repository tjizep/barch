//
// Created by teejip on 10/22/25.
//

#ifndef BARCH_KEY_SPACE_H
#define BARCH_KEY_SPACE_H
#include <array>
#include <atomic>
#include <memory>
#include <condition_variable>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <regex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include "../external/include/valkeymodule.h"
#include "abstract_shard.h"
#include "conversion.h"
#include "dictionary_compressor.h"
#include "merge_options.h"
#include "range_index.h"
#include "value_type.h"
#include "tx_versions.h"
#include "tx_locks.h"

#include "aof_log.h"
#include "commit_gate.h"
#include "thread_safety.h"

namespace barch {
    namespace foreign { struct sql_backend; }
    // a space's turn on the shared maintenance pool, in key_space.cpp - TODO 748
    struct maintenance_slot;
    /*
     * When this build was compiled, "Oct  2 2026 16:04:30". It is the compile time of
     * key_space.cpp, so an incremental build that didn't recompile that file shows an
     * older time - TODO 578
     */
    const char* build_time();
    class key_space {
    public:
        typedef std::shared_ptr<key_space> key_space_ptr;
        typedef key_space* key_space_ref;
        /*
         * The same race as the shard's copies of these, one level up: KSPACE
         * ORDERED and KSPACE HYBRID write them from one session thread while
         * every other command on the space reads them to pick hashed or
         * ordered. TSan caught the shard pair first (TODO 223); this pair is
         * the same defect and would have been next.
         */
        std::atomic<bool> opt_ordered_keys{barch::get_ordered_keys()};
        std::atomic<bool> opt_hybrid_keys{barch::get_hybrid_keys()};
        /*
         * Whether this space compresses its cold keys. Defaults to the server
         * wide `compression` setting and is overridden by `<space>.compression`
         * in the configuration space, the same shape as .ordered and .hybrid
         * above. It only says whether to compress - the space still has to have
         * eviction off, since the two share the LRU bits and are mutually
         * exclusive. See TODO 300 and shard::compresses_cold_keys.
         */
        std::atomic<bool> opt_compression{barch::get_compression_enabled()};
        size_t opt_shard_count = barch::get_shard_count().size();
        /**
         * Route keys to shards by the range they fall in rather than by their hash, so
         * that a shard holds a contiguous span of the key order. Off by default, set
         * per key space through the configuration space as `<name>.range_sharded`, and
         * never on for the default `node` space or for `configuration`.
         *
         * Only meaningful with opt_ordered_keys: an unordered space keeps its keys in a
         * hash table, where a range means nothing. Asking for it on an unordered space
         * is refused when the space is built rather than half honoured.
         *
         * What it selects is `rindex` below, and the two differences that follow from
         * it: a route is a binary search of the boundaries rather than a hash, and a
         * key can change shard while the space is running, which hash routing never
         * does. Everything that routes then locks has to allow for the second - see
         * route_moved.
         */
        bool opt_range_sharded = false;
        /** the maintenance thread has checked once whether this space has indexes */
        bool index_checked = false;

        enum class foreign_kind { off, mysql, postgres, luau, fake };
        foreign_kind opt_foreign = foreign_kind::off;
        std::string foreign_dsn{};
        std::string foreign_host{};
        std::string foreign_user{};
        std::string foreign_password{};
        std::string foreign_database{};
        std::string foreign_query{};
        std::string foreign_script{};
        /**
         * A stored function that produces a file this space does not have, by path -
         * see TODO 263. Empty means a missing file is simply missing.
         */
        std::string fs_source{};
        /**
         * A stored function that lists what a directory *could* hold, by path - see
         * TODO 263. Separate from `fs_source` and not a mode of it: a file source
         * answers `{body, type}` and a listing answers names, and both are lists, so
         * one function could not tell you which it meant.
         */
        std::string fs_source_list{};
        /**
         * How many bytes of fetched files this space will hold before it starts
         * dropping the oldest. 0 keeps everything, which is what a space that has
         * not asked for a budget gets. See TODO 263.
         */
        uint64_t fs_cache_bytes{0};
        /** the chunk a file or graph leaf gets without a CHUNK, 0 for 65536 - TODO 968 */
        uint64_t opt_fs_chunk_size{0};
        std::string luau_bytecode{};
        uint64_t foreign_script_insns{0};
        uint64_t foreign_port{0};
        uint64_t missing_ttl{0};
        uint64_t foreign_timeout_ms{0};
        uint64_t foreign_query_timeout_ms{1000};
        /** a function's own slice and deadline, 0 meaning use the server setting */
        uint64_t function_slice_insns{0};
        uint64_t function_deadline_ms{0};
        /** how far a function's header may raise them here; 0 inherits - TODO 434 */
        uint64_t function_deadline_max_ms{0};
        uint64_t function_slice_max_insns{0};
        uint64_t foreign_max_inflight{32};
        uint64_t foreign_pool_size{8};
        uint64_t foreign_pool_max_age_ms{0};
        std::string key_split{};
        /**
         * What this space asked for instead of the server's `arena_dir`/`arena_map`,
         * empty meaning it asked for nothing. Kept so INFO and the tests can say what
         * a space is doing; the arenas themselves read it through
         * `barch::get_arena_dir(space)`. TODO 268.
         */
        std::string arena_dir{};
        std::string arena_map{};
        /**
         * This space's change log: where it goes, and whether it wants one at
         * all - TODO 357.
         *
         * `aof_dir` names a directory for this space alone and asking for one
         * that way is enough. `aof_on` is `<space>.aof`, which opts in to the
         * server's `aof_dir` without naming a directory here. Neither set means
         * no log, which is the default for every space including the internal
         * ones.
         */
        std::string aof_dir{};
        std::string aof_on{};
        std::shared_ptr<std::regex> key_split_re{};
        std::atomic<uint32_t> foreign_inflight{0};
        std::shared_ptr<foreign::sql_backend> sql{};

        barch::mutex fake_mu{};
        std::unordered_map<std::string, std::string> fake_source BARCH_GUARDED_BY(fake_mu){};
        bool fake_fail BARCH_GUARDED_BY(fake_mu){false};
        uint64_t fake_delay_ms BARCH_GUARDED_BY(fake_mu){0};
        std::atomic<uint64_t> fake_queries{0};

        [[nodiscard]] bool has_foreign() const { return opt_foreign != foreign_kind::off; }
        [[nodiscard]] const char *foreign_kind_name() const;
        [[nodiscard]] uint64_t waiter_timeout_ms() const;
        [[nodiscard]] uint64_t script_insns() const;
        /** what a stored function gets: a slice to run in, and a bound on the call */
        [[nodiscard]] uint64_t function_slice() const;
        [[nodiscard]] uint64_t function_deadline() const;
        [[nodiscard]] uint64_t function_deadline_max() const;
        [[nodiscard]] uint64_t function_slice_max() const;
        /** idle MySQL/PG connection max age. Unset inherits the global. */
        [[nodiscard]] uint64_t pool_max_age_ms() const;
        /** close idle SQL pool connections that have sat past the max age. */
        void drop_idle_sql();
        /** encode a user key with this space's split. unset split is still a space. */
        [[nodiscard]] conversion::comparable_key encode_key(art::value_type v, bool noint = false) const;
        /** fail in-flight fills and wake waiters before the shards go. */
        void fail_foreign_flights();
        /** out of the registry by DROP or UNLOAD, see unloaded */
        [[nodiscard]] bool is_unloaded() const {
            return unloaded.load(std::memory_order_acquire);
        }
        void mark_unloaded() {
            unloaded.store(true, std::memory_order_release);
        }
    private:
        /**
         * This space's change history, or null when it keeps none - TODO 355.
         *
         * Built in the constructor when `aof_dir` (or `<space>.aof_dir`) names
         * somewhere, and handed to every shard so the write path can append
         * without looking anything up.
         */
        std::shared_ptr<aof::log> change_log{};
        // TODO 610, 615 - see attach_raft
        mutable barch::mutex raft_lock{};
        std::vector<cluster::binding_ptr> shard_raft BARCH_GUARDED_BY(raft_lock){};     // one per shard
        std::atomic<bool> raft_on{false};
        // TODO 519 - handed to every shard as it's built
        std::shared_ptr<abstract_shard::cross_shard_state> cross_shard =
                std::make_shared<abstract_shard::cross_shard_state>();
        // TODO 522 - a log file this space won't use, handed to every shard;
        // null when there isn't one
        std::shared_ptr<abstract_shard::orphan_log_state> orphan_log{};
        heap::vector<barch::shard_ptr> shards{};
        /** only read when opt_range_sharded; see range_index.h */
        range_index rindex{};
        decltype(std::chrono::high_resolution_clock::now) start_time;
        std::string name{};
        std::string canonical_name{};
        key_space_ptr src;
        /**
         * Dependants and merges holding this space's boundaries still - TODO 716. Its
         * rebalancer moves nothing while this is above 0.
         */
        std::atomic<size_t> rebalance_holds{0};

        /*
         * This space's place on the shared maintenance pool - TODO 748. Each space
         * used to start a thread of its own, so 800 spaces meant 800 threads waking
         * every maintenance_poll_delay, which was enough to starve a small machine's
         * request threads. Null for a scratch space or an overlay, which have none.
         */
        std::shared_ptr<maintenance_slot> maintenance{};
        // this space's finished passes, which INFO SHARD shows - TODO 903
        std::atomic<uint64_t> passes{0};
        // a pass reads this while the destructor sets it, with nothing between
        // them. See TODO 213.
        std::atomic<bool> exiting{false};
        /*
         * Out of the registry by DROP or UNLOAD - TODO 944. A waiter woken then must
         * not park here again: pushes go to the space opened under its name.
         */
        std::atomic<bool> unloaded{false};
        std::mutex lock{};

        void start_maintain();
        /** one maintenance pass over this space: eviction, defrag, saves, indexes */
        void maintain_once();
        /** build rindex from the loaded shards, repartitioning them first if they need it */
        void build_range_index();

    public:
        /** this space's maintenance passes run to the end, past the range rebalancer - TODO 903 */
        [[nodiscard]] uint64_t maintenance_passes() const { return passes.load(std::memory_order_acquire); }
        /** stop this space's maintenance and wait for a pass under way; safe to call twice - TODO 438 */
        void stop_maintain();
        key_space(const std::string &name);
        /**
         * a private one-shard space. not named in the map, not saved, no
         * maintenance thread. Luau holds it for the lifetime of a `barch.art()`
         * handle and talks to it through the same store_access as a real space.
         */
        struct scratch_t {};
        explicit key_space(scratch_t);
        static key_space_ptr make_scratch();
        /**
         * A transaction's overlay - TODO 701: a private space like a scratch one, with
         * `origin`'s shard count and key options, that DEPENDS on it. Its shard N reads
         * through to the origin's shard N, so a key routes the same in both. Its writes
         * stay in it: a tomb for a delete. Not for a range sharded origin, whose
         * boundaries move. Null, with `why`, when it can't be made.
         */
        struct overlay_t {};
        key_space(overlay_t, const key_space_ptr& origin);
        static key_space_ptr make_overlay(const key_space_ptr& origin, std::string& why);
        /** an overlay's shard `i`, new, with no pages yet */
        shard_ptr overlay_shard(size_t i) const;
        /**
         * A scratch space or an overlay that's done with, for make_scratch or
         * make_overlay to hand out again - TODO 711. Making one maps fresh arena pages
         * for each shard it writes and unmaps them at the end, which was most of what
         * a small transaction cost. Kept only when this is the last reference, it was
         * small, and it comes out empty; otherwise it just goes.
         */
        static void give_back(key_space_ptr&& space);
        /** one of this space's kept overlays, or null when it has none - TODO 777 */
        key_space_ptr take_idle_overlay();
        virtual  ~key_space();
        shard_ptr get_local();
        shard_ptr get(size_t shard);
        shard_ptr get(art::value_type key);
        /** get(key) with the key's barch::key_hash already taken - TODO 849 */
        shard_ptr get(art::value_type key, uint64_t h);
        shard_ptr get(ValkeyModuleString **argv) ;
        shard_ref get_ref(size_t shard);
        shard_ref get_ref(art::value_type key);
        /** get(key, h) without the shared_ptr copy - TODO 854 */
        shard_ref get_ref(art::value_type key, uint64_t h);
        shard_ref get_ref(ValkeyModuleString **argv) ;
        [[nodiscard]] std::string get_name() const;
        [[nodiscard]] std::string get_canonical_name() const;
        /**
         * the same name without building a string for it.
         *
         * `get_canonical_name` undecorates and returns by value, which is two
         * allocations per call on a path that asks twice. The name never changes
         * after the space is built, so it is worked out once. See TODO 98 F5.
         */
        [[nodiscard]] const std::string& canonical() const { return canonical_name; }
        /**
         * barch::server_written for this space: -1 until asked, then 0 or 1. The
         * name never changes, so it is worked out once. It was two string compares
         * and a copy of the name on every call - TODO 845.
         */
        mutable std::atomic<int8_t> server_written_cache{-1};
        /**
         * The decorated name, the same string `abstract_shard::space_name()`
         * answers with - deliberately named the same way, because a change log
         * record written by a shard and a checkpoint written by the save path
         * have to agree on what the space is called or a replay cannot match
         * them up. TODO 355.
         */
        [[nodiscard]] const std::string& space_name() const { return name; }
        /**
         * This space's change history, or null when it keeps none - TODO 355.
         * The save path uses it to write a checkpoint once every shard of the
         * space is on disk, which is the only moment that claim is true.
         */
        /**
         * Apply what the change log holds after its last checkpoint - TODO 356.
         *
         * Called once, while the space is being built, after the shard files
         * are loaded and before the shards are given the log. Private because
         * the order is not optional: replaying into shards that hold the log
         * writes every replayed record straight back into it.
         */
        void replay_change_log();
        // the replay found files the log was behind - TODO 520
        bool resave_after_replay{false};

        [[nodiscard]] const std::shared_ptr<aof::log>& get_change_log() const {
            return change_log;
        }
        /**
         * The space's Raft group - TODO 610. Taken from cluster::binding_for when
         * the space is built, or attached later to a space that was already open
         * (the configuration space opens before the cluster starts). Each shard
         * gets it under its own write latch, so a write either sees it or
         * finished before it. A space that keeps a change log can't have one.
         */
        bool attach_raft(const cluster::binding_ptr& b, std::string& err) {
            return attach_raft(b, 0, SIZE_MAX, err);
        }
        /** the same for the shards [from, to) only - a space split over groups, TODO 615 */
        bool attach_raft(const cluster::binding_ptr& b, size_t from, size_t to, std::string& err);
        /** the space's one group; null when it has none, or is split over several */
        [[nodiscard]] cluster::binding_ptr get_raft() const;
        /** the group a shard is in */
        [[nodiscard]] cluster::binding_ptr raft_for_shard(size_t shard) const;
        /** every group the space is in, each once */
        [[nodiscard]] std::vector<cluster::binding_ptr> raft_groups() const;
        /** one relaxed load, for the read path to skip the lock when there's no group */
        [[nodiscard]] bool has_raft() const { return raft_on.load(std::memory_order_relaxed); }
        /**
         * Shared with every shard - see abstract_shard::cross_shard_state and
         * TODO 519. Never null for a space built from shard files.
         */
        [[nodiscard]] const std::shared_ptr<abstract_shard::cross_shard_state>& cross_shard_writes() const {
            return cross_shard;
        }
        /**
         * Called by a write that changes more than one shard, while it holds all
         * of their write latches - TODO 519. Until the next whole space save, no
         * shard of this space saves on its own.
         */
        void note_cross_shard_write() {
            if (cross_shard)
                cross_shard->writes.fetch_add(1, std::memory_order_relaxed);
        }
        /*
         * Runs from a Raft log under way in this space - TODO 673. A stored function
         * run from the log isn't safe to run twice, so a member that applies its log
         * again after a restart skips the runs its files already hold. That needs the
         * files to hold all of a run or none of it: a run counts as a cross shard
         * write, so no shard saves on its own after it, and a whole space freeze that
         * finds one under way lets its shards go and waits for it (wait_log_runs).
         * Nothing waits for a run while holding a lock: the run needs the commit
         * thread, and a writer holding a shard latch through its commit needs it too.
         */
        class log_run {
        public:
            explicit log_run(const key_space& ks) : ks(ks) {
                barch::lock_guard l(ks.log_runs_lock);
                ks.log_runners.push_back(std::this_thread::get_id());
            }
            ~log_run() {
                {
                    barch::lock_guard l(ks.log_runs_lock);
                    // one of this thread's, which may have more than one
                    auto& r = ks.log_runners;
                    for (size_t i = r.size(); i-- > 0;) {
                        if (r[i] == std::this_thread::get_id()) {
                            r.erase(r.begin() + (long) i);
                            break;
                        }
                    }
                }
                ks.log_runs_done.notify_all();
            }
            log_run(const log_run&) = delete;
            log_run& operator=(const log_run&) = delete;
        private:
            const key_space& ks;
        };
        /**
         * Whether another thread is partway through a run. The run's own thread may
         * save the space from inside it (TRAIN keeps its dictionary durably), and
         * can't wait for itself: that save holds part of the run.
         */
        /** whether any shard is in a transaction (BEGIN without COMMIT or ROLLBACK) - TODO 677 */
        [[nodiscard]] bool in_transaction() const;
        [[nodiscard]] bool log_run_under_way() const {
            barch::lock_guard l(log_runs_lock);
            for (const auto& t : log_runners)
                if (t != std::this_thread::get_id())
                    return true;
            return false;
        }
        /*
         * A transaction's commit applies its writes holding this, and a read command
         * holds it shared while it runs, so a command sees a transaction whole or not at
         * all - TODO 693. A write command never takes it: it waits on the commit thread,
         * which may be the one holding it. A commit that touches only some shards holds
         * it in commit mode, so commits on other shards go on beside it, and one that
         * needs every shard holds it alone - TODO 775.
         */
        mutable commit_gate tx_gate;
        /** the shards its commits are using, claimed under tx_gate - TODO 775 */
        mutable shard_claims tx_claims;
        /*
         * Transactions over several groups that have committed in some of them on this
         * node and not yet in the rest - TODO 694. Changed only while holding tx_gate
         * alone, so a read holding it shared sees a steady count; while it's above
         * zero a read lets the gate go and waits on tx_settled, since some of a
         * transaction's writes are in and the rest aren't yet.
         */
        std::atomic<int> tx_partial{0};
        /**
         * A space with no Raft takes the read gate only once a transaction has begun in
         * it - TODO 450, so a space that never has one pays nothing. Never goes back.
         */
        std::atomic<bool> tx_used{false};
        mutable barch::mutex tx_settle_lock;
        // made by make_scratch or make_overlay, so give_back may keep it - TODO 711
        bool reusable_scratch{false};
        bool reusable_overlay{false};
        /**
         * The space's versions for its transactions' snapshots, made at the first BEGINTX
         * and handed to every shard, which saves before-images into it - TODO 701. `self`
         * is this space's own pointer, kept weakly.
         */
        std::shared_ptr<tx_versions> versions_for_tx(const key_space_ptr& self);
        barch::mutex versions_mu;
        std::shared_ptr<tx_versions> versions BARCH_GUARDED_BY(versions_mu);
        /**
         * Its key locks, made at its first pessimistic BEGINTX and put on every shard
         * then, and at every one after (a shard put in since gets it too) - TODO 719
         */
        std::shared_ptr<tx_locks> locks_for_tx();
        std::shared_ptr<tx_locks> locks BARCH_GUARDED_BY(versions_mu);
        // set with `locks`: a write in a space that never had one doesn't look for them
        std::atomic<bool> has_locks{false};
        // emptied overlays of this space, for its next transactions - TODO 711, and
        // what they have in RAM between them, held to tx_overlay_pool_bytes - TODO 773
        //
        // In lanes, one for each server thread or so, each with its own lock - TODO 777.
        // With one lock, eight threads taking an overlay at BEGINTX and giving it back at
        // COMMITTX queued for it, and that was a tenth of what a small transaction cost.
        // A thread looks in its own lane first, then in the others, so what one thread
        // gave back is there for all of them. The count and the bytes are for all lanes.
        struct overlay_lane {
            barch::mutex mu;
            heap::vector<key_space_ptr> idle BARCH_GUARDED_BY(mu);
            // so two lanes' locks are never on one cache line. Not alignas: that makes
            // key_space over aligned, and not every allocator of one honours it
            char apart[64];
        };
        static constexpr size_t overlay_lanes = 8;
        std::array<overlay_lane, overlay_lanes> idle_overlays;
        std::atomic<size_t> idle_overlay_count{0};
        std::atomic<size_t> idle_overlay_bytes{0};
        // what this one has in RAM while it sits in its origin's pool
        size_t pooled_bytes{0};
        // counts its give_backs, for asking about one shard in turn now and then
        size_t next_measured{0};
        mutable std::condition_variable tx_settled;
        /** a run from the log is under way on this thread - TODO 682 */
        [[nodiscard]] bool log_run_here() const {
            barch::lock_guard l(log_runs_lock);
            for (const auto& t : log_runners)
                if (t == std::this_thread::get_id())
                    return true;
            return false;
        }
        /** until no other thread has one under way; this thread's own can't finish while it waits */
        void wait_log_runs() const {
            barch::unique_lock l(log_runs_lock);
            // the wait spelled out: the analysis can't see into a predicate
            for (;;) {
                bool others = false;
                for (const auto& t : log_runners)
                    others = others || t != std::this_thread::get_id();
                if (!others)
                    return;
                log_runs_done.wait(l.std_lock());
            }
        }
    private:
        mutable barch::mutex log_runs_lock;
        mutable std::condition_variable log_runs_done;
        // the thread of each run under way, under log_runs_lock: commits on different
        // shards run at once - TODO 775
        mutable heap::vector<std::thread::id> log_runners BARCH_GUARDED_BY(log_runs_lock);
    public:
        const heap::vector<shard_ptr>& get_shards() ;
        size_t get_shard_index(const char* key, size_t key_len);
        size_t get_shard_index(art::value_type key);
        size_t get_shard_index(const std::string& key);
        size_t get_shard_index(ValkeyModuleString **argv) ;
        // h % n, for a hash from barch::key_hash - TODO 849
        static size_t shard_index_of_hash(uint64_t h, size_t n);
        void depends(const key_space_ptr& dependant);
        [[nodiscard]] key_space_ptr source() const;
        /** a transaction's overlay, from make_overlay - TODO 750 */
        [[nodiscard]] bool is_overlay() const { return reusable_overlay; }
        void merge(key_space_ptr into, merge_options options);
        void merge(merge_options options);
        void each_shard(std::function<void(shard_ptr)> f);
        [[nodiscard]] size_t get_shard_count() const;

        // ---- range routing ----

        [[nodiscard]] bool is_range_sharded() const { return opt_range_sharded; }
        /**
         * true if a key can change shard while the space is running. Hash routing is a
         * pure function of the key and so never does; range routing moves boundaries to
         * keep the shards even. Used by the route-then-lock-then-route-again check.
         */
        [[nodiscard]] bool routes_move() const { return opt_range_sharded; }
        /**
         * true if a snapshot or a replace of the shards has to freeze the space.
         *
         * Hash routing has no partition state: a key's shard is a function of the
         * key. Range routing does: the table, and which shard holds which key,
         * change while the space runs. SAVE, LOAD, RELOAD and SAVEALL lock when
         * this is true (DONE 70, 71, 72). A later method that can move a key
         * returns true here and inherits those four freezes. Today only range
         * sharding does.
         */
        [[nodiscard]] bool is_stateful_sharding() const;
        /**
         * true if key no longer belongs to `t`.
         *
         * This is the check that makes routing safe under a moving partition. Route,
         * take the lock, then ask this: a false answer means no rebalance can take the
         * key out of `t` while the lock is held, because moving it needs that same lock.
         * A true answer means the boundary moved in between, and the caller has a lock
         * on the wrong shard and should drop it and route again.
         */
        bool route_moved(art::value_type key, const shard_ptr& t);
        /** how `place` chose a record's shard */
        enum class placed {
            recorded,   ///< where the record says it went: same shard count, hash routing
            by_key,     ///< range sharded, so by the key: the boundaries move
            rerouted    ///< the counts differ, so by the key, which is wrong for container entries
        };
        /**
         * Which shard a change log record belongs on here - the rule the replay uses,
         * shared with a replica applying records as they arrive (TODO 498). May be
         * past the end of the shards when the record names a shard this space doesn't
         * have; the caller checks.
         */
        size_t place(const aof::record& r, placed& how);
        /** the routing table, for the ordered operations that walk shards in key order */
        range_index& routes() { return rindex; }
        /**
         * Keep this space's boundaries where they are until the matching release - TODO
         * 716. A range sharded source's dependants hold their shard N to its span, so
         * the rebalancer moves no key while any hold is out. `depends` takes one on the
         * source for as long as it lasts.
         */
        void hold_rebalance() { rebalance_holds.fetch_add(1, std::memory_order_seq_cst); }
        void release_rebalance() { rebalance_holds.fetch_sub(1, std::memory_order_seq_cst); }
        [[nodiscard]] bool rebalance_held() const { return rebalance_holds.load(std::memory_order_seq_cst) > 0; }
        /**
         * The table again after the shards were replaced (LOAD, RELOAD, RETRIEVE, a
         * rollback), under the space write lock. Rebuilt from the shards, unless the
         * boundaries are shared with a source or a dependant: then the table stays and
         * the keys are moved to fit it - TODO 716.
         */
        void refit_routes(const heap::vector<shard_ptr>& shards);
        /**
         * One shard's load failed, so every shard is emptied and refuses saves until
         * a LOAD that works - TODO 904. Half a space answers reads with holes and
         * no error, and a range sweep moves keys onto the empty shard. `takes` names
         * the shards this load was for; empty means all. True when it failed them.
         */
        static bool fail_space_on_failed_load(const heap::vector<shard_ptr>& shards, bool holding_lock,
                                              const std::function<bool(size_t)>& takes = {});
        /**
         * Post-load space invariants shared by LOAD and RETRIEVE - TODO 1214:
         * empty every shard if any failed, refit range routes, and reload dictionary.
         */
        static bool finish_load(const key_space_ptr& ks, bool holding_lock,
                                const std::function<bool(size_t)>& takes = {});
        bool buffer_insert(const std::string& key, const std::string& value);
        size_t hash_buf_size() const ;
    };
    typedef key_space::key_space_ptr key_space_ptr;
    typedef key_space::key_space_ref key_space_ref;
    const std::string& get_ks_pattern_error();
    bool is_keyspace(const std::string& name_);
    /** open, or saved in the data directory - what "is there a space called this"
     *  means to a caller that must not create one by asking. TODO 439 */
    bool keyspace_exists(const std::string& name_);
    bool check_ks_name(const std::string& name_);
    /**
     * Write the snapshot beside every mapped arena, so the next start can map its
     * pages back instead of replaying the shard files. Only ever called during an
     * orderly shutdown, after the last save - see TODO 262.
     */
    void snapshot_arenas();
    /**
     * Stop every thread barch keeps running in the background - each space's
     * maintenance, the function sync, cron, the queues, the http servers and the
     * restarters - and start no more - TODO 533.
     *
     * Each host calls it on its way out, before C++ static destruction starts:
     * barchd at the end of main, the Valkey module on the server's shutdown
     * event, the Python and Lua bindings from their exit hooks. After that point
     * a function static built after the space registry is already gone while the
     * registry still joins the maintenance threads that read it, and a thread
     * nobody joined reads whatever it likes. Stopping them first covers every
     * static they touch, rather than one at a time as TSan finds them.
     */
    void stop_background_threads();
    /**
     * The per space dictionaries, owned by the key space registry so that they
     * outlive every maintenance thread that reaches them - see TODO 330 and the
     * note on the member.
     */
    dictionary::store& ks_dictionaries();
    std::string ks_undecorate(const std::string& name);
    key_space_ptr get_keyspace(const std::string &name);
    /**
     * True while this thread is building a space in get_keyspace - TODO 714. That's
     * done under the keyspace registry lock, and building one runs commands (AUTH, its
     * configuration reads), so those mustn't take a space's tx_gate: COMMITTX holds a
     * gate while other commands run under it, and those can look a space up, which
     * takes the registry lock the other way round.
     */
    bool building_space();
    /**
     * The space called `name` if it's open, null otherwise; never opens one - TODO
     * 676. Opening a space builds a caller, which reads the users, so the users can't
     * open the space they're kept in.
     */
    key_space_ptr loaded_keyspace(const std::string &name);
    void all_shards(const std::function<void(const shard_ptr&)>& cb );
    bool flush_keyspace(const std::string& name);
    bool unload_keyspace(const std::string& name);
    /** a drop of the decorated name: its opens so far, from now counted - TODO 945 */
    uint64_t note_drop(const std::string& space_name);
    /** the opens of a dropped decorated name, 0 if it was never dropped - TODO 945 */
    uint64_t opens_since_drop(const std::string& space_name);
    void all_spaces(const std::function<void(const std::string& name, const barch::key_space_ptr&)>& cb );
    /**
     * Sets a space ordered or unordered - TODO 1121. A space that holds a key is
     * refused: the switch moves no key, and a space with keys in both indexes
     * freed leaves the tree still used. Asking for what the space already is
     * succeeds, keys or not. `latched` says the caller holds every shard's
     * latch; otherwise this takes them, shared, so no write lands between the
     * check and the switch. False when refused.
     */
    bool set_space_ordered(const key_space_ptr& spc, bool on, bool latched = false);

} // barch
template<typename Locker>
struct ordered_lock {
    heap::vector<Locker> locks;
    ordered_lock() {
        locks.reserve(barch::get_shard_count().size());
    };
    explicit ordered_lock(const barch::shard_ptr& t) {
        locks.reserve(barch::get_shard_count().size());
        lock(t);
    }
    explicit ordered_lock(const barch::key_space_ptr& spc) {
        if (spc)
            locks.reserve(spc->get_shard_count());
        lock_space(spc);
    }
    ordered_lock(const ordered_lock&) = delete;
    ordered_lock(ordered_lock&&) = default;
    ordered_lock& operator=(const ordered_lock&) = delete;
    ordered_lock& operator=(ordered_lock&&) = default;
    ~ordered_lock() {
       release();
    };
    void lock(const barch::shard_ptr& t) {
        release();
        locks.emplace_back(t);
    }
    void lock_space(const barch::key_space_ptr& spc) {
        release();
        if (!spc) return;
        for (auto s : spc->get_shards()) {
            locks.emplace_back(s);
        }
        // every shard write locked is a write that may change any of them, so no
        // shard may save alone until the space has saved whole - TODO 519
        if constexpr (std::is_same_v<Locker, storage_release>)
            spc->note_cross_shard_write();
    }

    void release() {
        while (!locks.empty()) {
            locks.pop_back();
        }
        locks.clear();
    }
};

#endif //BARCH_KEY_SPACE_H