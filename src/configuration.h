//
// Created by linuxlite on 3/13/25.
//

#ifndef CONFIGURATION_H
#define CONFIGURATION_H
#include "../external/include/valkeymodule.h"
#include <limits>
#include <string>
#include <thread>
#include <vector>

#include "sastam.h"
/**
* functions provide access to configuration
*/
namespace barch {
    enum compression_type {
        compression_none = 0,
        compression_zstd = 1
    };

    struct configuration_record {
        int compression = compression_none;
        uint64_t n_max_memory_bytes{std::numeric_limits<uint64_t>::max()};
        uint64_t maintenance_poll_delay{80};
        uint64_t max_defrag_page_count{8};
        // how many SCAN cursors one connection may hold open at once
        uint64_t max_scan_iterators{128};
        uint64_t save_interval{3000 * 1000};
        uint64_t max_modifications_before_save{10000000};
        uint64_t rpc_max_buffer{32768*4};
        uint64_t rpc_client_max_wait_ms{30000};
        /** what a parked client may send before it is closed - TODO 924 */
        uint64_t rpc_query_buffer_limit{1024ull * 1024 * 1024};
        uint64_t foreign_timeout_ms{300000};
        uint64_t foreign_pool_max_age_ms{30000};
        uint64_t foreign_script_insns{1000000};
        /** a function's instruction slice, and the wall clock bound on a whole call */
        uint64_t function_slice_insns{1000000};
        /**
         * The cap on a stored function run from a Raft log, in counted interrupts -
         * TODO 673. Every member runs it, so it can't stop on a wall clock: each
         * would stop somewhere else.
         */
        uint64_t function_log_insns{1000000000};
        // a WASM function's instruction cap, and how much linear memory one instance
        // may grow to - TODO 820
        uint64_t function_wasm_insns{1000000000};
        uint64_t function_wasm_max_mb{64};
        /**
         * Function overtime - TODO 836. How many calls past their deadline may go on
         * at once (0: none, a call fails at its deadline), the threads they go on in,
         * and the CPU time a call gets in overtime before it fails.
         */
        uint64_t function_overtime_max{0};
        uint64_t function_overtime_threads{0};     // 0: max(1, cores / 4)
        uint64_t function_overtime_max_ms{30000};
        /**
         * How much an emptied transaction overlay may have mapped and still be kept for
         * the space's next transaction - TODO 711. It counts as memory in use while
         * it's kept. 0 keeps none.
         */
        uint64_t tx_overlay_pool_bytes{40u << 20};
        /**
         * A transaction's limits - TODO 701: the keys it holds (written, deleted and
         * read), the bytes they take, and how long it may stay open. One past either
         * size, or older, can only be ended. 0 is no limit.
         */
        uint64_t tx_max_keys{100000};
        uint64_t tx_max_bytes{64u << 20};
        uint64_t tx_max_age_ms{60000};
        // how long a pessimistic transaction waits for a key lock - TODO 719
        uint64_t tx_lock_wait_ms{5000};
        uint64_t function_deadline_ms{1000};
        /** how far a function's own header may raise its deadline - TODO 434 */
        uint64_t function_deadline_max_ms{30000};
        /** how far a function's own header may raise its slice - TODO 434 */
        uint64_t function_slice_max_insns{10000000};
        /** the wall clock ceiling on a call, as a multiple of its deadline; 0 for none - TODO 434 */
        uint64_t function_wall_factor{10};
        /** how deep a chain of nested script calls may go - TODO 98 E */
        uint64_t function_max_depth{100};
        uint64_t rpc_connect_to_s{30};
        uint64_t rpc_read_to_s{30};
        uint64_t rpc_write_to_s{30};
        uint64_t internal_shards{17};//std::thread::hardware_concurrency()*4+3};
        uint64_t server_port{14000};
        // clustering, docs/CLUSTERING.md - TODO 610. 0 is no cluster
        uint64_t raft_port{0};
        uint64_t cluster_heartbeat_ms{5000};
        uint64_t raft_snapshot_entries{20000};
        // shards for a space the cluster replicates, when it says none - TODO 631
        uint64_t raft_shards{128};
        // every node of a cluster shares it; Raft messages are signed with it - TODO 620
        std::string cluster_secret{};
        // the Raft ports over TLS, with tls_pem_certificate_chain_file and
        // tls_private_key_file, and peers checked against raft_tls_ca_file
        bool raft_tls{false};
        std::string raft_tls_ca_file{"off"};
        uint64_t max_resp_connections{2000};
        std::string server_binding{"0.0.0.0"};

        std::string tls_pem_certificate_chain_file{"server.crt"};
        std::string tls_private_key_file{"server.key"};
        std::string tls_tmp_dh_file{"server.dh"};

        unsigned iteration_worker_count{4};
        float min_fragmentation_ratio = 0.6f;
        double pre_evict_thresh = 0.85;
        uint64_t min_compressed_size {64};
        bool ordered_keys{true};
        bool hybrid_keys{true};
        bool static_bloom_filter{false};
        bool active_defrag{true};
        bool evict_volatile_lru{false};
        bool evict_allkeys_lru{false};
        bool evict_volatile_lfu{false};
        bool evict_allkeys_lfu{false};
        bool evict_volatile_random{false};
        bool evict_allkeys_random{false};
        bool evict_volatile_ttl{false};
        bool log_page_access_trace{false};
        /**
         * Keep every freed address and refuse a read of one - TODO 812. Costs a set
         * lookup on every read, about 5% of an insert, so it's off unless asked for.
         * An allocator reads it when it's built, so set it at startup.
         */
        bool use_after_free_check{false};
        /**
         * Record every command a client sends into a key space, so it can be
         * replayed later - TODO 316. Read per command, through an atomic_ref
         * rather than as an atomic member, because this record is copied by
         * get_configuration() and an atomic member would delete the copy.
         */
        bool traffic_capture{false};
        /** the file it appends to. Only read when capture is on */
        std::string traffic_file{"barch_traffic.dat"};
        /**
         * Stop recording once this recording has written this much, 0 meaning no
         * limit. Read per recorded command, so it goes through an `atomic_ref`
         * for the same reason `traffic_capture` above does - TODO 328.
         */
        uint64_t traffic_max_bytes{0};
        /*
         * Letting the process bound its own cgroup `memory.max` - TODO 348.
         *
         * The point is which memory the bound applies to. A key space mapped
         * from a file keeps its pages in the page cache, and the kernel reclaims
         * those before it touches anonymous memory - so a limit set a little
         * above the anonymous working set makes the file backed spaces spill to
         * the device on demand while leaving the part that cannot spill alone.
         * `heap::allocated - heap::named_vmm_allocated` is that working set,
         * which is why TODO 345 and 346 had to come first: too low a subtotal
         * gives too low a limit, and the kernel answers a limit it cannot meet
         * by killing the process rather than by reclaiming.
         *
         * Off by default. Read on a maintenance tick rather than per request, so
         * neither of these needs an atomic_ref.
         */
        bool cgroup_memory_control{false};
        /**
         * How much above the working set the limit is set, in bytes. Headroom
         * for allocation between one tick and the next, since a limit that is
         * exactly the working set is one allocation away from being too small.
         * A fixed count rather than a ratio because the thing it covers is a
         * tick's worth of growth, which does not scale with the data.
         */
        uint64_t cgroup_memory_headroom{64ull * 1024 * 1024};
        /**
         * The cgroup directory to bound, when it should not be worked out from
         * `/proc/self/cgroup` - TODO 348.
         *
         * Empty or "off" means derive it, and then the limit is only written if
         * this process is the sole member: `memory.max` binds a cgroup and not a
         * process, so a process that inherited a shared cgroup would be setting a
         * limit on whatever else lives there. That is not hypothetical - it
         * happened while this was being tested, to a desktop scope that also held
         * the shell that started barchd.
         *
         * Naming a path is how somebody says they know what is in it. Being a
         * member of it is still required; owning it is not.
         */
        std::string cgroup_memory_path{"off"};
        /**
         * When an append only log pushes what it has written to the device -
         * TODO 352. One of:
         *
         *   none    barch never syncs it; the page cache decides
         *   timer   on the maintenance tick
         *   each    every record, before the call that wrote it returns
         *   <size>  once that many bytes have been appended since the last sync,
         *           spelled the way max_memory_bytes is: 512kb, 4mb, 1gb
         *
         * `each` is the slowest and the only one that keeps an addition atomic
         * by itself: below it the kernel may put the header down before the
         * record it points at, so a crash can leave a record whose bytes never
         * arrived. Anything under `each` therefore needs records that carry a
         * checksum, and a replay that stops at the first that does not verify -
         * see the note in queue_file.h.
         */
        std::string aof_durability{"timer"};
        /**
         * Where change logs go - TODO 355, 357. This says where and grants
         * nothing: a space keeps a log only if it asks, either by naming its own
         * directory in `<space>.aof_dir` or by setting `<space>.aof` on, which
         * opts in to this one. The file is `<dir>/<space>.aof`, named with the
         * decorated space name so two spaces cannot collide.
         *
         * It was the other way round to begin with - setting this gave every
         * space a log, the internal `node` and `configuration_` included, which
         * is not what anybody meant by turning on a change history.
         */
        std::string aof_dir{"off"};
        /**
         * Whether the default space, `node`, keeps a change log in `aof_dir` -
         * TODO 1004. `node` takes no per space settings, so `node.aof` can't
         * ask for one. Writes made without USE then lived only until the next
         * save, and the CDC sink writes all its keys there.
         *
         * A server setting, not a key in the configuration space, so it is not
         * lost in the crash it is there for.
         */
        bool node_aof{false};
        /**
         * Where queue files go - TODO 366. The file is `<dir>/<name>.queue`,
         * and the dead letter queue beside it is `<dir>/<name>.queue.dead`.
         *
         * Like `aof_dir` this says where and grants nothing: a queue exists
         * because something declared it under `configuration:queues/`, and a
         * declaration may name a directory of its own instead. Off, and with no
         * declaration naming one, means a queue has nowhere to live and says so
         * rather than keeping messages in memory and losing them - which would
         * be the one thing a durable queue must not do.
         */
        std::string queue_dir{"off"};
        /**
         * Which HTTP request headers a recording keeps, comma separated, "off"
         * by default - TODO 321.
         *
         * "off", "none", "no" and empty all mean none, the same vocabulary
         * `arena_dir` and `functions_dir` use, and none is the only safe
         * default: the header worth recording is `Cookie`, and a recording that
         * holds one holds a live session. Naming it is how somebody says they
         * accept that.
         */
        std::string traffic_headers{"off"};
        bool use_minimum_threads{false};
        std::string external_host{"localhost"};
        std::string bind_interface{"127.0.0.1"};
        int listen_port{12145};
        /** checkout of luau functions; "off" means the watcher is idle */
        /** where an arena maps its pages from; "off" is anonymous memory - TODO 239 */
        std::string arena_dir{"off"};
        std::string arena_map{"all"};
        std::string functions_dir{"off"};
        uint64_t functions_sync_ms{0};
        bool functions_git_pull{false};
        std::string functions_git_branch{"main"};
        /** a write to this key is a queue checkpoint, "off" for none - TODO 1008 */
        std::string checkpoint_key{"off"};
        /** pin the checkout to this rev; "off" follows the branch */
        std::string functions_git_commit{"off"};
        /** path, file:/path, or env:VAR pointing at a read-only deploy key */
        std::string functions_git_ssh_key{"off"};
    };

    int register_valkey_configuration(ValkeyModuleCtx *ctx);

    /** snapshot, copied under the config mutex so CONFIG SET cannot tear it */
    configuration_record get_configuration();

    // all sizes in bytes, time/delay in milliseconds
    bool get_compression_enabled();

    uint64_t get_max_module_memory();

    uint64_t get_maintenance_poll_delay();

    uint64_t get_save_interval();

    uint64_t get_max_modifications_before_save();

    uint64_t get_max_defrag_page_count();

    // whether this thread holds config_mutex. No shard latch is taken under it - TODO 847
    bool config_held_by_this_thread();
    // why the last set on this thread was refused, or empty; reading clears it - TODO 1121
    std::string take_configuration_refusal();

    uint64_t get_max_scan_iterators();

    uint64_t get_max_resp_connections();

    unsigned get_iteration_worker_count();

    float get_min_fragmentation_ratio();
    double get_pre_evict_thresh();

    uint64_t get_min_compressed_size();

    bool get_active_defrag();

    bool get_evict_volatile_lru();

    bool get_evict_allkeys_lru();

    bool get_evict_volatile_lfu();

    bool get_evict_allkeys_lfu();

    bool get_evict_volatile_random();

    bool get_evict_allkeys_random();

    bool get_evict_volatile_ttl();

    bool get_log_page_access_trace();

    bool get_use_after_free_check();


    bool get_ordered_keys();

    bool get_hybrid_keys();

    bool get_static_bloom_filter();
    /**
     * Where an arena maps its pages from. Empty is anonymous memory, which is what
     * it was before there was a choice - see TODO 239.
     */
    std::string get_arena_dir();
    /**
     * Which of a space's arenas map from `arena_dir`: `all`, `leaves`, `nodes` or
     * `off`. The leaves hold the key and value bytes and are most of the size; the
     * nodes are the tree every lookup walks. See TODO 264.
     */
    std::string get_arena_map();
    /**
     * The same two, as a named space sees them. A space that says nothing gets the
     * global; one that sets `<space>.arena_dir` or `<space>.arena_map` in the
     * configuration space gets its own, because "leaves on disk, bounded by the
     * device" is a decision about one archive and not about the server. The
     * default space and `configuration` always take the global - they are built
     * before there is anywhere to read a per-space setting from. See TODO 268.
     *
     * `space` is the decorated name an arena already carries, so `node`, `auth`,
     * `shop_`, which is what `set_space_arena` is keyed by.
     */
    std::string get_arena_dir(const std::string& space);
    std::string get_arena_map(const std::string& space);
    /**
     * Remember what a space asked for. Called once while the space is built, before
     * its shards exist, since an arena reads this the first time it allocates.
     * Empty values mean "no opinion" and leave the global showing through.
     */
    void set_space_arena(const std::string& space, const std::string& dir, const std::string& map);
    void forget_space_arena(const std::string& space);
    std::string get_functions_dir();
    uint64_t get_functions_sync_ms();
    bool get_functions_git_pull();
    std::string get_functions_git_branch();
    /**
     * The key whose writes are queue checkpoints - TODO 1008. Empty when it
     * is "off". checkpoint_key_set() is the cheap test a write makes first.
     */
    std::string get_checkpoint_key();
    bool checkpoint_key_set();
    std::string get_functions_git_commit();
    std::string get_functions_git_ssh_key();
    std::string get_tls_pem_certificate_chain_file();
    std::string get_tls_private_key_file();
    std::string get_tls_tmp_dh_file();

    std::string get_eviction_policy();
    /** what SELECT <n> puts before the number to name the space it selects; "db" by default */
    std::string get_db_number_prefix();
    uint64_t get_internal_shards();
    /** is command recording on - see traffic.h and TODO 316 */
    bool get_traffic_capture();
    /** the file recorded commands are appended to - see traffic.h */
    std::string get_traffic_file();
    /** how big that file may get before recording stops, 0 for no limit */
    uint64_t get_traffic_max_bytes();
    /** whether barchd bounds its own cgroup memory.max - TODO 348 */
    bool get_cgroup_memory_control();
    /** how far above the working set that bound is set, in bytes */
    uint64_t get_cgroup_memory_headroom();
    /** the cgroup to bound, or empty to derive it and require sole membership */
    std::string get_cgroup_memory_path();
    /** the aof_durability setting as written - TODO 352 */
    std::string get_aof_durability();
    /** and parsed: bytes > 0 only for the size form */
    struct aof_sync_setting {
        enum kind { none, timer, each, bytes } mode{timer};
        uint64_t threshold{0};
    };
    aof_sync_setting get_aof_sync();
    /**
     * The four durability words - "none", "timer", "each", or a size like
     * "512kb" - as a setting. False when the text is none of them.
     *
     * Exposed because a queue transport takes the same four words - TODO 366 -
     * and two parsers for one vocabulary would drift.
     */
    bool parse_durability(const std::string& text, aof_sync_setting& into);
    /** where change logs go, empty when there are none */
    std::string get_aof_dir();
    /** whether the default space keeps a change log - TODO 1004 */
    bool get_node_aof();
    /** where queue files go, empty when queues have nowhere to live - TODO 366 */
    std::string get_queue_dir();
    /** which HTTP headers a recording keeps, comma separated; empty for none */
    std::string get_traffic_headers();

    uint64_t get_rpc_max_buffer();
    /** what a parked client may send before it is closed - TODO 924 */
    uint64_t get_rpc_query_buffer_limit();

    uint64_t get_rpc_max_client_wait_ms();
    uint64_t get_foreign_timeout_ms();
    uint64_t get_foreign_pool_max_age_ms();
    uint64_t get_foreign_script_insns();
    uint64_t get_function_slice_insns();
    uint64_t get_function_log_insns();
    uint64_t get_function_wasm_insns();
    uint64_t get_function_wasm_max_mb();
    uint64_t get_function_overtime_max();
    uint64_t get_function_overtime_threads();
    uint64_t get_function_overtime_max_ms();
    uint64_t get_tx_overlay_pool_bytes();
    uint64_t get_tx_max_keys();
    uint64_t get_tx_max_bytes();
    uint64_t get_tx_max_age_ms();
    uint64_t get_tx_lock_wait_ms();
    uint64_t get_function_deadline_ms();
    uint64_t get_function_deadline_max_ms();
    uint64_t get_function_slice_max_insns();
    uint64_t get_function_wall_factor();
    uint64_t get_function_max_depth();
    uint64_t get_server_port();
    /** the first Raft port; group n listens on raft_port + n. 0 is no cluster - TODO 610 */
    /** the host other nodes reach this one at - the cluster's addresses use it - TODO 610 */
    std::string get_external_host();
    uint64_t get_raft_port();
    uint64_t get_cluster_heartbeat_ms();
    /** a Raft group snapshots its spaces every this many entries; 0 is never - TODO 611 */
    uint64_t get_raft_snapshot_entries();
    /**
     * the shard count the cluster gives a new space it replicates, when
     * `<space>.shards` doesn't say: a write holds its shard until it commits, so
     * this is how many writes to a space can be committing at once - TODO 631
     */
    uint64_t get_raft_shards();
    /** a setting whose value stays out of logs and CONFIG GET, in any case - TODO 620 */
    bool is_secret_setting(const std::string& name);
    /** what every node of the cluster signs its Raft messages with; empty is none - TODO 620 */
    std::string get_cluster_secret();
    bool get_raft_tls();
    /** the CA a Raft peer's certificate has to chain to; empty is the node's own chain file */
    std::string get_raft_tls_ca_file();
    std::string get_server_binding();
    std::chrono::seconds get_rpc_connect_to_s();
    std::chrono::seconds get_rpc_read_to_s() ;
    std::chrono::seconds get_rpc_write_to_s() ;
    bool get_use_minimum_threads();
    int set_configuration_value(ValkeyModuleString *name, ValkeyModuleString *value);
    /**
     * Record a setting, and by default act on it.
     *
     * `live` is the difference between `CONFIG SET server_port 15000`, which should
     * move a running listener, and start-up reading `BARCH_SERVER_PORT`, which
     * should not start one - a caller that only meant to record a port used to get
     * a server, and one that then started its own got two. Five settings act:
     * `server_port`, `server_binding`, `listen_port`, `functions_dir` and
     * `functions_sync_ms`. Everything else only recomputes a derived value and does
     * not care. See TODO 241.
     */
    int set_configuration_value(const std::string& name, const std::string &val,
                                bool live = true);

    /**
     * Stop the configuration from restarting the listener, and wait for one that is
     * already going. Called when the process is on its way out - see TODO 241.
     */
    void stop_configuration_restarts();
    /**
     * the current value of a configuration variable as text. Read from the live record
     * rather than the reflection strings, because those are only filled in once
     * something has set them - a variable left at its default would read empty.
     * The text is always in a form set_configuration_value accepts back.
     * @return false when there is no such variable
     */
    bool get_configuration_value(const std::string& name, std::string& value);
    /** every configuration variable name, in order */
    const std::vector<std::string>& configuration_names();

    /**
     * Take configuration from the environment. Every setting answers to BARCH_ followed
     * by its name in upper case - max_memory_bytes is BARCH_MAX_MEMORY_BYTES - and the
     * redis names work too, with hyphens written as underscores, so BARCH_MAXMEMORY and
     * BARCH_MAXMEMORY_POLICY are both understood. Values are in the form CONFIG SET
     * takes, so BARCH_MAX_MEMORY_BYTES=100m means what it looks like.
     *
     * Call this after whatever else configures the process, not before: as a valkey
     * module that means after ValkeyModule_LoadConfigs, which applies a registered
     * default to every setting the config file does not mention and would otherwise
     * undo this.
     *
     * @return how many settings were taken from the environment
     */
    size_t apply_environment_configuration();

    /**
     * The redis configuration names barch also answers to. Separate from
     * configuration_names() so that list keeps meaning "barch's own settings" - CONFIG
     * GET walks both.
     */
    const std::vector<std::string>& redis_configuration_names();

    /**
     * Resolve a redis configuration name. Returns false for a name that is not one of
     * them, so a caller can tell "redis calls this something else" from "no such
     * setting". get_configuration_value() already falls through to this, so most
     * callers do not need it directly.
     */
    bool get_redis_configuration_value(const std::string& name, std::string& value);

    /**
     * True for a setting barch reports but cannot change - appendonly, because there is
     * no append only file to turn on. `why` is filled in with a reason fit to send back
     * to whoever asked, so a refusal says something more useful than that it failed.
     */
    bool is_read_only_configuration(const std::string& name, std::string& why);

    const std::vector<size_t>& get_shard_count();
}
#endif //CONFIGURATION_H
