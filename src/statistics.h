#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include "lzr_log.h"
namespace statistics {
    /**
     * A count that many threads bump at once. A plain std::atomic puts every bump on
     * one cache line, and on a 32 vCPU box that line moving between cores costs more
     * than the GET it counts. This one spreads the count over slots, each on its own
     * line, and a thread always bumps the same slot. Reading adds the slots up, so a
     * read can miss a bump that is still in flight, as a read of the atomic could.
     * Slots wrap like uint64_t, so a slot that only sees decrements still sums right.
     * TODO 842.
     */
    class striped_counter {
    public:
        static constexpr size_t slots = 64;
        striped_counter() = default;
        striped_counter(const striped_counter&) = delete;
        striped_counter& operator=(const striped_counter&) = delete;
        striped_counter& operator=(uint64_t v) {
            for (auto& s : slot) s.v.store(0, std::memory_order_relaxed);
            slot[0].v.store(v, std::memory_order_relaxed);
            return *this;
        }
        void operator++() { mine().fetch_add(1, std::memory_order_relaxed); }
        void operator--() { mine().fetch_sub(1, std::memory_order_relaxed); }
        void operator+=(uint64_t n) { mine().fetch_add(n, std::memory_order_relaxed); }
        void operator-=(uint64_t n) { mine().fetch_sub(n, std::memory_order_relaxed); }
        [[nodiscard]] uint64_t load() const {
            uint64_t r = 0;
            for (auto& s : slot) r += s.v.load(std::memory_order_relaxed);
            return r;
        }
        operator uint64_t() const { return load(); }
    private:
        struct alignas(64) line { std::atomic<uint64_t> v{0}; };
        line slot[slots];
        static size_t index() {
            static std::atomic<size_t> next{0};
            // constant initialised, so no TLS init call on every bump - TODO 846
            static thread_local size_t i = slots;
            if (i == slots) [[unlikely]]
                i = next.fetch_add(1, std::memory_order_relaxed) % slots;
            return i;
        }
        std::atomic<uint64_t>& mine() { return slot[index()].v; }
    };
    /**
     * size stats
     */
    /**
     * what the Luau VMs hold - TODO 151.
     *
     * `luau_bytes` is counted by the allocator every state is built with, so it sees
     * a session's function states, the foreign fill states and the scratch state a
     * SETF compile check uses, live and without reaching into another thread's VM.
     * `luau_states` and `luau_functions` are what those bytes are spread over.
     */
    extern std::atomic<uint64_t> luau_bytes;
    extern std::atomic<uint64_t> luau_states;
    extern std::atomic<uint64_t> luau_functions;
    /**
     * How many compiles came out native, counted up and never down: SETF … AOT or a
     * `--!native` header comment, and CodeGen took it. A native miss runs
     * interpreted and isn't counted. TODO 413.
     */
    extern std::atomic<uint64_t> luau_native_compiled;
    /**
     * What zstd's contexts and dictionaries hold, what WAMR asks its allocator for,
     * and the Raft log entries kept in memory until a compaction drops them -
     * TODO 1021. zstd and WAMR go through heap::counted_alloc, so they are inside
     * used_memory as well. The Raft log is NuRaft's own buffers, counted beside it.
     */
    extern std::atomic<uint64_t> zstd_bytes;
    extern std::atomic<uint64_t> wasm_bytes;
    // inline, so the Raft tests that build group_store alone need no statistics.cpp
    inline std::atomic<uint64_t> raft_log_bytes{0};
    /**
     * How many times a running function read the clock to check its deadline. It
     * used to be every interrupt; now it's one in every few, and this is what a test
     * counts to see that. TODO 809.
     */
    extern std::atomic<uint64_t> luau_deadline_checks;
    /**
     * How many freed addresses the use after free check has put in its sets. Stays
     * at 0 unless `use_after_free_check` is on - TODO 812.
     */
    extern std::atomic<uint64_t> use_after_free_tracked;
    // frees that left a hole unlisted when memory ran out - TODO 1117
    extern std::atomic<uint64_t> free_list_drops;
    /**
     * Luau calls that used up a slice and went back on the queue, and calls that
     * parked on something that isn't Lua (I/O, a lock). Counted up and never down,
     * so a test can see a call took several slices, or is parked, without timing
     * it. TODO 805.
     */
    extern std::atomic<uint64_t> luau_slices;
    extern std::atomic<uint64_t> luau_parks;
    /** WASM calls put back on the pool when a slice ran out - TODO 821 */
    extern std::atomic<uint64_t> wasm_slices;
    /** WASM calls parked on I/O or a held key lock - TODO 822 */
    extern std::atomic<uint64_t> wasm_parks;
    /**
     * Function overtime - TODO 836: calls that went into overtime past their deadline,
     * calls refused it because function_overtime_max were already in it, and how many
     * are in it now. The first two only count up.
     */
    extern std::atomic<uint64_t> function_overtimes;
    extern std::atomic<uint64_t> function_overtime_full;
    extern std::atomic<int64_t> function_overtime_running;
    /**
     * Node and leaf counts. Every new key bumps leaf_nodes and most bump a node
     * count, and only stats read them, so they're striped - TODO 865. As one atomic
     * each, six threads filling hash keys passed their lines around on every SET.
     */
    extern striped_counter n4_nodes;
    extern striped_counter n16_nodes;
    extern striped_counter n48_nodes;
    extern striped_counter n256_nodes;
    extern striped_counter node256_occupants;
    extern striped_counter leaf_nodes;
    extern std::atomic<uint64_t> value_bytes_compressed;
    extern std::atomic<uint64_t> pages_evicted;
    extern std::atomic<uint64_t> keys_evicted;
    /** whole stored files dropped by the space maintenance thread - TODO 302 */
    extern std::atomic<uint64_t> files_evicted;
    extern std::atomic<uint64_t> pages_defragged;
    /** keys relocated between shards by the range sharding rebalancer */
    extern std::atomic<uint64_t> range_shard_keys_moved;
    extern std::atomic<uint64_t> vmm_pages_defragged;
    extern std::atomic<uint64_t> vmm_pages_popped;
    /** arena bytes handed back with MADV_DONTNEED by the maintenance sweeps - TODO 824 */
    extern std::atomic<uint64_t> vmm_bytes_released;
    extern std::atomic<uint64_t> exceptions_raised;
    extern std::atomic<uint64_t> max_leaf_size;
    extern std::atomic<uint64_t> oom_avoided_inserts;
    /**
     * stored-function outcomes - TODO 391. exceptions_raised also fires on these
     * (via the rpc_caller catch / throw_exception), so it is too broad to alert
     * on; these say what the script did. Counted where the call finishes in
     * pump_call: a "FUNCTION timeout" interrupt string is a timeout, any other
     * failed finish is an error. Compile/load/arity refusals never start a call
     * and are not counted - they are client errors, not script failures.
     */
    /*
     * Transactions - TODO 706. `tx_live` and `tx_active` are gauges, never reset: the
     * transactions open now, and of those the ones running a command (or their COMMITTX)
     * at this moment; idle is the difference. The rest count since the last reset. An
     * abort is ABORTTX, a COMMITTX that didn't commit, or a connection closed with one
     * open; `tx_conflicts` counts the COMMITTXs that answered TXCONFLICT among them.
     */
    extern std::atomic<int64_t> tx_live;
    extern std::atomic<int64_t> tx_active;
    // before-image layers held for open snapshots, a gauge - TODO 701
    extern std::atomic<int64_t> tx_layers;
    // the shards in those layers, a gauge, and how many were made rather than used
    // again - TODO 773
    extern std::atomic<int64_t> tx_layer_shards;
    extern std::atomic<uint64_t> tx_layer_shards_made;
    // scratch spaces taken, made or from the pool, by anything that uses them; a
    // transaction's reads and writes most of all - TODO 774
    extern std::atomic<uint64_t> scratch_spaces_taken;
    // transaction overlays made because the space's pool had none to hand out - TODO 777
    extern std::atomic<uint64_t> tx_overlays_made;
    extern std::atomic<uint64_t> tx_begins;
    extern std::atomic<uint64_t> tx_commits;
    extern std::atomic<uint64_t> tx_aborts;
    extern std::atomic<uint64_t> tx_conflicts;
    // lock waits refused with TXDEADLOCK, each one closing a ring of waits - TODO 724
    extern std::atomic<uint64_t> tx_deadlocks;
    // snapshots let go of for being open past tx_max_age_ms, and transactions that went
    // past tx_max_keys or tx_max_bytes - TODO 701
    extern std::atomic<uint64_t> tx_expired;
    extern std::atomic<uint64_t> tx_over_limit;
    extern std::atomic<uint64_t> function_timeouts;
    // calls told to stop because their client's wait ran out - TODO 874
    extern std::atomic<uint64_t> function_stopped;
    extern std::atomic<uint64_t> function_errors;
    extern striped_counter keys_found;
    extern striped_counter new_keys_added;
    extern striped_counter keys_replaced;
    /**
     * allocation stats
     */
    /**
     * the data's bytes, as far as the threads have handed them in - TODO 868. One
     * locked add per allocation bounced this line between cores on every key of a
     * fill. So allocations and frees go through add_logical, which keeps a signed
     * batch per thread and hands it in here once it passes logical_batch_bytes either
     * way, and when the thread ends. Frees are batched too: with only the adds held
     * back, a key set on one thread and deleted on another came off before it went
     * on, and the count wrapped.
     *
     * So this is off by at most logical_batch_bytes per thread that allocates, either
     * way, and can dip below zero. Read it through logical_allocated().
     */
    extern std::atomic<int64_t> logical_handed_in;
    constexpr int64_t logical_batch_bytes = 16 << 10;
    void add_logical(int64_t bytes);
    inline uint64_t logical_allocated() {
        const int64_t v = logical_handed_in.load(std::memory_order_relaxed);
        return v < 0 ? 0 : (uint64_t) v;
    }
    /**
     * logical_allocated plus every thread's batch: exact, not off by a batch per
     * thread. It takes a lock and walks the threads, so it's for the eviction
     * sweeps, not the write path - TODO 1056.
     */
    uint64_t logical_allocated_settled();
    /**
     * reply bytes waiting for clients and request bytes waiting in their parsers,
     * across every connection - TODO 493. Each session adds and takes away its own
     * share as its queues change, and takes out what's left when it goes, so with
     * nothing connected it's 0.
     */
    extern std::atomic<uint64_t> connection_buffer_bytes;
    /**
     * what max_memory is held to: the data and the connection buffers together, the
     * way redis counts client buffers against maxmemory. Refusing writes and every
     * eviction trigger go by this - TODO 493.
     *
     * The Luau and wasm states count too - TODO 1021. Redis counts its scripts'
     * memory against maxmemory. Without them a script could grow past the limit
     * and nothing would evict or refuse.
     */
    inline uint64_t memory_for_limit() {
        return logical_allocated()
             + connection_buffer_bytes.load(std::memory_order_relaxed)
             + luau_bytes.load(std::memory_order_relaxed)
             + wasm_bytes.load(std::memory_order_relaxed);
    }
    /**
     * memory_for_limit with the settled data count - TODO 1056. A sweep checks
     * this before each page. With the batched count, a writer holding up to 16 KB
     * stopped the sweep that far early. That's nothing against a real maxmemory,
     * but a small one never got there.
     */
    inline uint64_t memory_for_eviction() {
        return logical_allocated_settled()
             + connection_buffer_bytes.load(std::memory_order_relaxed)
             + luau_bytes.load(std::memory_order_relaxed)
             + wasm_bytes.load(std::memory_order_relaxed);
    }
    extern std::atomic<uint64_t> bytes_in_free_lists;
    /**
    * internal stats
    */
    extern std::atomic<uint64_t> vacuums_performed;
    extern std::atomic<uint64_t> last_vacuum_time;
    extern std::atomic<uint64_t> leaf_nodes_replaced;
    extern std::atomic<uint64_t> maintenance_cycles;
    extern std::atomic<uint64_t> shards;
    extern striped_counter local_calls;
    extern std::atomic<uint64_t> max_spin;
    /**
     * ops stats
     */
    extern std::atomic<uint64_t> delete_ops;
    extern striped_counter set_ops;
    extern std::atomic<uint64_t> iter_ops;
    extern std::atomic<uint64_t> iter_start_ops;
    extern std::atomic<uint64_t> iter_range_ops;
    extern std::atomic<uint64_t> range_ops;
    extern striped_counter get_ops;
    extern std::atomic<uint64_t> lb_ops;
    extern std::atomic<uint64_t> size_ops;
    extern striped_counter insert_ops;
    extern std::atomic<uint64_t> min_ops;
    extern std::atomic<uint64_t> max_ops;
    extern std::atomic<uint64_t> incr_ops;
    extern std::atomic<uint64_t> decr_ops;
    extern std::atomic<uint64_t> update_ops;
    /**
     * foreign fill
     */
    extern std::atomic<uint64_t> foreign_queries;
    extern std::atomic<uint64_t> foreign_misses;
    extern std::atomic<uint64_t> foreign_errors;
    extern std::atomic<uint64_t> foreign_waiters;
    extern std::atomic<uint64_t> foreign_coalesced;
    extern std::atomic<uint64_t> foreign_overloaded;
    extern std::atomic<uint64_t> foreign_cancelled;
    extern std::atomic<uint64_t> foreign_slow;
    /**
     * how many callers are parked in a blocking command right now - BLPOP, BZPOPMIN,
     * BZMPOP and the foreign waiter. Counted per parked session rather than per key,
     * so a caller waiting on three names is one blocked client, which is what redis
     * reports and what wait_for_blocked_client in the valkey suite reads
     */
    extern std::atomic<uint64_t> blocked_clients;
    /**
     * how often a parked session's socket woke it. One per thing the client sent or
     * did while parked, so a count that runs away is a spin - TODO 923
     */
    extern std::atomic<uint64_t> parked_wakeups;
    /** parked clients closed for sending past rpc_query_buffer_limit - TODO 924 */
    extern std::atomic<uint64_t> query_limit_drops;
    /** workers waiting now for a client to take a streamed reply - TODO 925 */
    extern std::atomic<int64_t> stream_waiting;
    /** times stream_wait was entered holding a commit gate or a latch; must stay 0 - TODO 925 */
    extern std::atomic<uint64_t> stream_wait_locked;
    /** session collector sweeps done, so a test can wait for one without a clock - TODO 933 */
    extern std::atomic<uint64_t> collector_sweeps;
    /** a session's read chain seen in a mode that can't happen; must stay 0 - TODO 930 */
    extern std::atomic<uint64_t> chain_mode_errors;
    /**
     * sessions on a key's wait list, one per session per key, over every shard. 0
     * once no client is parked; more is a registration left behind - TODO 926
     */
    extern std::atomic<int64_t> blocked_keys;
    /**
     * queue stats
     */
    extern std::atomic<uint64_t> queue_failures;
    extern std::atomic<uint64_t> queue_added;
    extern std::atomic<uint64_t> queue_processed;

    /**
     *Lock stats
     */
    extern striped_counter read_locks_active;
    extern striped_counter write_locks_active;

    /**
     * replication + network stats
     */
    namespace repl {
        extern std::atomic<uint64_t> push_connections_open;
        extern std::atomic<uint64_t> key_find_recv;
        extern std::atomic<uint64_t> bytes_recv;
        extern std::atomic<uint64_t> bytes_sent;
        extern std::atomic<uint64_t> out_queue_size;
        extern std::atomic<uint64_t> instructions_failed;
        extern std::atomic<uint64_t> insert_requests;
        extern std::atomic<uint64_t> remove_requests;
        extern std::atomic<uint64_t> find_requests;
        extern std::atomic<uint64_t> barch_requests;
        extern std::atomic<uint64_t> request_errors;
        extern std::atomic<uint64_t> redis_sessions;
        extern std::atomic<uint64_t> art_sessions;
        extern std::atomic<uint64_t> attempted_routes;
        extern std::atomic<uint64_t> routes_succeeded;
        /**
         * connection and socket failures - TODO 391. refusals are accepted
         * sockets turned away past max_resp_connections (both sites in
         * server.cpp); accept_errors are async_accept failures; net_errors
         * are read/write failures on a live session (the do_read error path
         * and the do_write/write_then error paths in asio_resp_session.h).
         * A refused connection never becomes a session, so redis_sessions
         * alone cannot see it.
         */
        extern std::atomic<uint64_t> refused_connections;
        extern std::atomic<uint64_t> accept_errors;
        extern std::atomic<uint64_t> net_errors;
    }

    /**
     * Discrete RESP request parser error counters - TODO 1285.
     * Incremented by redis::parse_error's constructor instead of logging each
     * malformed packet via barch::err. Reset by CONFIG RESETSTAT.
     */
    namespace resp {
        enum parse_error_code : uint8_t {
            err_invalid_array_size = 0,
            err_invalid_bulk_size  = 1,
            err_null_bulk_string   = 2,
            err_negative_bulk_size = 3,
            err_item_too_long      = 4,
            err_missing_crlf       = 5,
            err_bulk_size_mismatch = 6,
            err_invalid_state      = 7,
            err_count              = 8
        };
        extern std::atomic<uint64_t> parse_errors[err_count];
        [[nodiscard]] inline uint64_t parse_errors_total() {
            uint64_t sum = 0;
            for (size_t i = 0; i < err_count; ++i)
                sum += parse_errors[i].load(std::memory_order_relaxed);
            return sum;
        }
        [[nodiscard]] inline const char* parse_error_name(size_t code) {
            static constexpr const char* names[err_count] = {
                "resp_err_invalid_array_size",
                "resp_err_invalid_bulk_size",
                "resp_err_null_bulk_string",
                "resp_err_negative_bulk_size",
                "resp_err_item_too_long",
                "resp_err_missing_crlf",
                "resp_err_bulk_size_mismatch",
                "resp_err_invalid_state"
            };
            return code < err_count ? names[code] : "resp_err_unknown";
        }
    }

    /**
     * zero the counters that count things that have happened, for CONFIG RESETSTAT.
     *
     * Only those. The gauges above are deliberately left alone, and the distinction is
     * not cosmetic:
     *
     *  - node and leaf counts, logical_allocated, connection_buffer_bytes,
     *    bytes_in_free_lists and shards describe what the server is holding right
     *    now. Zeroing them would not reset a statistic, it would make the server
     *    misreport its own state until the numbers drifted back.
     *  - read_locks_active, write_locks_active, redis_sessions, art_sessions,
     *    push_connections_open, out_queue_size and foreign_waiters are incremented
     *    and later decremented. Zeroing one while it is non zero means the matching
     *    decrements wrap it to near UINT64_MAX, which is worse than merely wrong.
     *  - last_vacuum_time is a timestamp and max_leaf_size is a property of the data,
     *    not of activity.
     */
    void reset_statistics();
}

template<typename Ext>
[[ noreturn ]] static void throw_exception(const char *name) {
    ++statistics::exceptions_raised;
    barch::err({"exception", name});
    throw Ext(name);
}
