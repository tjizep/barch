#include "thread_safety.h"
#include "statistics.h"
#include "constants.h"
#include "aof_log.h"
#include <algorithm>
#include <mutex>
#include <vector>
/**
 * size stats
 */

constexpr size_t Alignment = con_alignment; //std::hardware_destructive_interference_size;
statistics::striped_counter statistics::n4_nodes;
statistics::striped_counter statistics::n16_nodes;
statistics::striped_counter statistics::n48_nodes;
statistics::striped_counter statistics::n256_nodes;
statistics::striped_counter statistics::node256_occupants;
statistics::striped_counter statistics::leaf_nodes;
alignas(Alignment) std::atomic<uint64_t> statistics::value_bytes_compressed = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::vacuums_performed = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::last_vacuum_time = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::leaf_nodes_replaced = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::pages_evicted = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::keys_evicted = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::files_evicted = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::pages_defragged = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::range_shard_keys_moved = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::vmm_pages_defragged = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::vmm_pages_popped = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::vmm_bytes_released = 0;
statistics::striped_counter statistics::read_locks_active;
statistics::striped_counter statistics::write_locks_active;

alignas(Alignment) std::atomic<uint64_t> statistics::exceptions_raised = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::maintenance_cycles = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::shards = 0;
statistics::striped_counter statistics::local_calls;
alignas(Alignment) std::atomic<uint64_t> statistics::max_spin = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::max_leaf_size = 0;
alignas(Alignment) std::atomic<int64_t> statistics::logical_handed_in = 0;
namespace {
    /*
     * What this thread allocated and freed that logical_handed_in doesn't have
     * yet. Only the owner writes it. Others read it, so it's atomic, and every
     * batch is on a list - TODO 1056.
     */
    struct logical_batch;
    struct batch_list {
        barch::mutex lock;
        std::vector<logical_batch*> live BARCH_GUARDED_BY(lock);
    };
    // never freed: a thread can end after the statics are gone
    batch_list& batches() {
        static auto* l = new batch_list();
        return *l;
    }
    struct logical_batch {
        std::atomic<int64_t> pending = 0;
        logical_batch() {
            barch::lock_guard g(batches().lock);
            batches().live.push_back(this);
        }
        ~logical_batch() {
            barch::lock_guard g(batches().lock);
            auto& live = batches().live;
            live.erase(std::remove(live.begin(), live.end(), this), live.end());
            statistics::logical_handed_in.fetch_add(pending.load(std::memory_order_relaxed),
                                                    std::memory_order_relaxed);
        }
    };
    thread_local logical_batch batch;
}
void statistics::add_logical(int64_t bytes) {
    auto& b = batch;
    const int64_t p = b.pending.load(std::memory_order_relaxed) + bytes;
    if (p >= logical_batch_bytes || p <= -logical_batch_bytes) {
        // handed in before it's zeroed, and released, so a settled read that
        // sees the 0 sees the total with it. It may count the batch twice for a
        // moment, never miss it.
        logical_handed_in.fetch_add(p, std::memory_order_relaxed);
        b.pending.store(0, std::memory_order_release);
    } else {
        b.pending.store(p, std::memory_order_relaxed);
    }
}
uint64_t statistics::logical_allocated_settled() {
    // the batches first, then the total: see add_logical
    int64_t v = 0;
    {
        barch::lock_guard g(batches().lock);
        for (auto* b : batches().live)
            v += b->pending.load(std::memory_order_acquire);
    }
    v += logical_handed_in.load(std::memory_order_relaxed);
    return v < 0 ? 0 : (uint64_t) v;
}
alignas(Alignment) std::atomic<uint64_t> statistics::connection_buffer_bytes = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::bytes_in_free_lists = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::oom_avoided_inserts = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::function_timeouts = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::function_stopped = 0;
alignas(Alignment) std::atomic<int64_t> statistics::tx_live = 0;
alignas(Alignment) std::atomic<int64_t> statistics::tx_active = 0;
alignas(Alignment) std::atomic<int64_t> statistics::tx_layers = 0;
alignas(Alignment) std::atomic<int64_t> statistics::tx_layer_shards = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_layer_shards_made = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::scratch_spaces_taken = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_overlays_made = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_begins = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_commits = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_aborts = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_conflicts = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_deadlocks = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_expired = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::tx_over_limit = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::function_errors = 0;
statistics::striped_counter statistics::keys_found;
statistics::striped_counter statistics::new_keys_added;
statistics::striped_counter statistics::keys_replaced;

/**
 * ops stats
 */
alignas(Alignment) std::atomic<uint64_t> statistics::delete_ops = 0;
statistics::striped_counter statistics::set_ops;
alignas(Alignment) std::atomic<uint64_t> statistics::iter_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::iter_start_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::iter_range_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::range_ops = 0;
statistics::striped_counter statistics::get_ops;
alignas(Alignment) std::atomic<uint64_t> statistics::lb_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::size_ops = 0;
statistics::striped_counter statistics::insert_ops;
alignas(Alignment) std::atomic<uint64_t> statistics::min_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::max_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::incr_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::decr_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::update_ops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_queries = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_bytes = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_states = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_functions = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_native_compiled = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::zstd_bytes = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::wasm_bytes = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_deadline_checks = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::use_after_free_tracked = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::free_list_drops = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_slices = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::luau_parks = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::wasm_slices = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::wasm_parks = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::function_overtimes = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::function_overtime_full = 0;
alignas(Alignment) std::atomic<int64_t> statistics::function_overtime_running = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_misses = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_errors = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_waiters = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::blocked_clients = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::parked_wakeups = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::query_limit_drops = 0;
alignas(Alignment) std::atomic<int64_t> statistics::stream_waiting = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::stream_wait_locked = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::collector_sweeps = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::chain_mode_errors = 0;
alignas(Alignment) std::atomic<int64_t> statistics::blocked_keys = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_coalesced = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_overloaded = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_cancelled = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::foreign_slow = 0;

/**
* queue stats
*/

alignas(Alignment) std::atomic<uint64_t> statistics::queue_failures = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::queue_added = 0;
alignas(Alignment) std::atomic<uint64_t> statistics::queue_processed = 0;

namespace statistics::repl {
    alignas(Alignment) std::atomic<uint64_t> push_connections_open = 0;
    alignas(Alignment) std::atomic<uint64_t> key_find_recv = 0;
    alignas(Alignment) std::atomic<uint64_t> key_rem_recv_applied = 0;
    alignas(Alignment) std::atomic<uint64_t> bytes_recv = 0;
    alignas(Alignment) std::atomic<uint64_t> out_queue_size = 0;
    alignas(Alignment) std::atomic<uint64_t> instructions_failed = 0;
    alignas(Alignment) std::atomic<uint64_t> bytes_sent = 0;
    alignas(Alignment) std::atomic<uint64_t> insert_requests = 0;
    alignas(Alignment) std::atomic<uint64_t> remove_requests = 0;
    alignas(Alignment) std::atomic<uint64_t> find_requests = 0;
    alignas(Alignment) std::atomic<uint64_t> barch_requests = 0;
    alignas(Alignment) std::atomic<uint64_t> request_errors = 0;
    alignas(Alignment) std::atomic<uint64_t> redis_sessions = 0;
    alignas(Alignment) std::atomic<uint64_t> art_sessions = 0;
    alignas(Alignment) std::atomic<uint64_t> attempted_routes = 0;
    alignas(Alignment) std::atomic<uint64_t> routes_succeeded = 0;
    alignas(Alignment) std::atomic<uint64_t> refused_connections = 0;
    alignas(Alignment) std::atomic<uint64_t> accept_errors = 0;
    alignas(Alignment) std::atomic<uint64_t> net_errors = 0;

}
namespace statistics::resp {
    alignas(Alignment) std::atomic<uint64_t> parse_errors[err_count]{};
}
void statistics::reset_statistics() {
    // things that have happened - see the note in statistics.h for why the gauges are
    // not in this list
    value_bytes_compressed = 0;
    pages_evicted = 0;
    keys_evicted = 0;
    files_evicted = 0;
    pages_defragged = 0;
    range_shard_keys_moved = 0;
    vmm_pages_defragged = 0;
    vmm_pages_popped = 0;
    vmm_bytes_released = 0;
    exceptions_raised = 0;
    oom_avoided_inserts = 0;
    function_timeouts = 0;
    function_stopped = 0;
    function_errors = 0;
    // the gauges stay: they say what's open, not what happened
    tx_begins = 0;
    tx_commits = 0;
    tx_aborts = 0;
    tx_conflicts = 0;
    tx_deadlocks = 0;
    tx_expired = 0;
    tx_over_limit = 0;
    tx_layer_shards_made = 0;
    scratch_spaces_taken = 0;
    tx_overlays_made = 0;
    barch::aof::log::syncs_run = 0;
    keys_found = 0;
    new_keys_added = 0;
    keys_replaced = 0;

    vacuums_performed = 0;
    leaf_nodes_replaced = 0;
    maintenance_cycles = 0;
    local_calls = 0;
    max_spin = 0;

    delete_ops = 0;
    set_ops = 0;
    iter_ops = 0;
    iter_start_ops = 0;
    iter_range_ops = 0;
    range_ops = 0;
    get_ops = 0;
    lb_ops = 0;
    size_ops = 0;
    insert_ops = 0;
    min_ops = 0;
    max_ops = 0;
    incr_ops = 0;
    decr_ops = 0;
    update_ops = 0;

    foreign_queries = 0;
    foreign_misses = 0;
    foreign_errors = 0;
    foreign_coalesced = 0;
    foreign_overloaded = 0;
    foreign_cancelled = 0;
    foreign_slow = 0;

    queue_failures = 0;
    queue_added = 0;
    queue_processed = 0;

    repl::key_find_recv = 0;
    repl::bytes_recv = 0;
    repl::bytes_sent = 0;
    repl::instructions_failed = 0;
    repl::insert_requests = 0;
    repl::remove_requests = 0;
    repl::find_requests = 0;
    repl::barch_requests = 0;
    repl::request_errors = 0;
    repl::attempted_routes = 0;
    repl::routes_succeeded = 0;
    repl::refused_connections = 0;
    repl::accept_errors = 0;
    repl::net_errors = 0;

    for (size_t i = 0; i < resp::err_count; ++i)
        resp::parse_errors[i].store(0, std::memory_order_relaxed);
}
