//
// Created by teejip on 8/12/25.
//

#include "commit_gate.h"
#include "counted_locks.h"
#include "test_jitter.h"
#include "info_api.h"
#include "traffic.h"
#include "module.h"
#include "vk_caller.h"
#include "sharded_store.h"
#include "keyspace_locks.h"
#include "swig_api.h"

#include "barch_apis.h"
#include "caller.h"
#include "conversion.h"
#include "module.h"
#include "shard.h"
#include "time_conversion.h"
#include "asio/detail/chrono.hpp"
#include "version.h"
#include "configuration.h"
#include "key_space.h"
#include "sastam.h"
#include "statistics.h"
#include "tx_session.h"
#include <fstream>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <unistd.h>
#ifdef _WIN32
#include <psapi.h>
#endif
auto start_time = std::chrono::high_resolution_clock::now();

template <typename T>
std::string tos(const T& in) {
    return std::to_string(in);
}
static double roundn(double value, int n) {
    double p10 = std::pow(10.0, n);
    return std::round(value * p10) / p10;
}
/**
 * resident set size of this process: /proc/self/statm on linux, the working set on
 * windows - 0 is returned if it can't be read
 */
static uint64_t get_rss_bytes() {
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS pmc{};
    if (!GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc)))
        return 0;
    return (uint64_t) pmc.WorkingSetSize;
#else
    std::ifstream statm("/proc/self/statm");
    uint64_t total_pages = 0, resident_pages = 0;
    if (!(statm >> total_pages >> resident_pages)) {
        return 0;
    }
    return resident_pages * (uint64_t) sysconf(_SC_PAGESIZE);
#endif
}
/**
 * format bytes the way redis does it in bytesToHuman: 0B, 1008.02K, 15.62G etc.
 */
static std::string human(uint64_t bytes) {
    static const char* units[] = {"B", "K", "M", "G", "T", "P"};
    if (bytes < 1024) {
        return tos(bytes) + "B";
    }
    double d = (double) bytes;
    size_t unit = 0;
    while (d >= 1024.0 && unit + 1 < sizeof(units) / sizeof(units[0])) {
        d /= 1024.0;
        ++unit;
    }
    char buffer[64];
    snprintf(buffer, sizeof(buffer), "%.2f%s", d, units[unit]);
    return buffer;
}
/**
 * redis renders the ratios and percentages in the memory section with two decimals
 */
static std::string fixed2(double value) {
    char buffer[64];
    snprintf(buffer, sizeof(buffer), "%.2f", value);
    return buffer;
}
static std::string ratio(uint64_t numerator, uint64_t denominator) {
    // nothing over nothing is 0, but something over nothing is not - an empty
    // space still holding an arena used to report a fragmentation ratio of
    // 0.00, which reads as "no fragmentation" when it means the opposite.
    // redis prints inf here and so do we. TODO 399
    if (denominator == 0) return numerator == 0 ? fixed2(0.0) : std::string("inf");
    return fixed2((double) numerator / (double) denominator);
}
static std::string perc(uint64_t numerator, uint64_t denominator) {
    if (denominator == 0) return fixed2(0.0) + "%";
    return fixed2(100.0 * (double) numerator / (double) denominator) + "%";
}
/**
 * a difference that may legitimately go negative (rss below the allocator total for instance)
 */
static std::string diff(uint64_t a, uint64_t b) {
    return tos((int64_t) a - (int64_t) b);
}
/**
 * What glibc's malloc has handed out and not had back, mmapped blocks included -
 * TODO 1021. Everything barch allocates outside its vmm arenas goes through malloc,
 * counted or not, so this less the counted part is what nothing counts. mallinfo2
 * walks every arena under its lock, so it is for INFO, not for a hot path. 0 where
 * there is no glibc.
 */
static uint64_t malloc_in_use() {
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
    const struct mallinfo2 m = mallinfo2();
    return m.uordblks + m.hblkhd;
#else
    return 0;
#endif
}
// taken once, the first time INFO has a real number, so a later write cannot move it.
// min() with used is so we never claim more startup than the process holds; doing that
// on every INFO made the figure track used as the first inserts grew the hybrid hash.
static std::atomic<uint64_t> frozen_startup{0};
static uint64_t freeze_startup_memory(uint64_t used) {
    uint64_t frozen = frozen_startup.load(std::memory_order_relaxed);
    if (frozen != 0) {
        return frozen;
    }
    uint64_t v = std::min<uint64_t>(get_startup_memory(), used);
    if (v == 0) {
        return 0;
    }
    uint64_t expected = 0;
    if (frozen_startup.compare_exchange_strong(expected, v, std::memory_order_relaxed)) {
        return v;
    }
    return expected;
}
extern "C"{
int INFO(caller& call, const arg_t& argv) {
    if (argv.size() == 3 && argv[1] == "SHARD") {
        uint64_t shard = 0;
        auto ks = call.kspace();
        // a key is stored encoded - a number as an integer, one holding the
        // separator as a composite - so it's routed encoded too, the way every
        // command routes it. The bytes as given name some other shard - TODO 531
        const auto shard_of_key = [&ks](art::value_type key) {
            auto converted = ks->encode_key(key);
            return ks->get_shard_index(converted.get_value());
        };
        if (argv[2].starts_with("#") && argv[2].size > 1) {
            if (!conversion::to_ui64(argv[2].sub(1), shard)) {
                shard = shard_of_key(argv[2]);
            }
            if (shard >= ks->get_shard_count()) {
                return call.push_error("shard number out of range");
            }
        }else {
            shard = shard_of_key(argv[2]);
        }
        auto s = ks->get(shard);
        // the arena counters are written under the latch, by writes and by the
        // range rebalancer moving keys - read them under it, the way INFO MEMORY
        // does. TSan caught it in TestInfoShard (TODO 531)
        shared_latch release(s->get_latch());
        std::string order = s->opt_ordered_keys ? "ordered" : "unordered";
        std::string index = s->opt_ordered_keys ? (s->hybrid_active() ? "ART+HASH" : "ART") : "HASH";
        std::string response =
        "# Shard\n\n"
        "number:"+tos(shard)+"\n"
        "index_physical:"+index+"\n"
        "index_logical:"+order+"\n"
        // how a key reaches this shard rather than how it is held once here. A key
        // space setting, reported per shard because this is where somebody looks
        "sharding:"+std::string(ks->opt_range_sharded ? "range" : "hash")+"\n"
        "size:"+tos(s->get_size())+"\n"
        "bytes_allocated:"+tos(s->get_ap().get_leaves().get_bytes_allocated() + s->get_ap().get_nodes().get_bytes_allocated()) + "\n"
        "virtual_allocated:"+tos(s->get_ap().get_leaves().get_allocated() + s->get_ap().get_nodes().get_allocated()) + "\n"
        // what the defrag pass decides on - bytes freed on the value pages per byte
        // still in use, so well above 1 once most values are gone; it moves pages
        // only above 0.3 - read under the same shared latch it reads it under.
        // TODO 565
        "leaf_fragmentation:"+fixed2(s->get_ap().get_leaves().fragmentation_ratio())+"\n"
        "foreign_flights:"+tos(static_cast<const barch::shard*>(s.get())->flights.size())+"\n"
        // the space's, like sharding: a test waits on it for a whole rebalance - TODO 903
        "maintenance_passes:"+tos(ks->maintenance_passes())+"\n"
        // empty and refusing saves, its own load or another shard's - TODO 904
        "load_failed:"+tos(s->holds_failed_load() ? 1 : 0)+"\n";

        call.push_vt(response);
        return 0;
    }
    std::string text;
    auto lower = [](std::string &text, const std::string& s) -> std::string {
        text = s;
        std::transform(text.begin(), text.end(), text.begin(), ::tolower);
        return text;
    };
    if (argv.size() == 2 && lower(text, argv[1].to_string()) == "memory") {
        art_statistics as = barch::get_statistics();
        // the arenas know the difference between what the data actually occupies (logical/virtual)
        // and what has been committed for it (physical) - leaves hold the dataset, nodes the index
        uint64_t leaf_logical = 0, node_logical = 0;
        uint64_t leaf_physical = 0, node_physical = 0;
        uint64_t free_list_bytes = 0, free_page_bytes = 0, spare_bytes = 0;
        uint64_t pages = 0, keys = 0, shards = 0;
        barch::all_shards([&](const barch::shard_ptr& s) {
            // see TODO 204 - all_shards calls back holding nothing
            shared_latch release(s->get_latch());
            auto& ap = s->get_ap();
            leaf_logical += ap.get_leaves().get_allocated();
            node_logical += ap.get_nodes().get_allocated();
            leaf_physical += ap.get_leaves().get_bytes_allocated();
            node_physical += ap.get_nodes().get_bytes_allocated();
            free_list_bytes += ap.get_leaves().get_bytes_in_free_list() + ap.get_nodes().get_bytes_in_free_list();
            // whole pages held for reuse, which the free lists never see, and
            // everything else the mapping could hand out - TODO 399
            free_page_bytes += ap.get_leaves().get_bytes_in_free_pages() + ap.get_nodes().get_bytes_in_free_pages();
            spare_bytes += ap.get_leaves().get_bytes_arena_spare() + ap.get_nodes().get_bytes_arena_spare();
            pages += ap.get_leaves().get_page_count() + ap.get_nodes().get_page_count();
            ++shards;
        });
        // apart from the walk above, space by space, so a range sharded space is held
        // together while it's counted - TODO 862. Meta keys left out - TODO 548
        barch::all_spaces([&](const std::string&, const barch::key_space_ptr& space) {
            keys += barch::sharded_store(space).shard_keys();
        });

        uint64_t used = get_total_memory();
        uint64_t peak = std::max(used, heap::peak_bytes());
        uint64_t rss = get_rss_bytes();
        uint64_t vmm = heap::vmm_allocated;
        // the file backed part of it: bounded by the device, not by RAM - TODO 341
        uint64_t named_vmm = heap::named_vmm_allocated;
        uint64_t startup = freeze_startup_memory(used);
        // dataset is what the keys and values occupy, everything else is overhead
        uint64_t dataset = leaf_logical;
        uint64_t overhead = used > dataset ? used - dataset : 0;
        uint64_t net = used > startup ? used - startup : 0;
        /*
         * The allocator view, meaning what redis means by it - TODO 399.
         *
         * allocated is what the data has asked for and still holds, active is
         * what the arenas hold to give it, and the difference between them is
         * what the allocator is sitting on: free lists, whole pages kept for
         * reuse, and the rounding at the end of each page. It used to report
         * allocated as `used` and active as `used + free lists`, which made
         * the difference the free lists alone - and those only see sub-page
         * frees, so deleting 30,000 keys and freeing 30MB showed a frag ratio
         * of 1.01 and nothing free anywhere.
         *
         * heap::allocated counts the mapped vmm arena, so used memory is
         * address space mapped rather than paged in; rss is what the process
         * actually holds, and anything mapped and not resident is the closest
         * thing barch has to jemalloc's muzzy pages.
         */
        uint64_t live = leaf_logical + node_logical;
        // the free pages are part of the spare, so they are not added twice
        uint64_t reusable = free_list_bytes + spare_bytes;
        uint64_t allocator_allocated = live;
        uint64_t allocator_active = used;
        uint64_t allocator_resident = rss;
        uint64_t allocator_muzzy = used > rss ? used - rss : 0;
        uint64_t maxmemory = barch::get_max_module_memory();
        if (maxmemory == std::numeric_limits<uint64_t>::max()) {
            maxmemory = 0; // redis reports an unbounded limit as 0
        }
        // what eviction and refusing writes compare with maxmemory - TODO 1021
        const uint64_t for_limit = statistics::memory_for_limit();
        const std::string closeness = maxmemory == 0 ? fixed2(0.0) : ratio(for_limit, maxmemory);
        const uint64_t in_malloc = malloc_in_use();
        // the heap's counted bytes that came from malloc: all of it but the arenas
        const uint64_t counted_malloc = used > vmm ? used - vmm : 0;
        std::string policy = barch::get_eviction_policy();
        if (policy == "none") {
            policy = "noeviction";
        }
        // one allocator since TODO 347 removed the malloc mode
        std::string allocator = "barch-vmm";

        std::string response =
        "# Memory\n\n"
        "used_memory:"+tos(used)+"\n"
        "used_memory_human:"+human(used)+"\n"
        "used_memory_rss:"+tos(rss)+"\n"
        "used_memory_rss_human:"+human(rss)+"\n"
        "used_memory_peak:"+tos(peak)+"\n"
        "used_memory_peak_human:"+human(peak)+"\n"
        "used_memory_peak_perc:"+perc(used, peak)+"\n"
        "used_memory_overhead:"+tos(overhead)+"\n"
        "used_memory_startup:"+tos(startup)+"\n"
        "used_memory_dataset:"+tos(dataset)+"\n"
        "used_memory_dataset_perc:"+perc(dataset, net)+"\n"
        "allocator_allocated:"+tos(allocator_allocated)+"\n"
        "allocator_active:"+tos(allocator_active)+"\n"
        "allocator_resident:"+tos(allocator_resident)+"\n"
        "allocator_muzzy:"+tos(allocator_muzzy)+"\n"
        "allocator_frag_ratio:"+ratio(allocator_active, allocator_allocated)+"\n"
        "allocator_frag_bytes:"+diff(allocator_active, allocator_allocated)+"\n"
        "allocator_rss_ratio:"+ratio(allocator_resident, allocator_active)+"\n"
        "allocator_rss_bytes:"+diff(allocator_resident, allocator_active)+"\n"
        "rss_overhead_ratio:"+ratio(rss, allocator_resident)+"\n"
        "rss_overhead_bytes:"+diff(rss, allocator_resident)+"\n"
        "total_system_memory:"+tos(heap::get_physical_memory_bytes())+"\n"
        "total_system_memory_human:"+human(heap::get_physical_memory_bytes())+"\n"
        "used_memory_lua:0\n"
        "used_memory_vm_eval:0\n"
        "used_memory_lua_human:0B\n"
        "used_memory_scripts_eval:0\n"
        "number_of_cached_scripts:0\n"
        "number_of_functions:"+tos(functions_by_name()->size())+"\n"
        // what the Luau VMs hold - the per session function states, the foreign fill
        // states and the scratch one SETF compiles against. See TODO 151
        "used_memory_luau:"+tos(statistics::luau_bytes)+"\n"
        "used_memory_luau_human:"+human(statistics::luau_bytes)+"\n"
        "luau_states:"+tos(statistics::luau_states)+"\n"
        "luau_functions_compiled:"+tos(statistics::luau_functions)+"\n"
        "luau_native_compiled:"+tos(statistics::luau_native_compiled)+"\n"
        "luau_deadline_checks:"+tos(statistics::luau_deadline_checks)+"\n"
        "use_after_free_tracked:"+tos(statistics::use_after_free_tracked)+"\n"
        "free_list_drops:"+tos(statistics::free_list_drops)+"\n"
        "luau_slices:"+tos(statistics::luau_slices)+"\n"
        "luau_parks:"+tos(statistics::luau_parks)+"\n"
        "wasm_slices:"+tos(statistics::wasm_slices)+"\n"
        "wasm_parks:"+tos(statistics::wasm_parks)+"\n"
        // function overtime - TODO 836
        "function_overtimes:"+tos(statistics::function_overtimes)+"\n"
        "function_overtime_full:"+tos(statistics::function_overtime_full)+"\n"
        "function_overtime_running:"+tos(statistics::function_overtime_running)+"\n"
        "number_of_libraries:0\n"
        "used_memory_vm_functions:0\n"
        "used_memory_vm_total:0\n"
        "used_memory_vm_total_human:0B\n"
        "used_memory_functions:0\n"
        "used_memory_scripts:0\n"
        "used_memory_scripts_human:0B\n"
        "maxmemory:"+tos(maxmemory)+"\n"
        "maxmemory_human:"+human(maxmemory)+"\n"
        "maxmemory_policy:"+policy+"\n"
        // how close the limit is: 1.00 is where writes are refused - TODO 1021
        "maxmemory_used:"+tos(for_limit)+"\n"
        "maxmemory_used_human:"+human(for_limit)+"\n"
        "maxmemory_closeness:"+closeness+"\n"
        // what malloc holds, and the part of it no barch counter sees - TODO 1021
        "used_memory_malloc:"+tos(in_malloc)+"\n"
        "used_memory_malloc_human:"+human(in_malloc)+"\n"
        "used_memory_malloc_uncounted:"+diff(in_malloc, counted_malloc)+"\n"
        "used_memory_zstd:"+tos(statistics::zstd_bytes)+"\n"
        "used_memory_wasm:"+tos(statistics::wasm_bytes)+"\n"
        "used_memory_raft_log:"+tos(statistics::raft_log_bytes)+"\n"
        "mem_fragmentation_ratio:"+ratio(rss, used)+"\n"
        "mem_fragmentation_bytes:"+diff(rss, used)+"\n"
        "mem_not_counted_for_evict:0\n"
        "mem_replication_backlog:0\n"
        "mem_total_replication_buffers:0\n"
        "mem_clients_slaves:0\n"
        // replies and requests waiting on connections, counted against maxmemory as
        // redis counts them - TODO 493. So nothing is "not counted for evict"
        "mem_clients_normal:"+tos(statistics::connection_buffer_bytes.load())+"\n"
        "mem_cluster_links:0\n"
        "mem_aof_buffer:0\n"
        "mem_allocator:"+allocator+"\n"
        "mem_overhead_db_hashtable_lut:"+tos(node_logical)+"\n"
        "mem_overhead_db_hashtable_rehashing:0\n"
        "active_defrag_running:"+tos(barch::get_active_defrag() ? 1 : 0)+"\n"
        "lazyfree_pending_objects:0\n"
        "lazyfreed_objects:"+tos(as.keys_evicted)+"\n"
        // barch specific memory detail - the numbers redis has no equivalent for
        "barch_keys:"+tos(keys)+"\n"
        "barch_work_mode:report\n"
        "barch_work_bytes:"+tos(barch::work::live.load())+"\n"
        "barch_work_peak_bytes:"+tos(barch::work::peak.load())+"\n"
        "barch_request_work_peak_bytes:"+tos(barch::work::request_peak.load())+"\n"
        "barch_request_work_over:"+tos(barch::work::request_over.load())+"\n"
        "barch_shared_work_over:"+tos(barch::work::shared_over.load())+"\n"
        +(barch::test::knob("heap_fail") || barch::test::knob("heap_fail_wake") ? "barch_test_heap_failures:"+tos(barch::work::heap_failures.load())+"\n" : std::string())+
        "barch_cgroup_current_bytes:"+tos(heap::cgroup_current_bytes())+"\n"
        "barch_input_bytes:"+tos(barch::measurement::input.live.load())+"\n"
        "barch_input_peak_bytes:"+tos(barch::measurement::input.peak.load())+"\n"
        "barch_output_bytes:"+tos(barch::measurement::output.live.load())+"\n"
        "barch_output_peak_bytes:"+tos(barch::measurement::output.peak.load())+"\n"
        "barch_shards:"+tos(shards)+"\n"
        "barch_pages:"+tos(pages)+"\n"
        "barch_vmm_bytes_allocated:"+tos(vmm)+"\n"
        "barch_named_vmm_bytes_allocated:"+tos(named_vmm)+"\n"
        "barch_named_vmm_bytes_allocated_human:"+human(named_vmm)+"\n"
        "barch_leaf_bytes_logical:"+tos(leaf_logical)+"\n"
        "barch_leaf_bytes_physical:"+tos(leaf_physical)+"\n"
        "barch_interior_bytes_logical:"+tos(node_logical)+"\n"
        "barch_interior_bytes_physical:"+tos(node_physical)+"\n"
        "barch_bytes_in_free_lists:"+tos(free_list_bytes)+"\n"
        // what could be handed out again without the arena growing - TODO 399.
        // free pages are ones given back whole; spare is those plus the tail
        // of the mapping that was never handed out
        "barch_bytes_in_free_pages:"+tos(free_page_bytes)+"\n"
        "barch_bytes_arena_spare:"+tos(spare_bytes)+"\n"
        "barch_bytes_reusable:"+tos(reusable)+"\n"
        "barch_bytes_reusable_human:"+human(reusable)+"\n"
        "barch_value_bytes_compressed:"+tos(as.value_bytes_compressed)+"\n"
        "barch_leaf_nodes:"+tos(as.leaf_nodes)+"\n"
        "barch_size_4_nodes:"+tos(as.node4_nodes)+"\n"
        "barch_size_16_nodes:"+tos(as.node16_nodes)+"\n"
        "barch_size_48_nodes:"+tos(as.node48_nodes)+"\n"
        "barch_size_256_nodes:"+tos(as.node256_nodes)+"\n"
        "barch_pages_evicted:"+tos(as.pages_evicted)+"\n"
        "barch_keys_evicted:"+tos(as.keys_evicted)+"\n"
        "barch_files_evicted:"+tos(as.files_evicted)+"\n"
        "barch_pages_defragged:"+tos(as.pages_defragged)+"\n"
        "barch_vmm_pages_defragged:"+tos(as.vmm_pages_defragged)+"\n"
        "barch_vmm_pages_popped:"+tos(as.vmm_pages_popped)+"\n"
        "barch_vmm_bytes_released:"+tos(as.vmm_bytes_released)+"\n"
        "barch_oom_avoided_inserts:"+tos(as.oom_avoided_inserts)+"\n"
        "barch_function_timeouts:"+tos(as.function_timeouts)+"\n"
        "barch_function_errors:"+tos(as.function_errors)+"\n"
        "barch_vacuum_count:"+tos(as.vacuums_performed)+"\n"
        "barch_last_vacuum_time:"+tos(as.last_vacuum_time)+"\n"
        /*
         * Traffic capture - TODO 328. These had no reader at all, and the only
         * sign that a recording had stopped early or could not be written was one
         * log line per process. `dropped` is the one that matters: a recording
         * with drops in it is not the session that ran.
         */
        "barch_traffic_recorded:"+tos(barch::traffic::recorded())+"\n"
        "barch_traffic_dropped:"+tos(barch::traffic::dropped())+"\n"
        "barch_traffic_bytes:"+tos(barch::traffic::bytes_written())+"\n"
        "barch_traffic_files:"+tos(barch::traffic::files())+"\n";

        call.push_vt(response);
        return 0;
    }
    if ((argv.size() == 2 || argv.size() == 3) && lower(text, argv[1].to_string()) == "commandstats") {

        auto functions = functions_by_name();
        std::string result = "";
        auto make_line = [&result, lower](const function_map::value_type& f) {
            std::string text;
            // one read each: these are written by every session thread, so the
            // line is built from a snapshot rather than re-reading a moving value
            const uint64_t calls = command_calls(f.second);
            if (calls > 0) { // for verbosity AND div-zero
                auto micros = (double)command_nanos(f.second)/1000.0f;
                std::string line = "cmdstat_";
                line += lower(text, f.first);
                line += ":";
                line += "calls=";
                line += std::to_string(calls);
                line += ",";
                line += "usec=";
                line += conversion::as_variable(roundn(micros,4)).s();
                line += ",";
                line += "avg_usec=";
                line += conversion::as_variable(roundn(roundn(micros/calls,4), 4)).s();
                const auto& memory = f.second.memory;
                line += ",heap_allocated_bytes=" + tos(memory.allocated.load());
                line += ",heap_peak_bytes=" + tos(memory.peak.load());
                line += ",scratch_written_bytes=" + tos(memory.scratch_written.load());
                line += "\n";
                result += line;
            }
        };
        if (argv.size() == 3) {
            auto f = functions->find(argv[2].to_string());
            if (f == functions->end()) {
                return call.push_error("function not found");
            }else {
                make_line(*f);
            }
        }else {
            for (const auto& f : *functions) {
                make_line(f);
            }
        }
        return call.push_vt(result);
    }
    if (argv.size() == 2 && argv[1] == "SERVER") {
        auto n = now();
        std::string port = std::to_string(barch::get_server_port());
        std::string os = "Linux x86_64";
        std::string response =
        "# Server\n\n"
        "redis_version:"
        BARCH_PROJECT_VERSION
        "\n"
        "redis_git_sha1:"
        BARCH_GIT_COMMIT_HASH
        "\n"
        "barch_version:"
        BARCH_PROJECT_VERSION
        "\n"
        "barch_git_sha1:"
        BARCH_GIT_COMMIT_HASH
        "\n"
        "barch_build_type:"
        BARCH_BUILD_TYPE
        "\n"
        "redis_git_dirty:1\n"
        "redis_build_id:0\n"
        "redis_mode:library\n"
        "os:"+os+"\n"
        "arch_bits:64\n"
        "monotonic_clock:POSIX clock_gettime\n"
        "multiplexing_api:epoll+io_uring\n"
        "atomicvar_api:c11-builtin\n"
        "gcc_version:12.2.0\n"
        "process_id:1\n"
        "process_supervised:no\n"
        "run_id:0\n"
        "tcp_port:"+port+"\n"
        "server_time_usec:"+tos(micros(n,start_time))+"\n"
        "uptime_in_seconds:"+tos(secs(n,start_time))+"\n"
        "uptime_in_days:"+tos(days(n,start_time))+"\n"
        "hz:10\n"
        "configured_hz:10\n"
        "lru_clock:0\n"
        "executable:_barch.so or liblbarch.so\n"
        "config_file:NONE/RESP\n"
        "io_threads_active:"+tos(std::thread::hardware_concurrency())+"\n"
        "listener0:name=tcp,bind=*,bind=-::*,port="+port+"\n"
        // the live session gauge, a property of the server rather than an error
        // counter, so the statistics page reads it under SERVER
        "redis_sessions:"+tos(statistics::repl::redis_sessions.load())+"\n"
        // stops the BARCH_TEST_JITTER knob has made - TODO 805
        "jitter_stops:"+tos(barch::test::jitter_stops().load())+"\n";

        call.push_vt(response);
        return 0;
    }
    // only what barch actually knows. redis's Clients section carries sixteen fields and
    // inventing the other fifteen would make INFO a worse source than no INFO at all -
    // blocked_clients is the one the valkey suite reads, through wait_for_blocked_client,
    // and it is the one that is real here. See DONE 120
    if (argv.size() == 2 && lower(text, argv[1].to_string()) == "clients") {
        std::string response =
        "# Clients\n\n"
        "blocked_clients:"+tos(statistics::blocked_clients.load())+"\n"
        "parked_wakeups:"+tos(statistics::parked_wakeups.load())+"\n"
        "query_limit_drops:"+tos(statistics::query_limit_drops.load())+"\n"
        "stream_waiting:"+tos((uint64_t) std::max<int64_t>(0, statistics::stream_waiting.load()))+"\n"
        "stream_wait_locked:"+tos(statistics::stream_wait_locked.load())+"\n"
        "collector_sweeps:"+tos(statistics::collector_sweeps.load())+"\n"
        "chain_mode_errors:"+tos(statistics::chain_mode_errors.load())+"\n"
        "blocked_keys:"+tos((uint64_t) std::max<int64_t>(0, statistics::blocked_keys.load()))+"\n";
        call.push_vt(response);
        return 0;
    }
    if (argv.size() == 2 && lower(text, argv[1].to_string()) == "foreign") {
        uint64_t inflight = 0;
        barch::all_spaces([&](const std::string&, const barch::key_space_ptr& ks) {
            inflight += ks->foreign_inflight.load();
        });
        std::string response =
        "# Foreign\n\n"
        "foreign_queries:"+tos(statistics::foreign_queries.load())+"\n"
        "foreign_misses:"+tos(statistics::foreign_misses.load())+"\n"
        "foreign_errors:"+tos(statistics::foreign_errors.load())+"\n"
        "foreign_waiters:"+tos(statistics::foreign_waiters.load())+"\n"
        "foreign_coalesced:"+tos(statistics::foreign_coalesced.load())+"\n"
        "foreign_overloaded:"+tos(statistics::foreign_overloaded.load())+"\n"
        "foreign_cancelled:"+tos(statistics::foreign_cancelled.load())+"\n"
        "foreign_inflight:"+tos(inflight)+"\n";
        call.push_vt(response);
        return 0;
    }
    // transactions - TODO 706: open now (live, and of those active and idle), and since
    // the last CONFIG RESETSTAT how many began, committed and aborted. Then a line for
    // each one open, saying what it's doing - TODO 720
    // `INFO transactions waiting` lists only the waiting ones - TODO 723
    if ((argv.size() == 2 || argv.size() == 3) && lower(text, argv[1].to_string()) == "transactions") {
        const bool waiting_only = argv.size() == 3;
        if (waiting_only && lower(text, argv[2].to_string()) != "waiting")
            return call.push_error("INFO transactions takes only WAITING after it");
        const int64_t live = std::max<int64_t>(0, statistics::tx_live.load());
        const int64_t active = std::min(live, std::max<int64_t>(0, statistics::tx_active.load()));
        std::string response =
        "# Transactions\n\n"
        "tx_live:"+tos((uint64_t) live)+"\n"
        "tx_active:"+tos((uint64_t) active)+"\n"
        "tx_idle:"+tos((uint64_t) (live - active))+"\n"
        "tx_layers:"+tos((uint64_t) std::max<int64_t>(0, statistics::tx_layers.load()))+"\n"
        "tx_layer_shards:"+tos((uint64_t) std::max<int64_t>(0, statistics::tx_layer_shards.load()))+"\n"
        "tx_layer_shards_made:"+tos(statistics::tx_layer_shards_made.load())+"\n"
        "scratch_spaces_taken:"+tos(statistics::scratch_spaces_taken.load())+"\n"
        "tx_overlays_made:"+tos(statistics::tx_overlays_made.load())+"\n"
        "change_log_syncs:"+tos(barch::aof::log::syncs_run.load())+"\n"
        "tx_begins:"+tos(statistics::tx_begins.load())+"\n"
        "tx_commits:"+tos(statistics::tx_commits.load())+"\n"
        "tx_aborts:"+tos(statistics::tx_aborts.load())+"\n"
        "tx_conflicts:"+tos(statistics::tx_conflicts.load())+"\n"
        "tx_deadlocks:"+tos(statistics::tx_deadlocks.load())+"\n"
        "tx_expired:"+tos(statistics::tx_expired.load())+"\n"
        "tx_over_limit:"+tos(statistics::tx_over_limit.load())+"\n"
        "tx_gate_reads_waiting:"+tos((uint64_t) std::max<int64_t>(0, barch::commit_gate::reads_waiting_now().load()))+"\n";
        // then each open transaction, the oldest first - TODO 720
        response += barch::tx_listing(waiting_only);
        call.push_vt(response);
        return 0;
    }
    // error counters for external monitoring - TODO 391. One section so a
    // scraper reads a single INFO and gets the whole alert set: script
    // outcomes, refused connections, socket failures, oom sheds and the
    // broad exceptions_raised they also feed. All five reset with the rest
    // under CONFIG RESETSTAT.
    if (argv.size() == 2 && lower(text, argv[1].to_string()) == "errors") {
        art_statistics as = barch::get_statistics();
        std::string response =
        "# Errors\n\n"
        "function_timeouts:"+tos(as.function_timeouts)+"\n"
        "function_stopped:"+tos(statistics::function_stopped)+"\n"
        "function_errors:"+tos(as.function_errors)+"\n"
        "function_overtime_full:"+tos(statistics::function_overtime_full)+"\n"
        "oom_avoided_inserts:"+tos(as.oom_avoided_inserts)+"\n"
        "refused_connections:"+tos(statistics::repl::refused_connections.load())+"\n"
        "accept_errors:"+tos(statistics::repl::accept_errors.load())+"\n"
        "net_errors:"+tos(statistics::repl::net_errors.load())+"\n"
        "request_errors:"+tos(statistics::repl::request_errors.load())+"\n"
        "resp_parse_errors:"+tos(statistics::resp::parse_errors_total())+"\n"
        "exceptions_raised:"+tos(as.exceptions_raised)+"\n";
        for (size_t i = 0; i < statistics::resp::err_count; ++i) {
            response += std::string(statistics::resp::parse_error_name(i)) + ":"
                      + tos(statistics::resp::parse_errors[i].load(std::memory_order_relaxed)) + "\n";
        }
        call.push_vt(response);
        return 0;
    }
    return call.push_error("not implemented");
}
}

extern "C" {
static auto startTime = std::chrono::high_resolution_clock::now();

int STATS(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();
    art_statistics as = barch::get_statistics();

    call.start_array();
    call.push_values({"heap_bytes_allocated", get_total_memory()});
    call.push_values({"vmm_bytes_allocated", heap::vmm_allocated});
    call.push_values({"named_vmm_bytes_allocated", heap::named_vmm_allocated});
    call.push_values({"luau_bytes_allocated", heap::luau_allocated});
    call.push_values({"value_bytes_compressed",as.value_bytes_compressed});
    call.push_values({ "last_vacuum_time", as.last_vacuum_time});
    call.push_values({ "vacuum_count", as.vacuums_performed});
    call.push_values({ "bytes_addressable", as.bytes_allocated});
    call.push_values({ "interior_bytes_addressable", as.bytes_interior});
    call.push_values({ "leaf_nodes", as.leaf_nodes});
    call.push_values({ "size_4_nodes", as.node4_nodes});
    call.push_values({ "size_16_nodes", as.node16_nodes});
    call.push_values({ "size_48_nodes", as.node48_nodes});
    call.push_values({ "size_256_nodes", as.node256_nodes});
    call.push_values({ "size_256_occupancy", as.node256_occupants});
    call.push_values({ "leaf_nodes_replaced", as.leaf_nodes_replaced});
    call.push_values({ "pages_evicted", as.pages_evicted});
    call.push_values({ "keys_evicted", as.keys_evicted});
    call.push_values({ "files_evicted", as.files_evicted});
    call.push_values({ "pages_defragged", as.pages_defragged});
    call.push_values({ "vmm_pages_defragged", as.vmm_pages_defragged});
    call.push_values({ "vmm_pages_popped", as.vmm_pages_popped});
    call.push_values({ "vmm_bytes_released", as.vmm_bytes_released});
    call.push_values({ "read_locks_active", as.read_locks_active});
    call.push_values({ "write_locks_active", as.write_locks_active});
    call.push_values({ "exceptions_raised", as.exceptions_raised});
    call.push_values({ "maintenance_cycles", as.maintenance_cycles});
    call.push_values({ "shards", as.shards});
    call.push_values({ "local_calls", as.local_calls});
    call.push_values({ "max_spin", as.max_spin});
    call.push_values({"logical_allocated", as.logical_allocated});
    call.push_values({"connection_buffer_bytes", as.connection_buffer_bytes});
    call.push_values({"bytes_in_free_lists", as.bytes_in_free_lists});
    // whole pages the arenas hold for reuse, which the free lists never see.
    // Walked rather than counted - see get_bytes_in_free_pages. TODO 399
    uint64_t free_page_bytes = 0, spare_bytes = 0;
    barch::all_shards([&](const barch::shard_ptr& s) {
        shared_latch release(s->get_latch());
        auto& ap = s->get_ap();
        free_page_bytes += ap.get_leaves().get_bytes_in_free_pages()
                         + ap.get_nodes().get_bytes_in_free_pages();
        spare_bytes += ap.get_leaves().get_bytes_arena_spare()
                     + ap.get_nodes().get_bytes_arena_spare();
    });
    call.push_values({"bytes_in_free_pages", free_page_bytes});
    call.push_values({"bytes_arena_spare", spare_bytes});
    call.push_values({"bytes_reusable",
                      (uint64_t) as.bytes_in_free_lists + spare_bytes});
    call.push_values({"oom_avoided_inserts", as.oom_avoided_inserts});
    call.push_values({"function_timeouts", as.function_timeouts});
    call.push_values({"function_stopped", statistics::function_stopped.load()});
    call.push_values({"function_errors", as.function_errors});
    call.push_values({"keys_found", as.keys_found});
    call.push_values({"foreign_queries", statistics::foreign_queries.load()});
    call.push_values({"foreign_misses", statistics::foreign_misses.load()});
    call.push_values({"foreign_errors", statistics::foreign_errors.load()});
    call.push_values({"foreign_waiters", statistics::foreign_waiters.load()});
    call.push_values({"foreign_coalesced", statistics::foreign_coalesced.load()});
    call.push_values({"foreign_overloaded", statistics::foreign_overloaded.load()});
    call.push_values({"foreign_cancelled", statistics::foreign_cancelled.load()});
    call.push_values({"foreign_slow", statistics::foreign_slow.load()});
    // the connection and call error counters the INFO ERRORS alert set is built
    // from, so STATS alone is enough to scrape them
    call.push_values({"accept_errors", statistics::repl::accept_errors.load()});
    call.push_values({"net_errors", statistics::repl::net_errors.load()});
    call.push_values({"refused_connections", statistics::repl::refused_connections.load()});
    call.push_values({"request_errors", statistics::repl::request_errors.load()});
    call.push_values({"resp_parse_errors", statistics::resp::parse_errors_total()});
    for (size_t i = 0; i < statistics::resp::err_count; ++i) {
        call.push_values({statistics::resp::parse_error_name(i),
                          statistics::resp::parse_errors[i].load(std::memory_order_relaxed)});
    }
    // writes a replica never got: dropped when it fell behind, and every one after
    // until it's PUBLISHed again - TODO 573
    call.push_values({"instructions_failed", statistics::repl::instructions_failed.load()});
    call.end_array();
    return 0;
}
/* B.STATISTICS
 *
 * get memory statistics. */
int cmd_STATS(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, STATS);
}
int OPS(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();

    art_ops_statistics as = barch::get_ops_statistics();
    call.start_array();
    call.push_values({"delete_ops", as.delete_ops});
    call.push_values({"retrieve_ops", as.get_ops});
    call.push_values({"insert_ops", as.insert_ops});
    call.push_values({"iterations", as.iter_ops});
    call.push_values({"range_iterations", as.iter_range_ops});
    call.push_values({"lower_bound_ops", as.lb_ops});
    call.push_values({"maximum_ops", as.max_ops});
    call.push_values({"minimum_ops", as.min_ops});
    call.push_values({"range_ops", as.range_ops});
    call.push_values({"set_ops", as.set_ops});
    call.push_values({"size_ops", as.size_ops});
    call.push_values({"foreign_queries", statistics::foreign_queries.load()});
    call.push_values({"foreign_misses", statistics::foreign_misses.load()});
    call.push_values({"foreign_errors", statistics::foreign_errors.load()});
    call.push_values({"foreign_waiters", statistics::foreign_waiters.load()});
    call.push_values({"foreign_coalesced", statistics::foreign_coalesced.load()});
    call.push_values({"foreign_overloaded", statistics::foreign_overloaded.load()});
    call.push_values({"foreign_cancelled", statistics::foreign_cancelled.load()});
    call.push_values({"foreign_slow", statistics::foreign_slow.load()});
    call.end_array();
    return 0;
}
/* B.OPS
 *
 * get data structure ops. */
int cmd_OPS(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, OPS);
}
int HEAPBYTES(caller& call, const arg_t& argv) {
    //compressed_release release;
    if (argv.size() != 1)
        return call.wrong_arity();;
    auto vbytes = 0ll;
    barch::sharded_store store(call.kspace());
    // as SIZE: allocator byte counts are reads
    store.each_shard_read([&](const barch::shard_ptr& s) {
        vbytes += s->get_ap().get_nodes().get_bytes_allocated() + s->get_ap().get_leaves().get_bytes_allocated();
    });
    return call.push_ll( (int64_t) heap::allocated + vbytes);
}
int cmd_HEAPBYTES(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HEAPBYTES);
}
int cmd_VACUUM(ValkeyModuleCtx *ctx, ValkeyModuleString **, int argc) {

    if (argc != 1)
        return ValkeyModule_WrongArity(ctx);
    size_t result = 0;
    return ValkeyModule_ReplyWithLongLong(ctx, (int64_t) result);
}
int cmd_MILLIS(ValkeyModuleCtx *ctx, ValkeyModuleString **, int) {
    auto t = std::chrono::high_resolution_clock::now();
    const auto d = std::chrono::duration_cast<std::chrono::milliseconds>(t - startTime);
    return ValkeyModule_ReplyWithLongLong(ctx, d.count());
}
}

int add_info_api(ValkeyModuleCtx *ctx) {
    if (ValkeyModule_CreateCommand(ctx, NAME(STATS), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(OPS), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(MILLIS), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(VACUUM), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HEAPBYTES), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}

/* what a RESP client can ask about the server itself. HEAPBYTES, VACUUM and MILLIS are
 * registered with the valkey module above but not here - they have never been reachable
 * over RESP, and that is left as it was. */
void register_info_api(function_map& r) {
    r["INFO"] = {::INFO,{"read","stats"}};
    r["STATS"] = {::STATS,{"read","stats"}};
    r["OPS"] = {::OPS,{"read","stats"}};
}
