//
// Created by linuxlite on 3/13/25.
//

#include "../external/include/valkeymodule.h"
#include "configuration.h"
#include "work_memory.h"
#include <charconv>
#include "data_dir.h"
#include "sharded_store.h"
#include <cstdlib>
#include <algorithm>
#include <atomic>
#include <limits>
#include <string>
#include <regex>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include "art/art.h"
#include "module.h"
#include "rpc/server.h"
#include "rpc/restarter.h"
#include "function_sync.h"
#include "traffic.h"
#define unused_arg
static bool is_on(const std::string& val) {
    return (val == "on" || val == "true" || val == "yes");
}

static bool is_float(const std::string& buffer) {
    if (buffer.empty()) return false;
    char* ptr = nullptr;
    const char * cdata = buffer.c_str();
    const char * ed = cdata + buffer.length();
    //auto dv =
        std::strtod(cdata, &ptr);
    if (ptr != ed) return false;
    return true;
}



/*
 * config_mutex is the last lock taken: a shard latch is never taken under it -
 * TODO 847. Shard code reads settings while it holds its latch (run_defrag and
 * get_max_defrag_page_count), so a CONFIG SET that walked the shards under
 * config_mutex deadlocked against it. TSan can't see that cycle, since the latch
 * only gives it acquire/release. This counts the holds on each thread so a walk
 * over the shards can refuse to start under one.
 */
static thread_local int config_holds = 0;
struct config_lock_t {
    std::recursive_mutex m{};
    void lock() { m.lock(); ++config_holds; }
    bool try_lock() {
        if (!m.try_lock()) return false;
        ++config_holds;
        return true;
    }
    void unlock() { --config_holds; m.unlock(); }
};
bool barch::config_held_by_this_thread() {
    return config_holds > 0;
}
// why the last set on this thread was refused, when a set says - TODO 1121
static thread_local std::string configuration_refusal;
std::string barch::take_configuration_refusal() {
    return std::exchange(configuration_refusal, {});
}

struct config_state {
    config_state() = default;
    config_lock_t config_mutex{};
    barch::configuration_record record;
    // these values are kept for reflection

    heap::string compression_type{"none"};
    heap::string min_compressed_size{};
    heap::string eviction_type{"none"};
    // what SELECT <n> puts in front of the number to name the key space it selects. See
    // the SELECT note in the docs: barch has named key spaces where redis has numbered
    // databases, so a number has to become a name somehow, and which name is a choice
    heap::string db_number_prefix{"db"};
    heap::string max_memory_bytes{};
    heap::string max_resp_connections{"2000"};
    heap::string min_fragmentation_ratio{};
    heap::string pre_evict_thresh{};
    heap::string max_defrag_page_count{};
    heap::string max_scan_iterators{};
    heap::string iteration_worker_count{};
    heap::string internal_shards{"17"};
    heap::string maintenance_poll_delay{};
    heap::string active_defrag{};
    heap::string traffic_capture{"off"};
    heap::string traffic_file{"barch_traffic.dat"};
    heap::string traffic_max_bytes{"0"};
    heap::string cgroup_memory_control{"off"};
    heap::string cgroup_memory_headroom{"67108864"};
    heap::string cgroup_memory_path{"off"};
    heap::string aof_durability{"timer"};
    heap::string aof_dir{"off"};
    heap::string node_aof{"off"};
    heap::string queue_dir{"off"};
    heap::string traffic_headers{"off"};
    heap::string log_page_access_trace{};
    heap::string use_after_free_check{"off"};
    heap::string save_interval{};
    heap::string max_modifications_before_save{};
    heap::string external_host{};
    heap::string bind_interface{"0.0.0.0"};
    heap::string listen_port{};
    heap::string rpc_max_buffer{};
    heap::string rpc_query_buffer_limit{};
    heap::string rpc_client_max_wait_ms{};
    heap::string rpc_timeout_s{};
    heap::string foreign_timeout_ms{};
    heap::string foreign_pool_max_age_ms{};
    heap::string foreign_script_insns{};
    heap::string function_slice_insns{};
    heap::string function_log_insns{};
    heap::string function_wasm_insns{};
    heap::string function_wasm_max_mb{};
    heap::string function_overtime_max{};
    heap::string function_overtime_threads{};
    heap::string function_overtime_max_ms{};
    heap::string tx_overlay_pool_bytes{};
    heap::string tx_max_keys{};
    heap::string tx_max_bytes{};
    heap::string tx_max_age_ms{};
    heap::string tx_lock_wait_ms{};
    heap::string function_deadline_ms{};
    heap::string function_deadline_max_ms{};
    heap::string function_slice_max_insns{};
    heap::string function_wall_factor{};
    heap::string function_max_depth{};
    heap::string jump_factor{};
    heap::string ordered_keys{};
    heap::string hybrid_keys{};
    heap::string functions_dir{"off"};
    /** where an arena's pages are mapped from; "off" is anonymous memory - TODO 239 */
    heap::string arena_dir{"off"};
    /** which of a space's arenas map from it: all, leaves, nodes, off - TODO 264 */
    heap::string arena_map{"all"};
    heap::string functions_sync_ms{"0"};
    heap::string functions_git_pull{"off"};
    heap::string functions_git_branch{"main"};
    heap::string checkpoint_key{"off"};
    heap::string functions_git_commit{"off"};
    heap::string functions_git_ssh_key{"off"};
    heap::string server_port{};
    heap::string raft_port{};
    heap::string cluster_heartbeat_ms{};
    heap::string raft_snapshot_entries{};
    heap::string raft_shards{"128"};
    heap::string raft_tls{"off"};
    heap::string server_binding{};
    heap::string static_bloom_filter{};
    heap::vector<std::string> valid_evictions = {
        "volatile-lru", "allkeys-lru", "volatile-lfu", "allkeys-lfu", "volatile-random", "allkeys-random",
        "volatile-ttl", "none", "no", "nil", "null"
    };
    heap::vector<std::string> valid_on_off = {"on", "true", "off", "yes", "no", "null", "nil", "false"};

    heap::vector<std::string> valid_compression = {"zstd", "none", "off", "no", "null", "nil"};
    heap::vector<std::string> valid_defrag = valid_on_off;
    heap::vector<std::string> valid_traffic_capture = valid_on_off;
    // we want alloc tests but the db has to be created with alloc tests in the first place
    heap::vector<std::string> valid_alloc_tests = valid_on_off;
    heap::vector<std::string> valid_ordered_keys = valid_on_off;
    heap::vector<std::string> valid_hybrid_keys = valid_on_off;

    heap::string tls_pem_certificate_chain_file{};
    heap::string tls_private_key_file{};
    heap::string tls_tmp_dh_file{};

};

static config_state& state() {
    static config_state s;
    return s;
}
static barch::configuration_record& cfg() {
    return state().record;
}

// Hot getters skip config_mutex (every insert checks max memory). CONFIG SET
// still takes the mutex for the strings; these atomics are what the unlocked
// readers actually look at. See TODO 214.
static std::atomic<uint64_t> live_max_memory{std::numeric_limits<uint64_t>::max()};
static std::atomic<double> live_pre_evict{0.85};
// read by every space and shard as it's built, which is not under config_mutex -
// TODO 553, TODO 554
static std::atomic<bool> live_ordered_keys{true};
static std::atomic<bool> live_hybrid_keys{true};
// read by every shard's maintenance tick, so a change reaches the spaces already
// there - TODO 605
static std::atomic<bool> live_active_defrag{true};
// read by every compression pass and every compress call, while CONFIG SET can
// change it - TODO 824 found the race when a test switched it during a pass
static std::atomic<bool> live_compression{false};
static restarter restart;

template<typename VT>
bool check_type(const std::string &et, const VT &valid) {
    return std::any_of(valid.begin(), valid.end(), [&et](const std::string &val) {
        return et.find(val) != std::string::npos;
    });
}

static ValkeyModuleString *GetRPCMaxBuffer(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_memory_bytes.c_str(), state().max_memory_bytes.length());;
}

static int SetRPCMaxBuffer(const std::string& test_rpc_max_buffer) {
    std::regex check("[0-9]+[k,K,m,M,g,G]?");
    if (!std::regex_match(test_rpc_max_buffer, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().rpc_max_buffer = test_rpc_max_buffer;
    char *notn = nullptr;
    const char *str = state().rpc_max_buffer.c_str();
    const char *end = str + state().rpc_max_buffer.length();

    uint64_t n_rpc_max_buffer = std::strtoull(str, &notn, 10);
    while (notn != nullptr && notn != end) {
        switch (*notn) {
            case 'k':
            case 'K':
                n_rpc_max_buffer = n_rpc_max_buffer * 1024;
                break;
            case 'm':
            case 'M':
                n_rpc_max_buffer = n_rpc_max_buffer * 1024 * 1024;
                break;
            case 'g':
            case 'G':
                n_rpc_max_buffer = n_rpc_max_buffer * 1024 * 1024 * 1024;
                break;
            default: // just skip other noise
                break;
        }
        ++notn;
    }
    cfg().rpc_max_buffer = n_rpc_max_buffer;
    return VALKEYMODULE_OK;
}

static int SetRPCMaxBuffer(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string test_rpc_max_buffer = ValkeyModule_StringPtrLen(val, nullptr);
    return SetRPCMaxBuffer(test_rpc_max_buffer);
}
static int ApplyRPCMaxBuffer(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
/*
 * A parked client keeps sending, and the park reads it all into the parser so it can
 * see the client go. TCP holds a FIN behind data the server won't take, so a bound
 * on what is read would hide it. Past this many kept bytes the client is closed
 * instead, as redis does with client-query-buffer-limit - TODO 924.
 */
static ValkeyModuleString *GetRPCQueryBufferLimit(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().rpc_query_buffer_limit.c_str(), state().rpc_query_buffer_limit.length());
}

static int SetRPCQueryBufferLimit(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().rpc_query_buffer_limit = val;
    char *ep = nullptr;
    cfg().rpc_query_buffer_limit = std::strtoull(val.c_str(), &ep, 10);
    return VALKEYMODULE_OK;
}
static int SetRPCQueryBufferLimit(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                  ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    return SetRPCQueryBufferLimit(value);
}
static int ApplyRPCQueryBufferLimit(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetRPCClientMaxWait(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_memory_bytes.c_str(), state().max_memory_bytes.length());;
}

static int SetRPCClientMaxWait(const std::string& test_rpc_client_max_wait_ms) {
    std::regex check("[0-9]+");
    if (!std::regex_match(test_rpc_client_max_wait_ms, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().rpc_client_max_wait_ms = test_rpc_client_max_wait_ms;
    char *notn = nullptr;
    // this used to read state().rpc_max_buffer, so the wait was set from whatever that
    // other variable happened to hold - zero on a server where it had never been set
    const char *str = state().rpc_client_max_wait_ms.c_str();
    const char *end = str + state().rpc_client_max_wait_ms.length();

    uint64_t n_rpc_max_client_wait_ms = std::strtoull(str, &notn, 10);
    if (notn != nullptr && notn != end) {
        return VALKEYMODULE_ERR;
    }
    cfg().rpc_client_max_wait_ms = n_rpc_max_client_wait_ms;
    return VALKEYMODULE_OK;
}

static int SetRPCClientMaxWait(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string test_rpc_client_max_wait_ms = ValkeyModule_StringPtrLen(val, nullptr);
    return SetRPCClientMaxWait(test_rpc_client_max_wait_ms);
}
static int ApplyRPCClientMaxWait(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}

/*
 * How long a node-to-node socket may take to connect, and how long any one read
 * or write on it may stay silent - TODO 1063. It was 30 seconds with no way to
 * change it, and the space copy's stream had no limit at all. 0 is refused: it
 * would fail every read before it started.
 */
static ValkeyModuleString *GetRpcTimeoutS(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().rpc_timeout_s.c_str(),
                                     state().rpc_timeout_s.length());
}

static int SetRpcTimeoutS(const std::string& val) {
    std::regex check("[1-9][0-9]{0,6}");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().rpc_timeout_s = val;
    char *end = nullptr;
    const uint64_t s = std::strtoull(val.c_str(), &end, 10);
    cfg().rpc_connect_to_s = s;
    cfg().rpc_read_to_s = s;
    cfg().rpc_write_to_s = s;
    return VALKEYMODULE_OK;
}

static int SetRpcTimeoutS(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                          ValkeyModuleString **unused_arg) {
    return SetRpcTimeoutS(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyRpcTimeoutS(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetForeignTimeoutMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().foreign_timeout_ms.c_str(),
                                     state().foreign_timeout_ms.length());
}

static int SetForeignTimeoutMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().foreign_timeout_ms = val;
    char *end = nullptr;
    cfg().foreign_timeout_ms = std::strtoull(val.c_str(), &end, 10);
    return VALKEYMODULE_OK;
}

static int SetForeignTimeoutMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetForeignTimeoutMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyForeignTimeoutMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetForeignPoolMaxAgeMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().foreign_pool_max_age_ms.c_str(),
                                     state().foreign_pool_max_age_ms.length());
}

static int SetForeignPoolMaxAgeMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().foreign_pool_max_age_ms = val;
    char *end = nullptr;
    cfg().foreign_pool_max_age_ms = std::strtoull(val.c_str(), &end, 10);
    return VALKEYMODULE_OK;
}

static int SetForeignPoolMaxAgeMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                  ValkeyModuleString **unused_arg) {
    return SetForeignPoolMaxAgeMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyForeignPoolMaxAgeMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetForeignScriptInsns(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().foreign_script_insns.c_str(),
                                     state().foreign_script_insns.length());
}

static int SetForeignScriptInsns(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().foreign_script_insns = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    if (n == 0) n = 1;
    cfg().foreign_script_insns = n;
    return VALKEYMODULE_OK;
}

static int SetForeignScriptInsns(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetForeignScriptInsns(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyForeignScriptInsns(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
/*
 * A function's instruction slice and its deadline.
 *
 * These used to be borrowed from foreign: the budget was `foreign_script_insns` and
 * the bound was the space's `foreign_query_timeout_ms`. A fill and a command a client
 * invoked are not the same risk, and since a script yields rather than dying the
 * instruction count is a *slice* size while the deadline is the real bound - so they
 * are named for what they now are. See TODO 98 I.2.
 */
static ValkeyModuleString *GetFunctionSliceInsns(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_slice_insns.c_str(),
                                     state().function_slice_insns.length());
}

static int SetFunctionSliceInsns(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_slice_insns = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    if (n == 0) n = 1;
    cfg().function_slice_insns = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionSliceInsns(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionSliceInsns(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionSliceInsns(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// the cap on a function run from a Raft log - TODO 673
static ValkeyModuleString *GetFunctionLogInsns(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_log_insns.c_str(),
                                     state().function_log_insns.length());
}

static int SetFunctionLogInsns(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_log_insns = val;
    uint64_t n = std::strtoull(val.c_str(), nullptr, 10);
    if (n == 0) n = 1;
    cfg().function_log_insns = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionLogInsns(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionLogInsns(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionLogInsns(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// a WASM function's instruction cap - TODO 820. WAMR counts in an int, so it
// can't go past 2,147,483,647
static ValkeyModuleString *GetFunctionWasmInsns(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_wasm_insns.c_str(),
                                     state().function_wasm_insns.length());
}

static int SetFunctionWasmInsns(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    uint64_t n = std::strtoull(val.c_str(), nullptr, 10);
    if (val.size() > 10 || n > 2147483647ull) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_wasm_insns = val;
    if (n == 0) n = 1;
    cfg().function_wasm_insns = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionWasmInsns(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionWasmInsns(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionWasmInsns(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// how far one WASM instance's linear memory may grow, in MB - TODO 820
static ValkeyModuleString *GetFunctionWasmMaxMb(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_wasm_max_mb.c_str(),
                                     state().function_wasm_max_mb.length());
}

static int SetFunctionWasmMaxMb(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    uint64_t n = std::strtoull(val.c_str(), nullptr, 10);
    if (val.size() > 6 || n > 65536) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_wasm_max_mb = val;
    if (n == 0) n = 1;
    cfg().function_wasm_max_mb = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionWasmMaxMb(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionWasmMaxMb(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionWasmMaxMb(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// function_overtime_threads' default: a quarter of the cores, and at least one
static uint64_t overtime_threads_default() {
    const uint64_t cores = std::thread::hardware_concurrency();
    return std::max<uint64_t>(1, cores / 4);
}

static const std::string& default_overtime_threads() {
    static const std::string s = std::to_string(overtime_threads_default());
    return s;
}

// ===========================================================================================================
// how many calls past their deadline may go on at once - TODO 836. 0 is none
static ValkeyModuleString *GetFunctionOvertimeMax(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_overtime_max.c_str(),
                                     state().function_overtime_max.length());
}

static int SetFunctionOvertimeMax(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    uint64_t n = std::strtoull(val.c_str(), nullptr, 10);
    if (val.size() > 7 || n > 1000000ull) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_overtime_max = val;
    cfg().function_overtime_max = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionOvertimeMax(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionOvertimeMax(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionOvertimeMax(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// the threads calls in overtime run on - TODO 836. Read when the first call goes into
// overtime, so a change after that waits for a restart
static ValkeyModuleString *GetFunctionOvertimeThreads(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_overtime_threads.c_str(),
                                     state().function_overtime_threads.length());
}

static int SetFunctionOvertimeThreads(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    uint64_t n = std::strtoull(val.c_str(), nullptr, 10);
    if (val.size() > 4 || n < 1ull || n > 1024ull) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_overtime_threads = val;
    cfg().function_overtime_threads = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionOvertimeThreads(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionOvertimeThreads(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionOvertimeThreads(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// the CPU time a call gets in overtime - TODO 836
static ValkeyModuleString *GetFunctionOvertimeMaxMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_overtime_max_ms.c_str(),
                                     state().function_overtime_max_ms.length());
}

static int SetFunctionOvertimeMaxMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    uint64_t n = std::strtoull(val.c_str(), nullptr, 10);
    if (val.size() > 9 || n < 1ull || n > 86400000ull) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_overtime_max_ms = val;
    cfg().function_overtime_max_ms = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionOvertimeMaxMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionOvertimeMaxMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionOvertimeMaxMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// how much a kept transaction overlay may have mapped - TODO 711
static ValkeyModuleString *GetTxOverlayPoolBytes(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tx_overlay_pool_bytes.c_str(),
                                     state().tx_overlay_pool_bytes.length());
}

static int SetTxOverlayPoolBytes(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().tx_overlay_pool_bytes = val;
    cfg().tx_overlay_pool_bytes = std::strtoull(val.c_str(), nullptr, 10);
    return VALKEYMODULE_OK;
}

static int SetTxOverlayPoolBytes(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetTxOverlayPoolBytes(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyTxOverlayPoolBytes(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// how many keys a transaction may hold, written and read - TODO 701
static ValkeyModuleString *GetTxMaxKeys(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tx_max_keys.c_str(), state().tx_max_keys.length());
}

static int SetTxMaxKeys(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().tx_max_keys = val;
    cfg().tx_max_keys = std::strtoull(val.c_str(), nullptr, 10);
    return VALKEYMODULE_OK;
}

static int SetTxMaxKeys(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                  ValkeyModuleString **unused_arg) {
    return SetTxMaxKeys(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyTxMaxKeys(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// how many bytes a transaction may hold, written and read - TODO 701
static ValkeyModuleString *GetTxMaxBytes(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tx_max_bytes.c_str(), state().tx_max_bytes.length());
}

static int SetTxMaxBytes(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().tx_max_bytes = val;
    cfg().tx_max_bytes = std::strtoull(val.c_str(), nullptr, 10);
    return VALKEYMODULE_OK;
}

static int SetTxMaxBytes(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                  ValkeyModuleString **unused_arg) {
    return SetTxMaxBytes(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyTxMaxBytes(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// how long a transaction may stay open - TODO 701
static ValkeyModuleString *GetTxMaxAgeMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tx_max_age_ms.c_str(), state().tx_max_age_ms.length());
}

static int SetTxMaxAgeMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().tx_max_age_ms = val;
    cfg().tx_max_age_ms = std::strtoull(val.c_str(), nullptr, 10);
    return VALKEYMODULE_OK;
}

static int SetTxMaxAgeMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                  ValkeyModuleString **unused_arg) {
    return SetTxMaxAgeMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyTxMaxAgeMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// how long a pessimistic transaction waits for a key lock - TODO 719
static ValkeyModuleString *GetTxLockWaitMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tx_lock_wait_ms.c_str(), state().tx_lock_wait_ms.length());
}

static int SetTxLockWaitMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().tx_lock_wait_ms = val;
    cfg().tx_lock_wait_ms = std::strtoull(val.c_str(), nullptr, 10);
    return VALKEYMODULE_OK;
}

static int SetTxLockWaitMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                  ValkeyModuleString **unused_arg) {
    return SetTxLockWaitMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyTxLockWaitMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetFunctionDeadlineMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_deadline_ms.c_str(),
                                     state().function_deadline_ms.length());
}

static int SetFunctionDeadlineMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_deadline_ms = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    if (n == 0) n = 1;
    cfg().function_deadline_ms = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionDeadlineMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionDeadlineMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionDeadlineMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetFunctionDeadlineMaxMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_deadline_max_ms.c_str(),
                                     state().function_deadline_max_ms.length());
}

static int SetFunctionDeadlineMaxMs(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_deadline_max_ms = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    cfg().function_deadline_max_ms = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionDeadlineMaxMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionDeadlineMaxMs(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionDeadlineMaxMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetFunctionSliceMaxInsns(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_slice_max_insns.c_str(),
                                     state().function_slice_max_insns.length());
}

static int SetFunctionSliceMaxInsns(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_slice_max_insns = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    cfg().function_slice_max_insns = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionSliceMaxInsns(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionSliceMaxInsns(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionSliceMaxInsns(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetFunctionWallFactor(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_wall_factor.c_str(),
                                     state().function_wall_factor.length());
}

static int SetFunctionWallFactor(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_wall_factor = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    cfg().function_wall_factor = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionWallFactor(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionWallFactor(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionWallFactor(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *GetFunctionMaxDepth(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().function_max_depth.c_str(),
                                     state().function_max_depth.length());
}

static int SetFunctionMaxDepth(const std::string& val) {
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().function_max_depth = val;
    char *end = nullptr;
    uint64_t n = std::strtoull(val.c_str(), &end, 10);
    if (n == 0) n = 1;
    cfg().function_max_depth = n;
    return VALKEYMODULE_OK;
}

static int SetFunctionMaxDepth(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionMaxDepth(ValkeyModule_StringPtrLen(val, nullptr));
}

static int ApplyFunctionMaxDepth(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// clustering - TODO 610. Read when the cluster starts, so a change takes effect at the next start
static bool parse_u64(const std::string& v, uint64_t& out) {
    if (v.empty() || v.size() > 19 || !std::all_of(v.begin(), v.end(), ::isdigit))
        return false;
    out = std::strtoull(v.c_str(), nullptr, 10);
    return true;
}
static ValkeyModuleString *GetRaftPort(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().raft_port.c_str(), state().raft_port.length());
}
static int SetRaftPort(const std::string& v) {
    uint64_t n = 0;
    // group n listens on raft_port + n, so leave room above it
    if (!parse_u64(v, n) || n > 65000)
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    state().raft_port = v;
    cfg().raft_port = n;
    return VALKEYMODULE_OK;
}
static int SetRaftPort(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                       ValkeyModuleString **unused_arg) {
    return SetRaftPort(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyRaftPort(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *GetClusterHeartbeatMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().cluster_heartbeat_ms.c_str(),
                                     state().cluster_heartbeat_ms.length());
}
static int SetClusterHeartbeatMs(const std::string& v) {
    uint64_t n = 0;
    if (!parse_u64(v, n) || n < 100 || n > 3600000)
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    state().cluster_heartbeat_ms = v;
    cfg().cluster_heartbeat_ms = n;
    return VALKEYMODULE_OK;
}
static int SetClusterHeartbeatMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetClusterHeartbeatMs(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyClusterHeartbeatMs(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *GetRaftShards(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().raft_shards.c_str(), state().raft_shards.length());
}
static int SetRaftShards(const std::string& v) {
    uint64_t n = 0;
    if (!parse_u64(v, n) || n < 1 || n > 4096)
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    state().raft_shards = v;
    cfg().raft_shards = n;
    return VALKEYMODULE_OK;
}
static int SetRaftShards(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                         ValkeyModuleString **unused_arg) {
    return SetRaftShards(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyRaftShards(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *GetRaftSnapshotEntries(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().raft_snapshot_entries.c_str(),
                                     state().raft_snapshot_entries.length());
}
static int SetRaftSnapshotEntries(const std::string& v) {
    uint64_t n = 0;
    if (!parse_u64(v, n) || n > 1000000000)
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    state().raft_snapshot_entries = v;
    cfg().raft_snapshot_entries = n;
    return VALKEYMODULE_OK;
}
static int SetRaftSnapshotEntries(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                  ValkeyModuleString **unused_arg) {
    return SetRaftSnapshotEntries(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyRaftSnapshotEntries(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
/*
 * The cluster's shared secret - TODO 620. Valkey's CONFIG GET of the module setting
 * gets the real value, which CONFIG REWRITE needs, and the setting is marked
 * sensitive there; barch's own CONFIG GET and its log only say whether it's set.
 */
static ValkeyModuleString *GetClusterSecret(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    const std::string v = cfg().cluster_secret.empty() ? std::string("off") : cfg().cluster_secret;
    return ValkeyModule_CreateString(nullptr, v.c_str(), v.length());
}
static int SetClusterSecret(const std::string& v) {
    // what CONFIG GET says of a secret that's set, so writing back what was read
    // keeps it rather than replacing it with those five characters
    if (v == "(set)")
        return VALKEYMODULE_OK;
    std::lock_guard lock(state().config_mutex);
    cfg().cluster_secret = v == "off" ? std::string{} : v;
    return VALKEYMODULE_OK;
}
static int SetClusterSecret(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                            ValkeyModuleString **unused_arg) {
    return SetClusterSecret(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyClusterSecret(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *GetRaftTls(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().raft_tls.c_str(), state().raft_tls.length());
}
static int SetRaftTls(std::string val) {
    std::lock_guard lock(state().config_mutex);
    std::transform(val.begin(), val.end(), val.begin(), ::tolower);
    if (!check_type(val, state().valid_on_off))
        return VALKEYMODULE_ERR;
    state().raft_tls = val;
    cfg().raft_tls = val == "on" || val == "true" || val == "yes";
    return VALKEYMODULE_OK;
}
static int SetRaftTls(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                      ValkeyModuleString **unused_arg) {
    return SetRaftTls(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyRaftTls(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *GetRaftTlsCaFile(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, cfg().raft_tls_ca_file.c_str(), cfg().raft_tls_ca_file.length());
}
static int SetRaftTlsCaFile(const std::string& v) {
    if (v.empty())
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    cfg().raft_tls_ca_file = v;
    return VALKEYMODULE_OK;
}
static int SetRaftTlsCaFile(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                            ValkeyModuleString **unused_arg) {
    return SetRaftTlsCaFile(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyRaftTlsCaFile(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetServerPort(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().server_port.c_str(), state().server_port.length());;
}

static int SetServerPort(const std::string& test_server_port) {
    std::regex check("[0-9]+");
    if (!std::regex_match(test_server_port, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().server_port = test_server_port;
    char *notn = nullptr;
    const char *str = state().server_port.c_str();
    const char *end = str + state().server_port.length();

    uint64_t n_server_port = std::strtoull(str, &notn, 10);
    if (notn != nullptr && notn != end) {
        return VALKEYMODULE_ERR;
    }
    if (n_server_port > 65535) {
        return VALKEYMODULE_ERR;
    }
    cfg().server_port = n_server_port;
    return VALKEYMODULE_OK;
}

static int SetServerPort(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string test_server_port = ValkeyModule_StringPtrLen(val, nullptr);
    return SetServerPort(test_server_port);
}
static int ApplyServerPort(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    restart.asynch_restart(cfg().server_binding,cfg().server_port,false);
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetServerBinding(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().server_binding.c_str(), state().server_binding.length());;
}

static int SetServerBinding(const std::string& test_server_binding) {
    std::lock_guard lock(state().config_mutex);
    //if (test_server_binding.empty()) return VALKEYMODULE_ERR;
    state().server_binding = test_server_binding;
    if (test_server_binding.find_first_of("//") != std::string::npos) {
        state().server_port = "0";
        cfg().server_port = 0;
    }
    cfg().server_binding = test_server_binding;
    return VALKEYMODULE_OK;
}

static int SetServerBinding(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string test = ValkeyModule_StringPtrLen(val, nullptr);
    return SetServerBinding(test);
}

static int ApplyServerBinding(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    restart.asynch_restart(cfg().server_binding,cfg().server_port,false);
    return VALKEYMODULE_OK;
}


// ===========================================================================================================

static ValkeyModuleString *GetMaxMemoryRatio(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_memory_bytes.c_str(), state().max_memory_bytes.length());;
}

static int SetMaxMemoryBytes(const std::string& test_max_memory_bytes) {
    std::regex check("[0-9]+[k,K,m,M,g,G]?");
    if (!std::regex_match(test_max_memory_bytes, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().max_memory_bytes = test_max_memory_bytes;
    char *notn = nullptr;
    const char *str = state().max_memory_bytes.c_str();
    const char *end = str + state().max_memory_bytes.length();

    // strtoull, not strtoll: the field is unsigned and its default is UINT64_MAX, so a
    // signed parse saturated at INT64_MAX and reading the value back then setting it
    // again silently halved the limit
    uint64_t n_max_memory_bytes = std::strtoull(str, &notn, 10);
    while (notn != nullptr && notn != end) {
        switch (*notn) {
            case 'k':
            case 'K':
                n_max_memory_bytes = n_max_memory_bytes * 1024;
                break;
            case 'm':
            case 'M':
                n_max_memory_bytes = n_max_memory_bytes * 1024 * 1024;
                break;
            case 'g':
            case 'G':
                n_max_memory_bytes = n_max_memory_bytes * 1024 * 1024 * 1024;
                break;
            default: // just skip other noise
                break;
        }
        ++notn;
    }
    cfg().n_max_memory_bytes = n_max_memory_bytes;
    live_max_memory.store(n_max_memory_bytes, std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}

static int SetMaxMemoryBytes(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string test_max_memory_bytes = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMaxMemoryBytes(test_max_memory_bytes);
}
static int ApplyMaxMemoryBytes(ValkeyModuleCtx *unused(ctx), void *unused(priv), ValkeyModuleString **unused(vks)) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================

static ValkeyModuleString *GetMaxRESPConnections(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_resp_connections.c_str(), state().max_resp_connections.length());;
}

static int SetMaxRESPConnections(const std::string& test_max_resp_connections) {
    std::regex check("[0-9]+");
    if (!std::regex_match(test_max_resp_connections, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().max_resp_connections = test_max_resp_connections;
    char *notn = nullptr;
    const char *str = state().max_resp_connections.c_str();
    const char *end = str + state().max_resp_connections.length();

    uint64_t n_max_resp_connections = std::strtoull(str, &notn, 10);
    if (notn == nullptr || notn != end) {
        return VALKEYMODULE_ERR;
    }
    if (n_max_resp_connections < 2 || n_max_resp_connections > 1600000) {
        return VALKEYMODULE_ERR;
    }
    cfg().max_resp_connections = n_max_resp_connections;
    return VALKEYMODULE_OK;
}

static int SetMaxRESPConnections(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string test = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMaxRESPConnections(test);
}
static int ApplyMaxRESPConnections(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
// ===========================================================================================================
static ValkeyModuleString *GetExternalHost(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().external_host.c_str(), state().external_host.length());
}

static int SetExternalHost(const std::string& test_external_host) {
    std::lock_guard lock(state().config_mutex);
    if (test_external_host.empty()) {
        return VALKEYMODULE_ERR;
    }
    state().external_host = test_external_host;
    cfg().external_host = state().external_host;
    return VALKEYMODULE_OK;
}
static int SetExternalHost(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                          ValkeyModuleString **unused_arg) {
    std::string test_external_host = ValkeyModule_StringPtrLen(val, nullptr);
    return SetExternalHost(test_external_host);
}
static int ApplyExternalHost(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetStaticBloomFilter(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().static_bloom_filter.c_str(), state().static_bloom_filter.length());
}

static int SetStaticBloomFilter(const std::string& valu) {
    std::lock_guard lock(state().config_mutex);
    if (valu.empty()) {
        return VALKEYMODULE_ERR;
    }
    std::string val = valu;
    std::transform(val.begin(), val.end(), val.begin(),::tolower);

    if (!check_type(val, state().valid_on_off)) {
        return VALKEYMODULE_ERR;
    }

    state().static_bloom_filter = val;
    cfg().static_bloom_filter = is_on(state().static_bloom_filter.c_str());

    return VALKEYMODULE_OK;
}
static int SetStaticBloomFilter(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                          ValkeyModuleString **unused_arg) {
    std::string s = ValkeyModule_StringPtrLen(val, nullptr);
    return SetStaticBloomFilter(s);
}

static int ApplyStaticBloomFilter(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    barch::all_shards([](auto& shard) {
        storage_release l(shard);
        // not published until load_bloom has put every key in: a reader that asks the
        // filter without the latch must not be told an existing key is absent - TODO 581
        shard->create_bloom(cfg().static_bloom_filter, false);
        shard->load_bloom();
    });
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetListenPort(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().listen_port.c_str(), state().listen_port.length());
}

/*
 * The port the server listens on, 0 to 65535 - 0 is for an interface that is a
 * socket path. It used to be read out of `external_host`, so setting it to 17511
 * with an external_host of 127.0.0.1 listened on port 127, and a host with no
 * leading digits left it at 0. The value given is the one used now, and a value
 * that is not a port is refused rather than turned into one.
 */
static int SetListenPort(const std::string& test_listen_port) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]{1,5}");
    if (!std::regex_match(test_listen_port, check)) {
        return VALKEYMODULE_ERR;
    }
    auto n = std::strtoul(test_listen_port.c_str(), nullptr, 10);
    if (n > 65535) {
        return VALKEYMODULE_ERR;
    }
    state().listen_port = test_listen_port;
    cfg().listen_port = static_cast<int>(n);
    return VALKEYMODULE_OK;
}

static int SetListenPort(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                          ValkeyModuleString **unused_arg) {
    std::string test_listen_port = ValkeyModule_StringPtrLen(val, nullptr);
    return SetListenPort(test_listen_port);
}

static int ApplyListenPort(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    barch::server::stop();
    barch::server::start(cfg().bind_interface, cfg().listen_port, false);
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetCompressionType(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().compression_type.c_str(), state().compression_type.length());
}

static int SetCompressionType(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::string test_compression_type = val;
    std::transform(test_compression_type.begin(), test_compression_type.end(), test_compression_type.begin(),
                   ::tolower);

    if (!check_type(test_compression_type, state().valid_compression)) {
        return VALKEYMODULE_ERR;
    }
    state().compression_type = test_compression_type;
    cfg().compression = (state().compression_type == "zstd") ? barch::compression_zstd : barch::compression_none;
    live_compression.store(cfg().compression == barch::compression_zstd, std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}
static int SetCompressionType(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    return SetCompressionType(value);
}
/*
 * The default space if it's open, else null - TODO 551. A setting is applied as
 * the process starts too (a BARCH_* variable as the Python module is imported, a
 * Valkey config file), and opening the space here to push it down loaded its
 * files and pinned the data directory wherever the process happened to be. A
 * space opened later reads these settings as it's built, so there's nothing to
 * push into one that isn't open.
 */
static barch::key_space_ptr open_default_ks() {
    return barch::is_keyspace("") ? get_default_ks() : nullptr;
}
static int ApplyCompressionType(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    //art::get_leaves().set_opt_enable_compression(art::get_compression_enabled());
    //art::get_nodes().set_opt_enable_compression(art::get_compression_enabled());
    /*
     * Turning compression on turns the LRU stamping on for a space that does
     * not evict, because the background compressor picks its keys with the same
     * bits - see TODO 300. Without this the bits only start being kept at the
     * next shard construction, so a CONFIG SET on a running server would leave
     * every key looking cold forever and the pass would compress the lot on one
     * tick. Same shape as ApplyEvictionType below.
     */
    auto spc = open_default_ks();
    if (!spc)
        return VALKEYMODULE_OK;
    barch::sharded_store store(spc);
    const bool on = barch::get_compression_enabled();
    store.each_shard_write([&](const barch::shard_ptr& t) {
        // the shard reads its own flag now, not the server one, so this has to
        // push the new setting down before re-applying the LRU stamping
        t->opt_compression = on;
        t->apply_lru_options();
    });
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// tls_pem_certificate_chain_file
static ValkeyModuleString *GetTlsPemCertificateChainFile(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tls_pem_certificate_chain_file.c_str(), state().tls_pem_certificate_chain_file.length());
}

static int SetTlsPemCertificateChainFile(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::string test_val = val;
    // TODO: check access
    state().tls_pem_certificate_chain_file = test_val;
    cfg().tls_pem_certificate_chain_file = test_val;
    return VALKEYMODULE_OK;
}
static int SetTlsPemCertificateChainFile(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    if (value.empty()) {
        return VALKEYMODULE_ERR;
    }
    return SetTlsPemCertificateChainFile(value);
}
static int ApplyTlsPemCertificateChainFile(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
// tls_private_key_file

static ValkeyModuleString *GetTlsPrivateKeyFile(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tls_private_key_file.c_str(), state().tls_private_key_file.length());
}

static int SetTlsPrivateKeyFile(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::string test_val = val;
    // TODO: check access
    state().tls_private_key_file = test_val;
    cfg().tls_private_key_file = test_val;
    return VALKEYMODULE_OK;
}
static int SetTlsPrivateKeyFile(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    if (value.empty()) {
        return VALKEYMODULE_ERR;
    }
    return SetTlsPrivateKeyFile(value);
}
static int ApplyTlsPrivateKeyFile(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
// dh is for diffie helman
// tls_tmp_dh_file

static ValkeyModuleString *GetTlsTmpDhFile(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().tls_tmp_dh_file.c_str(), state().tls_tmp_dh_file.length());
}

static int SetTlsTmpDhFile(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::string test_val = val;
    // TODO: check access
    state().tls_tmp_dh_file = test_val;
    cfg().tls_tmp_dh_file = test_val;
    return VALKEYMODULE_OK;
}
static int SetTlsTmpDhFile(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    if (value.empty()) {
        return VALKEYMODULE_ERR;
    }
    return SetTlsTmpDhFile(value);
}
static int ApplyTlsTmpDhFile(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetMaxScanIterators(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_scan_iterators.c_str(), state().max_scan_iterators.length());
}

static int SetMaxScanIterators(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::string test_max_scan_iterators = val;
    std::regex check("[0-9]+");
    if (!std::regex_match(test_max_scan_iterators, check)) {
        return VALKEYMODULE_ERR;
    }
    state().max_scan_iterators = test_max_scan_iterators;
    char *ep = nullptr;
    cfg().max_scan_iterators = std::strtoull(test_max_scan_iterators.c_str(), &ep, 10);
    return VALKEYMODULE_OK;
}
static int SetMaxScanIterators(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMaxScanIterators(value);
}
static int ApplyMaxScanIterators(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetMaxDefragPageCount(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_defrag_page_count.c_str(), state().max_defrag_page_count.length());
}

static int SetMaxDefragPageCount(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::string test_max_defrag_page_count = val;
    std::regex check("[0-9]+");
    if (!std::regex_match(test_max_defrag_page_count, check)) {
        return VALKEYMODULE_ERR;
    }
    state().max_defrag_page_count = test_max_defrag_page_count;
    char *ep = nullptr;
    cfg().max_defrag_page_count = std::strtoull(test_max_defrag_page_count.c_str(), &ep, 10);
    return VALKEYMODULE_OK;
}
static int SetMaxDefragPageCount(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    std::string value = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMaxDefragPageCount(value);
}
static int ApplyMaxDefragPageCount(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetIterationWorkerCount(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().iteration_worker_count.c_str(), state().iteration_worker_count.length());
}

static int SetIterationWorkerCount(const std::string& test_iteration_worker_count) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]+");
    if (!std::regex_match(test_iteration_worker_count, check)) {
        return VALKEYMODULE_ERR;
    }
    state().iteration_worker_count = test_iteration_worker_count;
    char *ep = nullptr;
    cfg().iteration_worker_count = std::strtoull(test_iteration_worker_count.c_str(), &ep, 10);
    if (cfg().iteration_worker_count <= 0) {
        cfg().iteration_worker_count = 1;
    }
    return VALKEYMODULE_OK;
}
static int SetIterationWorkerCount(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                   ValkeyModuleString **unused_arg) {
    std::string test_iteration_worker_count = ValkeyModule_StringPtrLen(val, nullptr);
    return SetIterationWorkerCount(test_iteration_worker_count);
}
static int ApplyIterationWorkerCount(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
/*
 * How many shards a key space is cut into, when it does not say otherwise with
 * `<space>.shards`.
 *
 * Only read while a space is being built, and `barch::get_shard_count()` caches
 * the list it makes from this in a function local static - so setting it after a
 * space exists changes nothing for that space. It is here to be set at startup,
 * from `--config internal_shards=N` or the environment, which is what it took a
 * rebuild to do before. See TODO 314.
 *
 * The count is not free to change on an existing store: a space saved with one
 * count and loaded with another comes up with most of its keys unreachable, so
 * key_space refuses that rather than serving it.
 */
static ValkeyModuleString *GetInternalShards(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().internal_shards.c_str(),
                                     state().internal_shards.length());
}

static int SetInternalShards(const std::string& test_internal_shards) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]+");
    if (!std::regex_match(test_internal_shards, check)) {
        return VALKEYMODULE_ERR;
    }
    char *ep = nullptr;
    auto n = std::strtoull(test_internal_shards.c_str(), &ep, 10);
    if (n == 0)
        return VALKEYMODULE_ERR;
    state().internal_shards = test_internal_shards;
    cfg().internal_shards = n;
    return VALKEYMODULE_OK;
}
static int SetInternalShards(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    std::string v = ValkeyModule_StringPtrLen(val, nullptr);
    return SetInternalShards(v);
}
static int ApplyInternalShards(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetSaveInterval(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().save_interval.c_str(), state().save_interval.length());
}

static int SetSaveInterval(const std::string& test_save_interval) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]+");
    if (!std::regex_match(test_save_interval, check)) {
        return VALKEYMODULE_ERR;
    }
    state().maintenance_poll_delay = test_save_interval;
    char *ep = nullptr;
    cfg().save_interval = std::strtoull(test_save_interval.c_str(), &ep, 10);
    return VALKEYMODULE_OK;
}
static int SetSaveInterval(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                           ValkeyModuleString **unused_arg) {
    std::string test_save_interval = ValkeyModule_StringPtrLen(val, nullptr);
    return SetSaveInterval(test_save_interval);
}

static int ApplySaveInterval(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetMaxModificationsBeforeSave(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().max_modifications_before_save.c_str(),
                                     state().max_modifications_before_save.length());
}

static int SetMaxModificationsBeforeSave(const std::string& test_max_modifications_before_save) {
    std::lock_guard lock(state().config_mutex);

    std::regex check("[0-9]+");
    if (!std::regex_match(test_max_modifications_before_save, check)) {
        return VALKEYMODULE_ERR;
    }
    state().maintenance_poll_delay = test_max_modifications_before_save;
    char *ep = nullptr;
    cfg().max_modifications_before_save = std::strtoull(test_max_modifications_before_save.c_str(), &ep, 10);
    return VALKEYMODULE_OK;
}
static int SetMaxModificationsBeforeSave(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                         ValkeyModuleString **unused_arg) {
    std::string test_max_modifications_before_save = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMaxModificationsBeforeSave(test_max_modifications_before_save);
}

static int ApplyMaxModificationsBeforeSave(ValkeyModuleCtx *unused_arg, void *unused_arg,
                                           ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetMaintenancePollDelay(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().maintenance_poll_delay.c_str(), state().maintenance_poll_delay.length());
}

static int SetMaintenancePollDelay(const std::string& test_maintenance_poll_delay) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]+");
    if (!std::regex_match(test_maintenance_poll_delay, check)) {
        return VALKEYMODULE_ERR;
    }
    state().maintenance_poll_delay = test_maintenance_poll_delay;
    char *ep = nullptr;
    cfg().maintenance_poll_delay = std::strtoull(test_maintenance_poll_delay.c_str(), &ep, 10);
    return VALKEYMODULE_OK;
}

static int SetMaintenancePollDelay(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                   ValkeyModuleString **unused_arg) {
    std::string test_maintenance_poll_delay = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMaintenancePollDelay(test_maintenance_poll_delay);
}

static int ApplyMaintenancePollDelay(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetMinFragmentation(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().min_fragmentation_ratio.c_str(), state().min_fragmentation_ratio.length());
}

static int SetMinFragmentation(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    if (!is_float(val)) {
        return VALKEYMODULE_ERR;
    }
    double test_val = std::stof(val);
    if (test_val < 0 || test_val > 100) {
        return VALKEYMODULE_ERR;
    }

    state().min_fragmentation_ratio = val;
    cfg().min_fragmentation_ratio = std::stof(state().min_fragmentation_ratio.c_str());
    return VALKEYMODULE_OK;
}

static int SetMinFragmentation(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string min_fragmentation_ratio = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMinFragmentation(min_fragmentation_ratio);
}

static int ApplyMinFragmentation(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetPreEvictThresh(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().pre_evict_thresh.c_str(), state().pre_evict_thresh.length());
}

static int SetPreEvictThresh(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    if (!is_float(val)) {
        return VALKEYMODULE_ERR;
    }
    double test_val = std::stof(val);
    if (test_val < 0 || test_val > 0.99) {
        return VALKEYMODULE_ERR;
    }
    state().pre_evict_thresh = val;
    // stod, not stof: the field is a double, and parsing it as a float first meant
    // 0.85 came back as 0.8500000238418579
    cfg().pre_evict_thresh = std::stod(state().pre_evict_thresh.c_str());
    live_pre_evict.store(cfg().pre_evict_thresh, std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}

static int SetPreEvictThresh(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string preet = ValkeyModule_StringPtrLen(val, nullptr);
    return SetPreEvictThresh(preet);
}

static int ApplyPreEvictThresh(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetMinCompressedSize(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().min_compressed_size.c_str(), state().min_compressed_size.length());
}

static int SetMinCompressedSize(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    state().min_compressed_size = val;
    cfg().min_compressed_size = std::stoull(state().min_compressed_size.c_str());
    return VALKEYMODULE_OK;
}

static int SetMinCompressedSize(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string min_compressed_size = ValkeyModule_StringPtrLen(val, nullptr);
    return SetMinCompressedSize(min_compressed_size);
}

static int ApplyMinCompressedSize(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}
// ===========================================================================================================
static ValkeyModuleString *GetOrderedKeys(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().ordered_keys.c_str(), state().ordered_keys.length());
}

/*
 * A default space that holds keys doesn't switch - TODO 1121. The switch moves
 * no key, and a space with keys in both indexes freed leaves still in use. The
 * space is switched first, with no config_mutex held: its shard latches are
 * never taken under it (TODO 847). Then the setting is recorded.
 */
static int SetOrderedKeys(std::string test_ordered_keys) {
    // before config_mutex: opening a space takes the registry lock and then
    // config_mutex, so taking them the other way round here can deadlock - TODO 553
    auto spc = open_default_ks();
    std::transform(test_ordered_keys.begin(), test_ordered_keys.end(), test_ordered_keys.begin(), ::tolower);
    {
        std::lock_guard lock(state().config_mutex);
        if (!check_type(test_ordered_keys, state().valid_ordered_keys)) {
            return VALKEYMODULE_ERR;
        }
    }
    const bool on = test_ordered_keys == "on" || test_ordered_keys == "true" || test_ordered_keys == "yes";
    if (!barch::set_space_ordered(spc, on)) {
        configuration_refusal = (!on && spc && spc->is_range_sharded())
            ? "range sharding needs ordered keys"
            : "the default key space holds keys; ordered_keys switches only an empty one";
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().ordered_keys = test_ordered_keys;
    cfg().ordered_keys = on;
    live_ordered_keys.store(on, std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}
static int SetOrderedKeys(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string test_ordered_keys = ValkeyModule_StringPtrLen(val, nullptr);
    return SetOrderedKeys(test_ordered_keys);
}
static int ApplyOrderedKeys(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    // the set switched the space already; this only repeats it - TODO 1121
    return barch::set_space_ordered(open_default_ks(), barch::get_ordered_keys()) ? VALKEYMODULE_OK : VALKEYMODULE_ERR;
}

static ValkeyModuleString *GetHybridKeys(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().hybrid_keys.c_str(), state().hybrid_keys.length());
}

static int SetHybridKeys(std::string test_hybrid_keys) {
    std::lock_guard lock(state().config_mutex);
    std::transform(test_hybrid_keys.begin(), test_hybrid_keys.end(), test_hybrid_keys.begin(), ::tolower);

    if (!check_type(test_hybrid_keys, state().valid_hybrid_keys)) {
        return VALKEYMODULE_ERR;
    }

    state().hybrid_keys = test_hybrid_keys;
    cfg().hybrid_keys =
            state().hybrid_keys == "on" || state().hybrid_keys == "true" || state().hybrid_keys == "yes";
    live_hybrid_keys.store(cfg().hybrid_keys, std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}
static int SetHybridKeys(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string test_hybrid_keys = ValkeyModule_StringPtrLen(val, nullptr);
    return SetHybridKeys(test_hybrid_keys);
}
static int ApplyHybridKeys(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    auto spc = open_default_ks();
    if (!spc)
        return VALKEYMODULE_OK;
    ks_unique ul(spc);
    spc->opt_hybrid_keys = cfg().hybrid_keys;
    barch::sharded_store store(spc);
    store.each_shard([](const barch::shard_ptr& s) {
        if (!s)
            abort_with("invalid shard");
        s->opt_hybrid_keys = cfg().hybrid_keys;
        s->apply_hybrid_keys();
    });
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetArenaMap(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().arena_map.c_str(), state().arena_map.length());
}
static int SetArenaMap(const std::string& val) {
    if (val != "all" && val != "leaves" && val != "nodes" && val != "off")
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    state().arena_map = val;
    cfg().arena_map = val;
    return VALKEYMODULE_OK;
}
static int SetArenaMap(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                       ValkeyModuleString **unused_arg) {
    return SetArenaMap(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyArenaMap(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;                     // read when an arena first allocates
}

static ValkeyModuleString *GetArenaDir(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().arena_dir.c_str(), state().arena_dir.length());
}
static int SetArenaDir(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().arena_dir = val;
    cfg().arena_dir = val;
    return VALKEYMODULE_OK;
}
static int SetArenaDir(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                       ValkeyModuleString **unused_arg) {
    return SetArenaDir(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyArenaDir(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    // arenas that already exist keep the backing they were built with; this is read
    // when one is first allocated - see base_hash_arena::alloc_main
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetFunctionsDir(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().functions_dir.c_str(), state().functions_dir.length());
}
static int SetFunctionsDir(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().functions_dir = val;
    cfg().functions_dir = val;
    return VALKEYMODULE_OK;
}
static int SetFunctionsDir(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                           ValkeyModuleString **unused_arg) {
    return SetFunctionsDir(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyFunctionsDir(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    /*
     * Started, never stopped. Clearing functions_dir used to stop the poller, which
     * also stopped every repository configured under git/repositories/, and a
     * repository set up after that would only wake a poller that wasn't there. An
     * idle one reads the repository list once a minute - TODO 584.
     */
    barch::start_function_sync();
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetFunctionsSyncMs(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().functions_sync_ms.c_str(), state().functions_sync_ms.length());
}
static int SetFunctionsSyncMs(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    std::regex check("[0-9]+");
    if (!std::regex_match(val, check))
        return VALKEYMODULE_ERR;
    state().functions_sync_ms = val;
    cfg().functions_sync_ms = std::stoull(val);
    return VALKEYMODULE_OK;
}
static int SetFunctionsSyncMs(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    return SetFunctionsSyncMs(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyFunctionsSyncMs(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    barch::request_function_sync();
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetFunctionsGitPull(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().functions_git_pull.c_str(), state().functions_git_pull.length());
}
static int SetFunctionsGitPull(std::string val) {
    std::lock_guard lock(state().config_mutex);
    std::transform(val.begin(), val.end(), val.begin(), ::tolower);
    if (!check_type(val, state().valid_on_off))
        return VALKEYMODULE_ERR;
    state().functions_git_pull = val;
    cfg().functions_git_pull = val == "on" || val == "true" || val == "yes";
    return VALKEYMODULE_OK;
}
static int SetFunctionsGitPull(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetFunctionsGitPull(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyFunctionsGitPull(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetFunctionsGitBranch(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().functions_git_branch.c_str(),
                                     state().functions_git_branch.length());
}
static int SetFunctionsGitBranch(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    if (val.empty())
        return VALKEYMODULE_ERR;
    state().functions_git_branch = val;
    cfg().functions_git_branch = val;
    return VALKEYMODULE_OK;
}
static int SetFunctionsGitBranch(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionsGitBranch(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyFunctionsGitBranch(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// every HSET asks, so the common answer takes no lock - TODO 1008
static std::atomic<bool> checkpoint_key_on{false};

static ValkeyModuleString *GetCheckpointKey(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().checkpoint_key.c_str(),
                                     state().checkpoint_key.length());
}
static int SetCheckpointKey(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    if (val.empty())
        return VALKEYMODULE_ERR;
    state().checkpoint_key = val;
    cfg().checkpoint_key = val;
    checkpoint_key_on = val != "off";
    return VALKEYMODULE_OK;
}
static int SetCheckpointKey(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                            ValkeyModuleString **unused_arg) {
    return SetCheckpointKey(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyCheckpointKey(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetFunctionsGitCommit(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().functions_git_commit.c_str(),
                                     state().functions_git_commit.length());
}
static int SetFunctionsGitCommit(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().functions_git_commit = val;
    cfg().functions_git_commit = val;
    return VALKEYMODULE_OK;
}
static int SetFunctionsGitCommit(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionsGitCommit(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyFunctionsGitCommit(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetFunctionsGitSshKey(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().functions_git_ssh_key.c_str(),
                                     state().functions_git_ssh_key.length());
}
static int SetFunctionsGitSshKey(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().functions_git_ssh_key = val;
    cfg().functions_git_ssh_key = val;
    return VALKEYMODULE_OK;
}
static int SetFunctionsGitSshKey(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                 ValkeyModuleString **unused_arg) {
    return SetFunctionsGitSshKey(ValkeyModule_StringPtrLen(val, nullptr));
}
static int ApplyFunctionsGitSshKey(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}


// ===========================================================================================================
static ValkeyModuleString *GetActiveDefragType(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().active_defrag.c_str(), state().active_defrag.length());
}

static int SetActiveDefragType(std::string test_active_defrag) {
    std::lock_guard lock(state().config_mutex);
    std::transform(test_active_defrag.begin(), test_active_defrag.end(), test_active_defrag.begin(), ::tolower);

    if (!check_type(test_active_defrag, state().valid_defrag)) {
        return VALKEYMODULE_ERR;
    }

    state().active_defrag = test_active_defrag;
    cfg().active_defrag =
            state().active_defrag == "on" || state().active_defrag == "true" || state().active_defrag == "yes";
    live_active_defrag.store(cfg().active_defrag, std::memory_order_relaxed);

    return VALKEYMODULE_OK;
}
static int SetActiveDefragType(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    std::string test_active_defrag = ValkeyModule_StringPtrLen(val, nullptr);
    return SetActiveDefragType(test_active_defrag);
}
static int ApplyActiveDefragType(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
/*
 * Command recording - TODO 316, 317. `traffic_capture` is on or off,
 * `traffic_file` is the file it appends to and `traffic_max_bytes` how big that
 * may get. All three are ordinary string configs; the two things worth noticing
 * are that the flag is stored through an atomic_ref, because it is read once per
 * command from every session thread while CONFIG SET writes it, and that turning
 * capture off - or pointing it at another file - closes the one being written,
 * because otherwise its last buffered megabyte never reaches the disk.
 */
static ValkeyModuleString *GetTrafficCapture(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().traffic_capture.c_str(), state().traffic_capture.length());
}
static int SetTrafficCapture(std::string test_traffic_capture) {
    std::lock_guard lock(state().config_mutex);
    std::transform(test_traffic_capture.begin(), test_traffic_capture.end(), test_traffic_capture.begin(), ::tolower);
    if (!check_type(test_traffic_capture, state().valid_traffic_capture)) {
        return VALKEYMODULE_ERR;
    }
    state().traffic_capture = test_traffic_capture;
    const bool on = state().traffic_capture == "on" || state().traffic_capture == "true"
                    || state().traffic_capture == "yes";
    std::atomic_ref<bool>(cfg().traffic_capture).store(on, std::memory_order_relaxed);
    // off means the recording is finished, so close the file - otherwise its last
    // megabyte sits in a buffer and the reader sees a recording that stops early
    if (!on)
        barch::traffic::capture_changed();
    return VALKEYMODULE_OK;
}
static int SetTrafficCapture(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    return SetTrafficCapture(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyTrafficCapture(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetTrafficFile(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().traffic_file.c_str(), state().traffic_file.length());
}
static int SetTrafficFile(const std::string& test_traffic_file) {
    if (test_traffic_file.empty()) {
        return VALKEYMODULE_ERR;
    }
    {
        std::lock_guard lock(state().config_mutex);
        state().traffic_file = test_traffic_file;
        cfg().traffic_file = test_traffic_file;
    }
    // whatever was open is the wrong file now, and closing it is what makes the
    // records already in its buffer readable
    barch::traffic::capture_changed();
    return VALKEYMODULE_OK;
}
static int SetTrafficFile(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                          ValkeyModuleString **unused_arg) {
    return SetTrafficFile(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyTrafficFile(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetTrafficHeaders(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().traffic_headers.c_str(),
                                     state().traffic_headers.length());
}
static int SetTrafficHeaders(const std::string& test_traffic_headers) {
    /*
     * A comma separated list of header names, lower cased here so the recorder
     * can compare without folding per request. Anything is accepted: a name that
     * no request carries simply records nothing, and refusing unknown header
     * names would mean keeping a list of every header there is.
     */
    std::string lowered = test_traffic_headers;
    std::transform(lowered.begin(), lowered.end(), lowered.begin(), ::tolower);
    std::lock_guard lock(state().config_mutex);
    state().traffic_headers = lowered;
    cfg().traffic_headers = lowered;
    return VALKEYMODULE_OK;
}
static int SetTrafficHeaders(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    return SetTrafficHeaders(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyTrafficHeaders(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetTrafficMaxBytes(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().traffic_max_bytes.c_str(),
                                     state().traffic_max_bytes.length());
}
static int SetTrafficMaxBytes(const std::string& test_traffic_max_bytes) {
    static const std::regex check("^[0-9]+$");
    if (!std::regex_match(test_traffic_max_bytes, check)) {
        return VALKEYMODULE_ERR;
    }
    std::lock_guard lock(state().config_mutex);
    state().traffic_max_bytes = test_traffic_max_bytes;
    // through an atomic_ref, like the capture flag beside it: `traffic::record`
    // reads this once per recorded command from every session thread while this
    // runs on somebody's CONFIG SET. See TODO 328
    std::atomic_ref<uint64_t>(cfg().traffic_max_bytes)
        .store(std::strtoull(test_traffic_max_bytes.c_str(), nullptr, 10),
               std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}
static int SetTrafficMaxBytes(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    return SetTrafficMaxBytes(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static ValkeyModuleString *GetCGroupMemoryControl(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().cgroup_memory_control.c_str(),
                                     state().cgroup_memory_control.length());
}
static int SetCGroupMemoryControl(std::string test_cgroup_memory_control) {
    std::lock_guard lock(state().config_mutex);
    std::transform(test_cgroup_memory_control.begin(), test_cgroup_memory_control.end(),
                   test_cgroup_memory_control.begin(), ::tolower);
    if (!check_type(test_cgroup_memory_control, state().valid_on_off)) {
        return VALKEYMODULE_ERR;
    }
    state().cgroup_memory_control = test_cgroup_memory_control;
    const bool on = state().cgroup_memory_control == "on"
                    || state().cgroup_memory_control == "true"
                    || state().cgroup_memory_control == "yes";
    cfg().cgroup_memory_control = on;
    // off means released, not just "stopped updating" - and only a limit barch
    // set itself is put back. See TODO 349.
    if (!on)
        heap::release_cgroup_memory_max();
    return VALKEYMODULE_OK;
}
static int SetCGroupMemoryControl(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                  ValkeyModuleString **unused_arg) {
    return SetCGroupMemoryControl(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyCGroupMemoryControl(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetCGroupMemoryHeadroom(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().cgroup_memory_headroom.c_str(),
                                     state().cgroup_memory_headroom.length());
}
static int SetCGroupMemoryHeadroom(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    static const std::regex check("^[0-9]+$");
    if (!std::regex_match(val, check)) {
        return VALKEYMODULE_ERR;
    }
    state().cgroup_memory_headroom = val;
    cfg().cgroup_memory_headroom = std::strtoull(val.c_str(), nullptr, 10);
    return VALKEYMODULE_OK;
}
static int SetCGroupMemoryHeadroom(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                   ValkeyModuleString **unused_arg) {
    return SetCGroupMemoryHeadroom(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyCGroupMemoryHeadroom(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

/*
 * aof_durability - TODO 352. The named levels, or a size in the same spelling
 * max_memory_bytes takes, which is why this leans on redis_bytes_to_plain
 * rather than parsing suffixes a second time. That lives further down this file
 * in the anonymous namespace, so it is declared here rather than duplicated -
 * the anonymous namespace is one thing across the translation unit.
 */
namespace {
    bool redis_bytes_to_plain(const std::string& v, std::string& plain);
}
static bool parse_aof_durability(const std::string& val, std::string& canonical,
                                 uint64_t& threshold) {
    std::string lowered = val;
    std::transform(lowered.begin(), lowered.end(), lowered.begin(), ::tolower);
    // trim, since a size typed with a space either side is still a size
    while (!lowered.empty() && isspace((unsigned char) lowered.front())) lowered.erase(0, 1);
    while (!lowered.empty() && isspace((unsigned char) lowered.back())) lowered.pop_back();

    threshold = 0;
    if (lowered == "none" || lowered == "off" || lowered == "no") {
        canonical = "none";
        return true;
    }
    if (lowered == "timer") {
        canonical = "timer";
        return true;
    }
    if (lowered == "each" || lowered == "always") {
        canonical = "each";
        return true;
    }
    std::string plain;
    if (!redis_bytes_to_plain(lowered, plain))
        return false;
    threshold = std::strtoull(plain.c_str(), nullptr, 10);
    if (threshold == 0)
        return false;               // "0mb" is not a threshold, it is a mistake
    canonical = lowered;
    return true;
}

bool barch::parse_durability(const std::string& text, aof_sync_setting& into) {
    std::string canonical;
    uint64_t threshold = 0;
    if (!parse_aof_durability(text, canonical, threshold))
        return false;
    if (canonical == "none")
        into = {aof_sync_setting::none, 0};
    else if (canonical == "timer")
        into = {aof_sync_setting::timer, 0};
    else if (canonical == "each")
        into = {aof_sync_setting::each, 0};
    else
        into = {aof_sync_setting::bytes, threshold};
    return true;
}

static ValkeyModuleString *GetAofDir(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().aof_dir.c_str(), state().aof_dir.length());
}
static int SetAofDir(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().aof_dir = val;
    cfg().aof_dir = val;
    return VALKEYMODULE_OK;
}
static int SetAofDir(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                     ValkeyModuleString **unused_arg) {
    return SetAofDir(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyAofDir(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetNodeAof(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().node_aof.c_str(), state().node_aof.length());
}
static int SetNodeAof(std::string val) {
    std::lock_guard lock(state().config_mutex);
    std::transform(val.begin(), val.end(), val.begin(), ::tolower);
    if (!check_type(val, state().valid_on_off)) {
        return VALKEYMODULE_ERR;
    }
    state().node_aof = val;
    cfg().node_aof = val == "on" || val == "true" || val == "yes";
    return VALKEYMODULE_OK;
}
static int SetNodeAof(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                      ValkeyModuleString **unused_arg) {
    return SetNodeAof(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyNodeAof(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetQueueDir(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().queue_dir.c_str(), state().queue_dir.length());
}
static int SetQueueDir(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().queue_dir = val;
    cfg().queue_dir = val;
    return VALKEYMODULE_OK;
}
static int SetQueueDir(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                       ValkeyModuleString **unused_arg) {
    return SetQueueDir(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyQueueDir(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetAofDurability(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().aof_durability.c_str(),
                                     state().aof_durability.length());
}
static int SetAofDurability(const std::string& val) {
    std::string canonical;
    uint64_t threshold = 0;
    if (!parse_aof_durability(val, canonical, threshold))
        return VALKEYMODULE_ERR;
    std::lock_guard lock(state().config_mutex);
    state().aof_durability = canonical;
    cfg().aof_durability = canonical;
    return VALKEYMODULE_OK;
}
static int SetAofDurability(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                            ValkeyModuleString **unused_arg) {
    return SetAofDurability(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyAofDurability(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetCGroupMemoryPath(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().cgroup_memory_path.c_str(),
                                     state().cgroup_memory_path.length());
}
static int SetCGroupMemoryPath(const std::string& val) {
    std::lock_guard lock(state().config_mutex);
    state().cgroup_memory_path = val;
    cfg().cgroup_memory_path = val;
    return VALKEYMODULE_OK;
}
static int SetCGroupMemoryPath(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                               ValkeyModuleString **unused_arg) {
    return SetCGroupMemoryPath(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}
static int ApplyCGroupMemoryPath(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static int ApplyTrafficMaxBytes(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetEnablePageTrace(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().log_page_access_trace.c_str(), state().log_page_access_trace.length());
}

static int SetEnablePageTrace(std::string test_log_page_access_trace) {
    std::lock_guard lock(state().config_mutex);
    std::transform(test_log_page_access_trace.begin(), test_log_page_access_trace.end(),
                   test_log_page_access_trace.begin(), ::tolower);

    if (!check_type(test_log_page_access_trace, state().valid_defrag)) {
        return VALKEYMODULE_ERR;
    }

    state().log_page_access_trace = test_log_page_access_trace;
    cfg().log_page_access_trace =
            state().log_page_access_trace == "on" || state().log_page_access_trace == "true" || state().log_page_access_trace == "yes";

    return VALKEYMODULE_OK;
}
static int SetEnablePageTrace(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                              ValkeyModuleString **unused_arg) {
    std::string test_log_page_access_trace = ValkeyModule_StringPtrLen(val, nullptr);
    return SetEnablePageTrace(test_log_page_access_trace);
}

static int ApplyEnablePageTrace(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    std::lock_guard lock(state().config_mutex);
    //art::get_leaves().set_opt_trace_page(record.log_page_access_trace);
    //art::get_nodes().set_opt_trace_page(record.log_page_access_trace);
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
/*
 * The use after free check - TODO 812. Only read when an allocator is built, so
 * setting it later changes nothing for a space that already exists. It's for
 * setting at startup, from `--config use_after_free_check=on`.
 */
static ValkeyModuleString *GetUseAfterFreeCheck(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().use_after_free_check.c_str(), state().use_after_free_check.length());
}

static int SetUseAfterFreeCheck(std::string val) {
    std::lock_guard lock(state().config_mutex);
    std::transform(val.begin(), val.end(), val.begin(), ::tolower);
    if (!check_type(val, state().valid_defrag)) {
        return VALKEYMODULE_ERR;
    }
    state().use_after_free_check = val;
    // through an atomic_ref, like the capture flag: an allocator reads it without the lock
    std::atomic_ref<bool>(cfg().use_after_free_check).store(is_on(val), std::memory_order_relaxed);
    return VALKEYMODULE_OK;
}
static int SetUseAfterFreeCheck(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                                ValkeyModuleString **unused_arg) {
    return SetUseAfterFreeCheck(std::string(ValkeyModule_StringPtrLen(val, nullptr)));
}

static int ApplyUseAfterFreeCheck(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

// ===========================================================================================================
static ValkeyModuleString *GetDbNumberPrefix(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().db_number_prefix.c_str(),
                                     state().db_number_prefix.length());
}

static int SetDbNumberPrefix(const std::string& prefix) {
    std::lock_guard lock(state().config_mutex);
    // an empty prefix would make SELECT 1 name the space "1", which is what SELECT did
    // before it knew about numbers - allowed, because someone may want exactly that
    for (auto ch : prefix) {
        if (ch == ':' || ch == ' ') {
            return VALKEYMODULE_ERR;   // ':' separates the space from the command on the wire
        }
    }
    state().db_number_prefix = prefix.c_str();
    return VALKEYMODULE_OK;
}

// the module api hands the value as a ValkeyModuleString, so there is an overload for it
// beside the plain one that CONFIG SET and the tests use, as eviction_policy does
static int SetDbNumberPrefix(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                             ValkeyModuleString **unused_arg) {
    size_t len = 0;
    const char *s = ValkeyModule_StringPtrLen(val, &len);
    return SetDbNumberPrefix(std::string(s, len));
}

static int ApplyDbNumberPrefix(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    return VALKEYMODULE_OK;
}

static ValkeyModuleString *GetEvictionType(const char *unused_arg, void *unused_arg) {
    std::lock_guard lock(state().config_mutex);
    return ValkeyModule_CreateString(nullptr, state().eviction_type.c_str(), state().eviction_type.length());;
}


static int SetEvictionType(std::string test_eviction_type) {
    std::lock_guard lock(state().config_mutex);
    std::transform(test_eviction_type.begin(), test_eviction_type.end(), test_eviction_type.begin(), ::tolower);

    if (!check_type(test_eviction_type, state().valid_evictions)) {
        return VALKEYMODULE_ERR;
    }
    state().eviction_type = test_eviction_type;
    // volatile-lru -> Evict using approximated LRU, only keys with an expire set.
    cfg().evict_volatile_lru = (state().eviction_type.find("volatile-lru") != std::string::npos);
    // allkeys-lru -> Evict any key using approximated LRU.
    cfg().evict_allkeys_lru = (state().eviction_type.find("allkeys-lru") != std::string::npos);
    // volatile-lfu -> Evict using approximated LFU, only keys with an expire set.
    cfg().evict_volatile_lfu = (state().eviction_type.find("volatile-lfu") != std::string::npos);
    // allkeys-lfu -> Evict any key using approximated LFU.
    cfg().evict_allkeys_lfu = (state().eviction_type.find("allkeys-lfu") != std::string::npos);
    // volatile-random -> Remove a random key having an expire set.
    cfg().evict_volatile_random = (state().eviction_type.find("volatile-random") != std::string::npos);
    // allkeys-random -> Remove a random key, any key.
    cfg().evict_allkeys_random = (state().eviction_type.find("allkeys-random") != std::string::npos);
    // volatile-ttl -> Remove the key with the nearest expire time (minor TTL)
    cfg().evict_volatile_ttl = (state().eviction_type.find("volatile-ttl") != std::string::npos);
    return VALKEYMODULE_OK;
}

static int SetEvictionType(const char *unused_arg, ValkeyModuleString *val, void *unused_arg,
                           ValkeyModuleString **unused_arg) {
    std::string test_eviction_type = ValkeyModule_StringPtrLen(val, nullptr);
    return SetEvictionType(test_eviction_type);
}
static int ApplyEvictionType(ValkeyModuleCtx *unused_arg, void *unused_arg, ValkeyModuleString **unused_arg) {
    // the space first, then config_mutex - same order as opening one, TODO 553
    auto spc = open_default_ks();
    if (!spc)
        return VALKEYMODULE_OK;
    // copied under config_mutex and pushed down after it - the shard latches are
    // never taken under it. A defrag pass holds one and reads config - TODO 847
    bool lfu, all_lru, volatile_lru, all_lfu, volatile_lfu, all_random, volatile_random, volatile_ttl;
    {
        std::lock_guard lock(state().config_mutex);
        lfu = (cfg().evict_volatile_lfu || cfg().evict_allkeys_lfu);
        all_lru = cfg().evict_allkeys_lru;
        volatile_lru = cfg().evict_volatile_lru;
        all_lfu = cfg().evict_allkeys_lfu;
        volatile_lfu = cfg().evict_volatile_lfu;
        all_random = cfg().evict_allkeys_random;
        // these two were set and never copied down, so CONFIG SET of either
        // changed nothing - TODO 893
        volatile_random = cfg().evict_volatile_random;
        volatile_ttl = cfg().evict_volatile_ttl;
    }
    barch::sharded_store store(spc);
    store.each_shard_write([&](const barch::shard_ptr& t) {
        t->get_ap().get_nodes().set_opt_enable_lfu(lfu);
        t->get_ap().get_leaves().set_opt_enable_lfu(lfu);
        t->opt_evict_all_keys_lru = all_lru;
        t->opt_evict_volatile_keys_lru = volatile_lru;
        t->opt_evict_all_keys_lfu = all_lfu;
        t->opt_evict_volatile_keys_lfu = volatile_lfu;
        t->opt_evict_all_keys_random = all_random;
        t->opt_evict_volatile_keys_random = volatile_random;
        t->opt_evict_volatile_ttl = volatile_ttl;
        // after every flag: the stamping reads the LFU ones and compresses_cold_keys
        // reads them all - TODO 456
        t->apply_lru_options();
    });
    return VALKEYMODULE_OK;
}

int barch::register_valkey_configuration(ValkeyModuleCtx *ctx) {
    int ret = 0;
    ret |= ValkeyModule_RegisterStringConfig(ctx, "compression", "none", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetCompressionType, SetCompressionType, ApplyCompressionType, nullptr);

    // from the struct default, not a second copy of the number: LoadConfigs
    // applies whatever is registered here, so a stale literal would give a
    // module a different shard count than barchd from the same tree - TODO 338
    const auto shards_default = std::to_string(barch::configuration_record{}.internal_shards);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "internal_shards", shards_default.c_str(),
                                             VALKEYMODULE_CONFIG_DEFAULT,
                                             GetInternalShards, SetInternalShards,
                                             ApplyInternalShards, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "eviction_policy", "none", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetEvictionType, SetEvictionType, ApplyEvictionType, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "db_number_prefix", "db", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetDbNumberPrefix, SetDbNumberPrefix, ApplyDbNumberPrefix, nullptr);

    auto physical = heap::get_physical_memory_bytes();
    auto def = physical;// - physical / 4ull;

    ret |= ValkeyModule_RegisterStringConfig(ctx, "max_memory_bytes", std::to_string(def).c_str(), VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMaxMemoryRatio, SetMaxMemoryBytes, ApplyMaxMemoryBytes, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "max_resp_connections", "2000", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMaxRESPConnections, SetMaxRESPConnections, ApplyMaxRESPConnections, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "min_fragmentation_ratio", "0.5", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMinFragmentation, SetMinFragmentation, ApplyMinFragmentation, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "pre_evict_thresh", "0.85", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetPreEvictThresh, SetPreEvictThresh, ApplyPreEvictThresh, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "active_defrag", "on", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetActiveDefragType, SetActiveDefragType, ApplyActiveDefragType, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "traffic_capture", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetTrafficCapture, SetTrafficCapture, ApplyTrafficCapture, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "traffic_file", "barch_traffic.dat", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetTrafficFile, SetTrafficFile, ApplyTrafficFile, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "traffic_max_bytes", "0", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetTrafficMaxBytes, SetTrafficMaxBytes,
                                             ApplyTrafficMaxBytes, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "cgroup_memory_control", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetCGroupMemoryControl, SetCGroupMemoryControl,
                                             ApplyCGroupMemoryControl, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "cgroup_memory_headroom", "67108864", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetCGroupMemoryHeadroom, SetCGroupMemoryHeadroom,
                                             ApplyCGroupMemoryHeadroom, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "cgroup_memory_path", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetCGroupMemoryPath, SetCGroupMemoryPath,
                                             ApplyCGroupMemoryPath, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "aof_durability", "timer", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetAofDurability, SetAofDurability,
                                             ApplyAofDurability, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "aof_dir", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetAofDir, SetAofDir, ApplyAofDir, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "node_aof", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetNodeAof, SetNodeAof, ApplyNodeAof, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "queue_dir", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetQueueDir, SetQueueDir, ApplyQueueDir, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "traffic_headers", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetTrafficHeaders, SetTrafficHeaders,
                                             ApplyTrafficHeaders, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "maintenance_poll_delay", "440", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMaintenancePollDelay, SetMaintenancePollDelay,
                                             ApplyMaintenancePollDelay, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "max_scan_iterators", "128", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMaxScanIterators, SetMaxScanIterators, ApplyMaxScanIterators,
                                             nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "max_defrag_page_count", "10", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMaxDefragPageCount, SetMaxDefragPageCount, ApplyMaxDefragPageCount,
                                             nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "min_compressed_size", "64", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMinCompressedSize, SetMinCompressedSize, ApplyMinCompressedSize,
                                             nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "iteration_worker_count", "1", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetIterationWorkerCount, SetIterationWorkerCount,
                                             ApplyIterationWorkerCount, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "save_interval", "60000", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetSaveInterval, SetSaveInterval,
                                             ApplySaveInterval, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "max_modifications_before_save", "4300000",
                                             VALKEYMODULE_CONFIG_DEFAULT,
                                             GetMaxModificationsBeforeSave, SetMaxModificationsBeforeSave,
                                             ApplyMaxModificationsBeforeSave, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "log_page_access_trace", "no", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetEnablePageTrace, SetEnablePageTrace,
                                             ApplyEnablePageTrace, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "use_after_free_check", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetUseAfterFreeCheck, SetUseAfterFreeCheck,
                                             ApplyUseAfterFreeCheck, nullptr);


    ret |= ValkeyModule_RegisterStringConfig(ctx, "static_bloom_filter", "no", VALKEYMODULE_CONFIG_DEFAULT,
                                         GetStaticBloomFilter, SetStaticBloomFilter,
                                         ApplyStaticBloomFilter, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "listen_port", "12145", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetListenPort, SetListenPort,
                                             ApplyListenPort, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "external_host", "yes", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetExternalHost, SetExternalHost,
                                             ApplyExternalHost, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "rpc_max_buffer", "262144", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetRPCMaxBuffer, SetRPCMaxBuffer,
                                             ApplyRPCMaxBuffer, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "rpc_query_buffer_limit", "1073741824", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetRPCQueryBufferLimit, SetRPCQueryBufferLimit,
                                             ApplyRPCQueryBufferLimit, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "rpc_client_max_wait_ms", "30000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetRPCClientMaxWait, SetRPCClientMaxWait,
                                                 ApplyRPCClientMaxWait, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "rpc_timeout_s", "30", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetRpcTimeoutS, SetRpcTimeoutS,
                                                 ApplyRpcTimeoutS, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "foreign_timeout_ms", "300000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetForeignTimeoutMs, SetForeignTimeoutMs,
                                                 ApplyForeignTimeoutMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "foreign_pool_max_age_ms", "30000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetForeignPoolMaxAgeMs, SetForeignPoolMaxAgeMs,
                                                 ApplyForeignPoolMaxAgeMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "foreign_script_insns", "1000000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetForeignScriptInsns, SetForeignScriptInsns,
                                                 ApplyForeignScriptInsns, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_slice_insns", "1000000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionSliceInsns, SetFunctionSliceInsns,
                                                 ApplyFunctionSliceInsns, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_log_insns", "1000000000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionLogInsns, SetFunctionLogInsns,
                                                 ApplyFunctionLogInsns, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_wasm_insns", "1000000000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionWasmInsns, SetFunctionWasmInsns,
                                                 ApplyFunctionWasmInsns, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_wasm_max_mb", "64", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionWasmMaxMb, SetFunctionWasmMaxMb,
                                                 ApplyFunctionWasmMaxMb, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_overtime_max", "0", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionOvertimeMax, SetFunctionOvertimeMax,
                                                 ApplyFunctionOvertimeMax, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_overtime_threads",
                                                 default_overtime_threads().c_str(), VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionOvertimeThreads, SetFunctionOvertimeThreads,
                                                 ApplyFunctionOvertimeThreads, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_overtime_max_ms", "30000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionOvertimeMaxMs, SetFunctionOvertimeMaxMs,
                                                 ApplyFunctionOvertimeMaxMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tx_overlay_pool_bytes", "41943040", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetTxOverlayPoolBytes, SetTxOverlayPoolBytes,
                                                 ApplyTxOverlayPoolBytes, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tx_max_keys", "100000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetTxMaxKeys, SetTxMaxKeys,
                                                 ApplyTxMaxKeys, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tx_max_bytes", "67108864", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetTxMaxBytes, SetTxMaxBytes,
                                                 ApplyTxMaxBytes, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tx_max_age_ms", "60000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetTxMaxAgeMs, SetTxMaxAgeMs,
                                                 ApplyTxMaxAgeMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tx_lock_wait_ms", "5000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetTxLockWaitMs, SetTxLockWaitMs,
                                                 ApplyTxLockWaitMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_deadline_ms", "1000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionDeadlineMs, SetFunctionDeadlineMs,
                                                 ApplyFunctionDeadlineMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_deadline_max_ms", "30000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionDeadlineMaxMs, SetFunctionDeadlineMaxMs,
                                                 ApplyFunctionDeadlineMaxMs, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_slice_max_insns", "10000000", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionSliceMaxInsns, SetFunctionSliceMaxInsns,
                                                 ApplyFunctionSliceMaxInsns, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_wall_factor", "10", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionWallFactor, SetFunctionWallFactor,
                                                 ApplyFunctionWallFactor, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "function_max_depth", "100", VALKEYMODULE_CONFIG_DEFAULT,
                                                 GetFunctionMaxDepth, SetFunctionMaxDepth,
                                                 ApplyFunctionMaxDepth, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "ordered_keys", "yes", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetOrderedKeys, SetOrderedKeys,
                                                     ApplyOrderedKeys, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "hybrid_keys", "yes", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetHybridKeys, SetHybridKeys,
                                                     ApplyHybridKeys, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "arena_map", "all", VALKEYMODULE_CONFIG_DEFAULT,
                                            GetArenaMap, SetArenaMap, ApplyArenaMap, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "arena_dir", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                            GetArenaDir, SetArenaDir, ApplyArenaDir, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "functions_dir", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetFunctionsDir, SetFunctionsDir,
                                                     ApplyFunctionsDir, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "functions_sync_ms", "0", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetFunctionsSyncMs, SetFunctionsSyncMs,
                                                     ApplyFunctionsSyncMs, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "functions_git_pull", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetFunctionsGitPull, SetFunctionsGitPull,
                                                     ApplyFunctionsGitPull, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "functions_git_branch", "main", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetFunctionsGitBranch, SetFunctionsGitBranch,
                                                     ApplyFunctionsGitBranch, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "checkpoint_key", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetCheckpointKey, SetCheckpointKey,
                                                     ApplyCheckpointKey, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "functions_git_commit", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetFunctionsGitCommit, SetFunctionsGitCommit,
                                                     ApplyFunctionsGitCommit, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "functions_git_ssh_key", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetFunctionsGitSshKey, SetFunctionsGitSshKey,
                                                     ApplyFunctionsGitSshKey, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "server_port", "14000", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetServerPort, SetServerPort,
                                                     ApplyServerPort, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "raft_port", "0", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetRaftPort, SetRaftPort,
                                                     ApplyRaftPort, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "cluster_heartbeat_ms", "5000", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetClusterHeartbeatMs, SetClusterHeartbeatMs,
                                                     ApplyClusterHeartbeatMs, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "raft_snapshot_entries", "20000", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetRaftSnapshotEntries, SetRaftSnapshotEntries,
                                                     ApplyRaftSnapshotEntries, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "raft_shards", "128", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetRaftShards, SetRaftShards,
                                             ApplyRaftShards, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "cluster_secret", "off",
                                             VALKEYMODULE_CONFIG_DEFAULT | VALKEYMODULE_CONFIG_SENSITIVE,
                                             GetClusterSecret, SetClusterSecret,
                                             ApplyClusterSecret, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "raft_tls", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetRaftTls, SetRaftTls,
                                             ApplyRaftTls, nullptr);
    ret |= ValkeyModule_RegisterStringConfig(ctx, "raft_tls_ca_file", "off", VALKEYMODULE_CONFIG_DEFAULT,
                                             GetRaftTlsCaFile, SetRaftTlsCaFile,
                                             ApplyRaftTlsCaFile, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "server_binding", "127.0.0.1", VALKEYMODULE_CONFIG_DEFAULT,
                                                     GetServerBinding, SetServerBinding,
                                                     ApplyServerBinding, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tls_pem_certificate_chain_file", "server.crt", VALKEYMODULE_CONFIG_DEFAULT,
                                                         GetTlsPemCertificateChainFile, SetTlsPemCertificateChainFile,
                                                         ApplyTlsPemCertificateChainFile, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tls_private_key_file", "server.key", VALKEYMODULE_CONFIG_DEFAULT,
                                                         GetTlsPrivateKeyFile, SetTlsPrivateKeyFile,
                                                         ApplyTlsPrivateKeyFile, nullptr);

    ret |= ValkeyModule_RegisterStringConfig(ctx, "tls_tmp_dh_file", "server.dh", VALKEYMODULE_CONFIG_DEFAULT,
                                                         GetTlsTmpDhFile, SetTlsTmpDhFile,
                                                         ApplyTlsTmpDhFile, nullptr);

    return ret;
}

void barch::stop_configuration_restarts() {
    restart.shutdown();
}

int barch::set_configuration_value(ValkeyModuleString *Name, ValkeyModuleString *Value) {
    std::string name = ValkeyModule_StringPtrLen(Name, nullptr);
    std::string val = ValkeyModule_StringPtrLen(Value, nullptr);
    return set_configuration_value(name, val);
}
// ---- redis configuration names --------------------------------------------------
//
// Redis clients probe for settings by redis's names, and barch's own are different -
// max_memory_bytes, not maxmemory. These map one onto the other where the meaning
// genuinely matches, so a client can read, and in most cases write, a setting without
// knowing barch's vocabulary.
//
// Three kinds appear here:
//
//  - an alias, where a redis name means exactly one barch variable and values are
//    written the same way. GET and SET both work and pass straight through.
//  - an alias needing a value translated, where the meaning matches but the spelling
//    of a value does not: redis says noeviction where barch says none.
//  - a fixed answer, where barch has no such setting but can say something true about
//    it. appendonly is no because there is no append only file at all. These read, and
//    refuse to be set, rather than accepting a write that would quietly do nothing.
//
// A redis name that is none of those is deliberately absent. CONFIG GET then returns
// nothing for it, which is what redis does for a parameter it does not know, and is a
// better answer than a plausible looking lie. `databases` is the one worth naming:
// barch's key spaces are named rather than numbered and SELECT takes a name, so any
// number here would mislead a client about what SELECT will accept.
namespace {
    struct redis_alias { const char* redis_name; const char* barch_name; };
    const redis_alias redis_aliases[] = {
        {"maxmemory",          "max_memory_bytes"},
        {"maxmemory-policy",   "eviction_policy"},
        {"maxclients",         "max_resp_connections"},
        {"bind",               "server_binding"},
        {"port",               "server_port"},
        {"tls-cert-file",      "tls_pem_certificate_chain_file"},
        {"tls-key-file",       "tls_private_key_file"},
        {"tls-dh-params-file", "tls_tmp_dh_file"},
    };
    struct redis_fixed { const char* redis_name; const char* value; const char* why; };
    const redis_fixed redis_fixed_values[] = {
        {"appendonly",      "no", "there is no append only file"},
        {"appendfsync",     "no", "there is no append only file"},
        {"cluster-enabled", "no", "barch is not a cluster member"},
        {"daemonize",       "no", "barch runs inside its host server"},
        {"timeout",         "0",  "idle connections are not closed on a timer"},
    };
    /**
     * Redis writes byte sizes with a unit, and its units are not barch's: redis reads
     * 1k as 1000 and 1kb as 1024, where barch's parser takes a single letter and treats
     * k as 1024. Passing the string through would therefore be wrong by about 5% for
     * every value written the decimal way, and would not parse at all for the two
     * letter forms. So a redis size is resolved to a plain byte count here, which both
     * sides agree on. Returns false if it is not a size redis would accept either.
     */
    bool redis_bytes_to_plain(const std::string& v, std::string& plain) {
        size_t at = 0;
        while (at < v.size() && isdigit((unsigned char) v[at])) ++at;
        if (at == 0) return false;
        uint64_t n = std::strtoull(v.substr(0, at).c_str(), nullptr, 10);
        std::string unit = v.substr(at);
        std::transform(unit.begin(), unit.end(), unit.begin(), ::tolower);
        uint64_t mul = 0;
        if (unit.empty())      mul = 1;
        else if (unit == "b")  mul = 1;
        else if (unit == "k")  mul = 1000ull;
        else if (unit == "kb") mul = 1024ull;
        else if (unit == "m")  mul = 1000ull * 1000;
        else if (unit == "mb") mul = 1024ull * 1024;
        else if (unit == "g")  mul = 1000ull * 1000 * 1000;
        else if (unit == "gb") mul = 1024ull * 1024 * 1024;
        else return false;
        if (mul != 1 && n > std::numeric_limits<uint64_t>::max() / mul) return false;
        plain = std::to_string(n * mul);
        return true;
    }

    // barch spells "do not evict" as none, and also accepts no/nil/null; redis spells
    // it noeviction. Every other policy name is already the redis one
    std::string policy_to_redis(const std::string& v) {
        if (v == "none" || v == "no" || v == "nil" || v == "null") return "noeviction";
        return v;
    }
    std::string policy_from_redis(const std::string& v) {
        if (v == "noeviction") return "none";
        return v;
    }
}

const std::vector<std::string>& barch::redis_configuration_names() {
    static const std::vector<std::string> names = []() {
        std::vector<std::string> r;
        for (const auto& a : redis_aliases) r.emplace_back(a.redis_name);
        for (const auto& f : redis_fixed_values) r.emplace_back(f.redis_name);
        r.emplace_back("save");
        std::sort(r.begin(), r.end());
        return r;
    }();
    return names;
}

/**
 * The environment name a setting answers to: BARCH_ followed by its own name in upper
 * case, with hyphens as underscores because an environment name cannot carry one. So
 * max_memory_bytes reads BARCH_MAX_MEMORY_BYTES, and the redis name maxmemory-policy
 * reads BARCH_MAXMEMORY_POLICY.
 */
static std::string environment_name_of(const std::string& name) {
    std::string e = "BARCH_" + name;
    std::transform(e.begin(), e.end(), e.begin(), ::toupper);
    std::replace(e.begin(), e.end(), '-', '_');
    return e;
}

size_t barch::apply_environment_configuration() {
    size_t applied = 0;
    auto from_env = [&applied](const std::string& name) {
        auto env = environment_name_of(name);
        const char* value = std::getenv(env.c_str());
        if (value == nullptr) return;

        std::string why;
        if (is_read_only_configuration(name, why)) {
            // say so rather than ignore it - somebody who exported it expects an effect
            barch::err({"ignoring", env, "-", why});
            return;
        }
        // recorded, not acted on: reading BARCH_SERVER_PORT should not start a
        // server, and whoever is starting up will do that itself - TODO 241
        if (set_configuration_value(name, value, false) == VALKEYMODULE_OK) {
            barch::log({"configured", name, "from", env});
            ++applied;
        } else {
            barch::err({"could not apply", env, "=", value, "to", name});
        }
    };
    // the redis names first and barch's own second, so that if a setting is exported
    // under both - BARCH_MAXMEMORY and BARCH_MAX_MEMORY_BYTES - barch's own name is the
    // one that lands, being the more specific of the two
    for (const auto& name : redis_configuration_names()) from_env(name);
    for (const auto& name : configuration_names()) from_env(name);
    return applied;
}

bool barch::is_read_only_configuration(const std::string& name, std::string& why) {
    for (const auto& f : redis_fixed_values) {
        if (name == f.redis_name) { why = f.why; return true; }
    }
    if (name == "save") {
        why = "redis allows several interval and change pairs and barch has room for "
              "one - set save_interval and max_modifications_before_save instead";
        return true;
    }
    return false;
}

bool barch::get_redis_configuration_value(const std::string& name, std::string& value) {
    for (const auto& a : redis_aliases) {
        if (name == a.redis_name) {
            if (!get_configuration_value(a.barch_name, value)) return false;
            if (name == "maxmemory-policy") value = policy_to_redis(value);
            return true;
        }
    }
    for (const auto& f : redis_fixed_values) {
        if (name == f.redis_name) { value = f.value; return true; }
    }
    if (name == "save") {
        // redis writes this as "<seconds> <changes>" pairs. barch has exactly one such
        // pair: the interval it saves on, and the modification count that also triggers
        // a save. It is read only because redis allows several pairs and barch has room
        // for one, so a write could silently lose part of what was asked for
        std::string interval, mods;
        if (!get_configuration_value("save_interval", interval)) return false;
        if (!get_configuration_value("max_modifications_before_save", mods)) return false;
        value = std::to_string(std::strtoull(interval.c_str(), nullptr, 10) / 1000) + " " + mods;
        return true;
    }
    return false;
}

int barch::set_configuration_value(const std::string& name, const std::string &val,
                                   bool live) {
    // a secret's value stays out of the log - TODO 620
    barch::log({"setting", name, "to", is_secret_setting(name) ? std::string("(a secret)") : val});

    // a redis name is resolved to the barch variable it means before anything else
    std::string why;
    if (is_read_only_configuration(name, why)) {
        barch::err({"cannot set", name, "-", why});
        return VALKEYMODULE_ERR;
    }
    for (const auto& a : redis_aliases) {
        if (name == a.redis_name) {
            if (name == "maxmemory-policy") {
                return set_configuration_value(a.barch_name, policy_from_redis(val));
            }
            if (name == "maxmemory") {
                std::string plain;
                if (!redis_bytes_to_plain(val, plain)) return VALKEYMODULE_ERR;
                return set_configuration_value(a.barch_name, plain);
            }
            return set_configuration_value(a.barch_name, val);
        }
    }

    if (name == "request_work_bytes" || name == "shared_work_bytes") {
        uint64_t bytes{};
        const auto end = val.data() + val.size();
        const auto parsed = std::from_chars(val.data(), end, bytes);
        if (parsed.ec != std::errc{} || parsed.ptr != end) return VALKEYMODULE_ERR;
        if (name == "request_work_bytes" && test::knob("heap_fail_wake")) {
            work::heap_fail_wake_armed.store(bytes, std::memory_order_relaxed);
            return VALKEYMODULE_OK;
        }
        if (name == "request_work_bytes" && test::knob("heap_fail")) {
            work::heap_fail_armed.store(bytes, std::memory_order_relaxed);
            return VALKEYMODULE_OK;
        }
        auto& limit = name == "request_work_bytes" ? work::request_limit : work::shared_limit;
        limit.store(bytes, std::memory_order_relaxed);
        return VALKEYMODULE_OK;
    }
    if (name == "compression") {
        int r = SetCompressionType(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyCompressionType(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "db_number_prefix") {
        return SetDbNumberPrefix(val);

    } else if (name == "internal_shards") {
        int r = SetInternalShards(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyInternalShards(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "eviction_policy") {
        int r = SetEvictionType(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyEvictionType(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "max_memory_bytes") {
        return SetMaxMemoryBytes(val);
    } else if (name == "min_fragmentation_ratio") {
        return SetMinFragmentation(val);
    } else if (name == "pre_evict_thresh") {
        return SetPreEvictThresh(val);
    } else if (name == "active_defrag") {
        return SetActiveDefragType(val);
    } else if (name == "traffic_capture") {
        return SetTrafficCapture(val);
    } else if (name == "traffic_file") {
        return SetTrafficFile(val);
    } else if (name == "traffic_max_bytes") {
        return SetTrafficMaxBytes(val);
    } else if (name == "cgroup_memory_control") {
        return SetCGroupMemoryControl(val);
    } else if (name == "cgroup_memory_headroom") {
        return SetCGroupMemoryHeadroom(val);
    } else if (name == "cgroup_memory_path") {
        return SetCGroupMemoryPath(val);
    } else if (name == "aof_durability") {
        return SetAofDurability(val);
    } else if (name == "aof_dir") {
        return SetAofDir(val);
    } else if (name == "node_aof") {
        return SetNodeAof(val);
    } else if (name == "queue_dir") {
        return SetQueueDir(val);
    } else if (name == "traffic_headers") {
        return SetTrafficHeaders(val);
    } else if (name == "iteration_worker_count") {
        return SetIterationWorkerCount(val);
    } else if (name == "maintenance_poll_delay") {
        return SetMaintenancePollDelay(val);
    } else if (name == "max_defrag_page_count") {
        return SetMaxDefragPageCount(val);
    } else if (name == "max_scan_iterators") {
        return SetMaxScanIterators(val);
    } else if (name == "save_interval") {
        return SetSaveInterval(val);
    } else if (name == "max_modifications_before_save") {
        return SetMaxModificationsBeforeSave(val);
    } else if (name == "external_host") {
        return SetExternalHost(val);
    } else if (name == "static_bloom_filter") {
        auto r = SetStaticBloomFilter(val);
        if ( VALKEYMODULE_OK == r) {
            return ApplyStaticBloomFilter(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "rpc_max_buffer") {
        return SetRPCMaxBuffer(val);
    } else if (name == "rpc_query_buffer_limit") {
        return SetRPCQueryBufferLimit(val);
    } else if (name == "listen_port") {
        auto r = SetListenPort(val);
        if ( VALKEYMODULE_OK == r) {
            if (!live)
                return r;
            return ApplyListenPort(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "use_after_free_check") {
        auto r = SetUseAfterFreeCheck(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyUseAfterFreeCheck(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "log_page_access_trace") {
        auto r = SetEnablePageTrace(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyEnablePageTrace(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "rpc_client_max_wait_ms") {
        auto r = SetRPCClientMaxWait(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyRPCClientMaxWait(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "rpc_timeout_s") {
        return SetRpcTimeoutS(val);
    } else if (name == "foreign_timeout_ms") {
        auto r = SetForeignTimeoutMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyForeignTimeoutMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "foreign_pool_max_age_ms") {
        auto r = SetForeignPoolMaxAgeMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyForeignPoolMaxAgeMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "foreign_script_insns") {
        auto r = SetForeignScriptInsns(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyForeignScriptInsns(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_slice_insns") {
        auto r = SetFunctionSliceInsns(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionSliceInsns(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_log_insns") {
        auto r = SetFunctionLogInsns(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionLogInsns(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_wasm_insns") {
        auto r = SetFunctionWasmInsns(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionWasmInsns(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_wasm_max_mb") {
        auto r = SetFunctionWasmMaxMb(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionWasmMaxMb(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_overtime_max") {
        auto r = SetFunctionOvertimeMax(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionOvertimeMax(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_overtime_threads") {
        auto r = SetFunctionOvertimeThreads(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionOvertimeThreads(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_overtime_max_ms") {
        auto r = SetFunctionOvertimeMaxMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionOvertimeMaxMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "tx_overlay_pool_bytes") {
        auto r = SetTxOverlayPoolBytes(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTxOverlayPoolBytes(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "tx_max_keys") {
        auto r = SetTxMaxKeys(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTxMaxKeys(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "tx_max_bytes") {
        auto r = SetTxMaxBytes(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTxMaxBytes(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "tx_max_age_ms") {
        auto r = SetTxMaxAgeMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTxMaxAgeMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "tx_lock_wait_ms") {
        auto r = SetTxLockWaitMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTxLockWaitMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_deadline_ms") {
        auto r = SetFunctionDeadlineMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionDeadlineMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_deadline_max_ms") {
        auto r = SetFunctionDeadlineMaxMs(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionDeadlineMaxMs(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_slice_max_insns") {
        auto r = SetFunctionSliceMaxInsns(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionSliceMaxInsns(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_wall_factor") {
        auto r = SetFunctionWallFactor(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionWallFactor(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "function_max_depth") {
        auto r = SetFunctionMaxDepth(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyFunctionMaxDepth(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "ordered_keys") {
        auto r = SetOrderedKeys(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyOrderedKeys(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "hybrid_keys") {
        auto r = SetHybridKeys(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyHybridKeys(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "arena_map") {
        auto r = SetArenaMap(val);
        if (r == VALKEYMODULE_OK)
            return ApplyArenaMap(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "arena_dir") {
        auto r = SetArenaDir(val);
        if (r == VALKEYMODULE_OK)
            return ApplyArenaDir(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "functions_dir") {
        auto r = SetFunctionsDir(val);
        if (r == VALKEYMODULE_OK && live)
            return ApplyFunctionsDir(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "functions_sync_ms") {
        auto r = SetFunctionsSyncMs(val);
        if (r == VALKEYMODULE_OK && live)
            return ApplyFunctionsSyncMs(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "functions_git_pull") {
        auto r = SetFunctionsGitPull(val);
        if (r == VALKEYMODULE_OK)
            return ApplyFunctionsGitPull(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "checkpoint_key") {
        auto r = SetCheckpointKey(val);
        if (r == VALKEYMODULE_OK)
            return ApplyCheckpointKey(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "functions_git_branch") {
        auto r = SetFunctionsGitBranch(val);
        if (r == VALKEYMODULE_OK)
            return ApplyFunctionsGitBranch(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "functions_git_commit") {
        auto r = SetFunctionsGitCommit(val);
        if (r == VALKEYMODULE_OK)
            return ApplyFunctionsGitCommit(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "functions_git_ssh_key") {
        auto r = SetFunctionsGitSshKey(val);
        if (r == VALKEYMODULE_OK)
            return ApplyFunctionsGitSshKey(nullptr, nullptr, nullptr);
        return r;
    }else if (name == "server_port") {
        auto r = SetServerPort(val);
        if (r == VALKEYMODULE_OK) {
            // recorded either way; `live` decides whether it acts - TODO 241
            if (!live)
                return r;
            return ApplyServerPort(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "raft_port") {
        return SetRaftPort(val);
    }else if (name == "cluster_heartbeat_ms") {
        return SetClusterHeartbeatMs(val);
    }else if (name == "raft_snapshot_entries") {
        return SetRaftSnapshotEntries(val);
    }else if (name == "raft_shards") {
        return SetRaftShards(val);
    }else if (name == "cluster_secret") {
        return SetClusterSecret(val);
    }else if (name == "raft_tls") {
        return SetRaftTls(val);
    }else if (name == "raft_tls_ca_file") {
        return SetRaftTlsCaFile(val);
    }else if (name == "server_binding") {
        auto r = SetServerBinding(val);
        if (r == VALKEYMODULE_OK) {
            // recorded either way; `live` decides whether it acts - TODO 241
            if (!live)
                return r;
            return ApplyServerBinding(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "min_compressed_size") {
        auto r = SetMinCompressedSize(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyMinCompressedSize(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "max_resp_connections") {
        auto r = SetMaxRESPConnections(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyMaxRESPConnections(nullptr, nullptr, nullptr);
        }
        return r;
    } else if (name == "tls_pem_certificate_chain_file") {
        auto r = SetTlsPemCertificateChainFile(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTlsPemCertificateChainFile(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "tls_private_key_file") {
        auto r = SetTlsPrivateKeyFile(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTlsPrivateKeyFile(nullptr, nullptr, nullptr);
        }
        return r;
    }else if (name == "tls_tmp_dh_file") {
        auto r = SetTlsTmpDhFile(val);
        if (r == VALKEYMODULE_OK) {
            return ApplyTlsTmpDhFile(nullptr, nullptr, nullptr);
        }
        return r;
    }else {
        return VALKEYMODULE_ERR;
    }




}

bool barch::get_compression_enabled() {
    return live_compression.load(std::memory_order_relaxed);
}

uint64_t barch::get_max_module_memory() {
    return live_max_memory.load(std::memory_order_relaxed);
}

float barch::get_min_fragmentation_ratio() {
    std::lock_guard lock(state().config_mutex);
    return cfg().min_fragmentation_ratio;
}
double barch::get_pre_evict_thresh() {
    return live_pre_evict.load(std::memory_order_relaxed);
}
uint64_t barch::get_min_compressed_size() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().min_compressed_size;
}

bool barch::get_active_defrag() {
    return live_active_defrag.load(std::memory_order_relaxed);
}


bool barch::get_evict_volatile_lru() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_volatile_lru;
}

bool barch::get_evict_allkeys_lru() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_allkeys_lru;
}

bool barch::get_evict_volatile_lfu() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_volatile_lfu;
}

bool barch::get_evict_allkeys_lfu() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_allkeys_lfu;
}

bool barch::get_evict_volatile_random() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_volatile_random;
};

bool barch::get_evict_allkeys_random() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_allkeys_random;
}

bool barch::get_evict_volatile_ttl() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().evict_volatile_ttl;
}

std::string barch::get_db_number_prefix() {
    std::lock_guard lock(state().config_mutex);
    return state().db_number_prefix.c_str();
}

std::string barch::get_eviction_policy() {
    //std::lock_guard lock(state().config_mutex);
    return state().eviction_type.c_str();
}

bool barch::get_static_bloom_filter() {
    return cfg().static_bloom_filter;
}


bool barch::get_use_minimum_threads() {
    return cfg().use_minimum_threads;
}
barch::configuration_record barch::get_configuration() {
    std::lock_guard lock(state().config_mutex);
    return state().record;
}

uint64_t barch::get_maintenance_poll_delay() {
    std::lock_guard lock(state().config_mutex);
    return cfg().maintenance_poll_delay;
}

uint64_t barch::get_max_scan_iterators() {
    std::lock_guard lock(state().config_mutex);
    return cfg().max_scan_iterators;
}

uint64_t barch::get_max_defrag_page_count() {
    std::lock_guard lock(state().config_mutex);
    return cfg().max_defrag_page_count;
}
uint64_t barch::get_max_resp_connections() {
    std::lock_guard lock(state().config_mutex);
    return cfg().max_resp_connections;
}

unsigned barch::get_iteration_worker_count() {
    std::lock_guard lock(state().config_mutex);
    return cfg().iteration_worker_count;
}

uint64_t barch::get_save_interval() {
    std::lock_guard lock(state().config_mutex);
    return cfg().save_interval;
}

uint64_t barch::get_max_modifications_before_save() {
    std::lock_guard lock(state().config_mutex);
    return cfg().max_modifications_before_save;
}
uint64_t barch::get_rpc_max_buffer() {
    return cfg().rpc_max_buffer;
}

uint64_t barch::get_rpc_query_buffer_limit() {
    std::lock_guard lock(state().config_mutex);
    return cfg().rpc_query_buffer_limit;
}

uint64_t barch::get_rpc_max_client_wait_ms() {
    return cfg().rpc_client_max_wait_ms;
}

uint64_t barch::get_foreign_timeout_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().foreign_timeout_ms;
}

uint64_t barch::get_foreign_pool_max_age_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().foreign_pool_max_age_ms;
}

uint64_t barch::get_foreign_script_insns() {
    std::lock_guard lock(state().config_mutex);
    return cfg().foreign_script_insns;
}

uint64_t barch::get_function_slice_insns() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_slice_insns;
}

uint64_t barch::get_function_log_insns() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_log_insns;
}

uint64_t barch::get_function_wasm_insns() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_wasm_insns;
}

uint64_t barch::get_function_wasm_max_mb() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_wasm_max_mb;
}

uint64_t barch::get_function_overtime_max() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_overtime_max;
}

uint64_t barch::get_function_overtime_threads() {
    std::lock_guard lock(state().config_mutex);
    const uint64_t n = cfg().function_overtime_threads;
    return n ? n : overtime_threads_default();
}

uint64_t barch::get_function_overtime_max_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_overtime_max_ms;
}

uint64_t barch::get_tx_overlay_pool_bytes() {
    std::lock_guard lock(state().config_mutex);
    return cfg().tx_overlay_pool_bytes;
}

uint64_t barch::get_tx_max_keys() {
    std::lock_guard lock(state().config_mutex);
    return cfg().tx_max_keys;
}

uint64_t barch::get_tx_max_bytes() {
    std::lock_guard lock(state().config_mutex);
    return cfg().tx_max_bytes;
}

uint64_t barch::get_tx_max_age_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().tx_max_age_ms;
}

uint64_t barch::get_tx_lock_wait_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().tx_lock_wait_ms;
}

uint64_t barch::get_function_deadline_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_deadline_ms;
}

uint64_t barch::get_function_deadline_max_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_deadline_max_ms;
}

uint64_t barch::get_function_slice_max_insns() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_slice_max_insns;
}

uint64_t barch::get_function_wall_factor() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_wall_factor;
}

uint64_t barch::get_function_max_depth() {
    std::lock_guard lock(state().config_mutex);
    return cfg().function_max_depth;
}

bool barch::get_use_after_free_check() {
    // no lock: an allocator reads this as it's built - see SetUseAfterFreeCheck
    return std::atomic_ref<bool>(cfg().use_after_free_check).load(std::memory_order_relaxed);
}

bool barch::get_log_page_access_trace() {
    //std::lock_guard lock(state().config_mutex);
    return cfg().log_page_access_trace;
}

std::chrono::seconds barch::get_rpc_connect_to_s() {
    std::lock_guard lock(state().config_mutex);   // set by rpc_timeout_s - TODO 1063
    return std::chrono::seconds(cfg().rpc_connect_to_s);
}
std::chrono::seconds barch::get_rpc_read_to_s() {
    std::lock_guard lock(state().config_mutex);   // set by rpc_timeout_s - TODO 1063
    return std::chrono::seconds(cfg().rpc_read_to_s);
}
std::chrono::seconds barch::get_rpc_write_to_s() {
    std::lock_guard lock(state().config_mutex);   // set by rpc_timeout_s - TODO 1063
    return std::chrono::seconds(cfg().rpc_write_to_s);
}
bool barch::get_ordered_keys() {
    return live_ordered_keys.load(std::memory_order_relaxed);
}

bool barch::get_hybrid_keys() {
    return live_hybrid_keys.load(std::memory_order_relaxed);
}

static bool cfg_off(const std::string& s) {
    return s.empty() || s == "off" || s == "none" || s == "no";
}

std::string barch::get_arena_map() {
    return cfg().arena_map.empty() ? std::string("all") : cfg().arena_map;
}
/*
 * The directories below are where data goes, so a relative one is in the data
 * directory, not in whatever the working directory has become since - TODO 526.
 * Off is still empty.
 */
static std::string in_data_dir(const std::string& dir) {
    return dir.empty() ? dir : barch::data_path(dir);
}

std::string barch::get_arena_dir() {
    return cfg_off(cfg().arena_dir) ? std::string() : in_data_dir(cfg().arena_dir);
}

/*
 * What each named space asked for, keyed by the decorated name an arena carries.
 * Written once while a space is built and read whenever one of its arenas grows,
 * so a shared_mutex rather than a plain one: growth is rare but it happens on every
 * shard thread at once when a space is filling.
 */
namespace {
    struct space_arena {
        std::string dir;
        std::string map;
    };
    // never destroyed: a save on a maintenance thread reads these while the
    // process exits, and function statics built after the space registry are torn
    // down before it joins those threads - the TODO 57 pattern, which TSan caught
    // here once a dictionary's store could save the space late in a run (TODO 527)
    std::shared_mutex& space_arena_lock() {
        static auto* m = new std::shared_mutex;
        return *m;
    }
    std::unordered_map<std::string, space_arena>& space_arenas() {
        static auto* m = new std::unordered_map<std::string, space_arena>;
        return *m;
    }
}

void barch::set_space_arena(const std::string& space, const std::string& dir, const std::string& map) {
    std::unique_lock l(space_arena_lock());
    if (dir.empty() && map.empty()) {
        space_arenas().erase(space);
        return;
    }
    space_arenas()[space] = {dir, map};
}

void barch::forget_space_arena(const std::string& space) {
    std::unique_lock l(space_arena_lock());
    space_arenas().erase(space);
}

/** the space's answer if it has one, else the global */
static bool space_arena_setting(const std::string& space, bool want_dir, std::string& out) {
    if (space.empty())
        return false;
    std::shared_lock l(space_arena_lock());
    auto i = space_arenas().find(space);
    if (i == space_arenas().end())
        return false;
    const auto& v = want_dir ? i->second.dir : i->second.map;
    if (v.empty())
        return false;
    out = v;
    return true;
}

std::string barch::get_arena_dir(const std::string& space) {
    std::string mine;
    if (space_arena_setting(space, true, mine))
        return cfg_off(mine) ? std::string() : in_data_dir(mine);
    return get_arena_dir();
}

std::string barch::get_arena_map(const std::string& space) {
    std::string mine;
    if (space_arena_setting(space, false, mine))
        return mine;
    return get_arena_map();
}
/*
 * The git poller reads these from its own thread every loop (read_repos), and
 * CONFIG SET writes them under config_mutex, so they are read under it too. The
 * poller has run from boot since TODO 584, which is when CI's TSan job caught
 * functions_dir being copied while it was assigned - TODO 592.
 */
template<typename T>
static T under_config_lock(const T& field) {
    std::lock_guard lock(state().config_mutex);
    return field;
}
std::string barch::get_functions_dir() {
    auto dir = under_config_lock(cfg().functions_dir);
    return cfg_off(dir) ? std::string() : in_data_dir(dir);
}
uint64_t barch::get_functions_sync_ms() {
    return under_config_lock(cfg().functions_sync_ms);
}
bool barch::get_functions_git_pull() {
    return under_config_lock(cfg().functions_git_pull);
}
std::string barch::get_checkpoint_key() {
    auto key = under_config_lock(cfg().checkpoint_key);
    return key == "off" ? std::string() : key;
}

bool barch::checkpoint_key_set() {
    return checkpoint_key_on.load(std::memory_order_relaxed);
}

std::string barch::get_functions_git_branch() {
    return under_config_lock(cfg().functions_git_branch);
}
std::string barch::get_functions_git_commit() {
    auto commit = under_config_lock(cfg().functions_git_commit);
    return cfg_off(commit) ? std::string() : commit;
}
std::string barch::get_functions_git_ssh_key() {
    auto key = under_config_lock(cfg().functions_git_ssh_key);
    return cfg_off(key) ? std::string() : key;
}

bool barch::get_traffic_capture() {
    // no lock and no mutex: this is asked once per command. See the note on the
    // field in configuration.h for why it is an atomic_ref and not an atomic
    return std::atomic_ref<bool>(cfg().traffic_capture).load(std::memory_order_relaxed);
}
std::string barch::get_traffic_file() {
    std::lock_guard lock(state().config_mutex);
    return in_data_dir(cfg().traffic_file.empty() ? std::string("barch_traffic.dat") : cfg().traffic_file);
}
std::string barch::get_traffic_headers() {
    std::lock_guard lock(state().config_mutex);
    // "off", "none", "no" and empty all mean no headers, which is the same
    // vocabulary arena_dir and functions_dir use for a setting that is not set
    return cfg_off(cfg().traffic_headers) ? std::string() : cfg().traffic_headers;
}
bool barch::get_cgroup_memory_control() {
    std::lock_guard lock(state().config_mutex);
    return cfg().cgroup_memory_control;
}

uint64_t barch::get_cgroup_memory_headroom() {
    std::lock_guard lock(state().config_mutex);
    return cfg().cgroup_memory_headroom;
}

std::string barch::get_queue_dir() {
    std::lock_guard lock(state().config_mutex);
    return cfg_off(cfg().queue_dir) ? std::string() : in_data_dir(cfg().queue_dir);
}

std::string barch::get_aof_dir() {
    std::lock_guard lock(state().config_mutex);
    return cfg_off(cfg().aof_dir) ? std::string() : in_data_dir(cfg().aof_dir);
}

bool barch::get_node_aof() {
    std::lock_guard lock(state().config_mutex);
    return cfg().node_aof;
}

std::string barch::get_aof_durability() {
    std::lock_guard lock(state().config_mutex);
    return cfg().aof_durability;
}

barch::aof_sync_setting barch::get_aof_sync() {
    std::string text;
    {
        std::lock_guard lock(state().config_mutex);
        text = cfg().aof_durability;
    }
    aof_sync_setting out;
    // it was validated when it was set, so a failure here means the default
    (void) parse_durability(text, out);
    return out;
}

std::string barch::get_cgroup_memory_path() {
    std::lock_guard lock(state().config_mutex);
    const auto& p = cfg().cgroup_memory_path;
    return cfg_off(p) ? std::string() : p;
}

uint64_t barch::get_traffic_max_bytes() {
    // no lock: asked once per recorded command - see the note in SetTrafficMaxBytes
    return std::atomic_ref<uint64_t>(cfg().traffic_max_bytes).load(std::memory_order_relaxed);
}
uint64_t barch::get_internal_shards() {
    return cfg().internal_shards;
}

uint64_t barch::get_server_port() {
    std::lock_guard lock(state().config_mutex);
    return cfg().server_port;
}

std::string barch::get_external_host() {
    std::lock_guard lock(state().config_mutex);
    return cfg().external_host;
}

uint64_t barch::get_raft_port() {
    std::lock_guard lock(state().config_mutex);
    return cfg().raft_port;
}

bool barch::is_secret_setting(const std::string& name) {
    std::string n = name;
    std::transform(n.begin(), n.end(), n.begin(), ::tolower);
    return n == "cluster_secret";
}

std::string barch::get_cluster_secret() {
    std::lock_guard lock(state().config_mutex);
    return cfg().cluster_secret;
}

bool barch::get_raft_tls() {
    std::lock_guard lock(state().config_mutex);
    return cfg().raft_tls;
}

std::string barch::get_raft_tls_ca_file() {
    std::lock_guard lock(state().config_mutex);
    return cfg().raft_tls_ca_file == "off" ? std::string{} : cfg().raft_tls_ca_file;
}

uint64_t barch::get_raft_shards() {
    std::lock_guard lock(state().config_mutex);
    return cfg().raft_shards;
}

uint64_t barch::get_cluster_heartbeat_ms() {
    std::lock_guard lock(state().config_mutex);
    return cfg().cluster_heartbeat_ms;
}

uint64_t barch::get_raft_snapshot_entries() {
    std::lock_guard lock(state().config_mutex);
    return cfg().raft_snapshot_entries;
}

std::string barch::get_server_binding() {
    std::lock_guard lock(state().config_mutex);
    return cfg().server_binding;
}


static std::vector<size_t> init_shard_sizes() {
    std::vector<size_t> r;

    auto shards = barch::get_internal_shards();

    for (size_t s = 0; s < shards;++s) {
        r.push_back(s);
    }
    return r;
}

const std::vector<size_t>& barch::get_shard_count() {
    static std::vector<size_t> shards = init_shard_sizes();
    return shards;
}
namespace barch{
    std::string get_tls_pem_certificate_chain_file() {
        std::lock_guard lock(state().config_mutex);
        return cfg().tls_pem_certificate_chain_file;
    }
    std::string get_tls_private_key_file() {
        std::lock_guard lock(state().config_mutex);
        return cfg().tls_private_key_file;
    }
    std::string get_tls_tmp_dh_file() {
        std::lock_guard lock(state().config_mutex);
        return cfg().tls_tmp_dh_file;
    }
}

// ===========================================================================================================
// Reflection for CONFIG GET.
//
// These read the live record rather than the state() reflection strings. Those strings
// are only filled in when something sets the variable, so a variable still on its
// default would read back empty. The two enum shaped ones are the exception: their
// parsed form in the record is an int or a set of booleans, and their reflection string
// carries a real default, so they are read from there.
//
// Every value produced here has to be something set_configuration_value will take back,
// which is what lets a client round trip a variable it has read.
static std::string cfg_bool(bool v) {
    return v ? "on" : "off";
}
template<typename F>
static std::string cfg_float(F v) {
    // formatted at the width it is stored at - widening a float to a double first
    // turns 0.6 into 0.6000000238418579
    std::string s = fmt::format("{}", v);
    if (s.find('.') == std::string::npos && s.find('e') == std::string::npos) {
        s += ".0"; // is_float insists on seeing a decimal point
    }
    return s;
}

const std::vector<std::string>& barch::configuration_names() {
    static const std::vector<std::string> names = {
        "active_defrag", "aof_dir", "aof_durability", "node_aof", "queue_dir", "compression", "db_number_prefix", "eviction_policy",
        "cluster_heartbeat_ms", "cluster_secret", "external_host", "foreign_pool_max_age_ms", "foreign_script_insns",
        "function_slice_insns", "function_log_insns", "function_wasm_insns", "function_wasm_max_mb",
        "function_overtime_max", "function_overtime_threads", "function_overtime_max_ms",
        "function_deadline_ms", "function_max_depth",
        "tx_overlay_pool_bytes", "tx_max_keys", "tx_max_bytes", "tx_max_age_ms", "tx_lock_wait_ms",
        "request_work_bytes", "shared_work_bytes",
        "function_deadline_max_ms", "function_slice_max_insns", "function_wall_factor",
        "foreign_timeout_ms",
        "internal_shards", "iteration_worker_count", "listen_port", "log_page_access_trace",
        "maintenance_poll_delay", "max_defrag_page_count", "max_memory_bytes",
        "max_modifications_before_save", "max_resp_connections", "max_scan_iterators",
        "min_compressed_size", "min_fragmentation_ratio", "ordered_keys", "hybrid_keys",
        "arena_dir", "arena_map", "cgroup_memory_control", "cgroup_memory_headroom", "cgroup_memory_path",
        "functions_dir", "functions_sync_ms", "functions_git_pull", "functions_git_branch",
        "functions_git_commit", "functions_git_ssh_key", "checkpoint_key",
        "pre_evict_thresh", "raft_port", "raft_shards", "raft_snapshot_entries", "raft_tls", "raft_tls_ca_file", "rpc_client_max_wait_ms", "rpc_max_buffer", "rpc_query_buffer_limit", "rpc_timeout_s", "save_interval",
        "server_binding", "server_port", "static_bloom_filter",
        "tls_pem_certificate_chain_file", "tls_private_key_file", "tls_tmp_dh_file",
        "traffic_capture", "traffic_file", "traffic_headers", "traffic_max_bytes",
        "use_after_free_check"
    };
    return names;
}

static bool get_native_configuration_value(const std::string& name, std::string& value) {
    std::lock_guard lock(state().config_mutex);
    const auto& c = cfg();
    if (name == "active_defrag")                    value = cfg_bool(c.active_defrag);
    else if (name == "request_work_bytes")          value = std::to_string(barch::work::request_limit.load());
    else if (name == "shared_work_bytes")           value = std::to_string(barch::work::shared_limit.load());
    else if (name == "compression")                 value = state().compression_type.c_str();
    else if (name == "db_number_prefix")            value = state().db_number_prefix.c_str();
    else if (name == "internal_shards")             value = state().internal_shards.c_str();
    else if (name == "eviction_policy")             value = state().eviction_type.c_str();
    else if (name == "external_host")               value = c.external_host;
    else if (name == "foreign_pool_max_age_ms")     value = std::to_string(c.foreign_pool_max_age_ms);
    else if (name == "foreign_script_insns")        value = std::to_string(c.foreign_script_insns);
    else if (name == "function_slice_insns")        value = std::to_string(c.function_slice_insns);
    else if (name == "function_log_insns")          value = std::to_string(c.function_log_insns);
    else if (name == "function_wasm_insns")         value = std::to_string(c.function_wasm_insns);
    else if (name == "function_wasm_max_mb")        value = std::to_string(c.function_wasm_max_mb);
    else if (name == "function_overtime_max") value = std::to_string(c.function_overtime_max);
    else if (name == "function_overtime_threads")
        value = std::to_string(c.function_overtime_threads ? c.function_overtime_threads
                                                           : overtime_threads_default());
    else if (name == "function_overtime_max_ms") value = std::to_string(c.function_overtime_max_ms);
    else if (name == "tx_overlay_pool_bytes")       value = std::to_string(c.tx_overlay_pool_bytes);
    else if (name == "tx_max_keys") value = std::to_string(c.tx_max_keys);
    else if (name == "tx_max_bytes") value = std::to_string(c.tx_max_bytes);
    else if (name == "tx_max_age_ms") value = std::to_string(c.tx_max_age_ms);
    else if (name == "tx_lock_wait_ms") value = std::to_string(c.tx_lock_wait_ms);
    else if (name == "function_deadline_ms")        value = std::to_string(c.function_deadline_ms);
    else if (name == "function_deadline_max_ms") value = std::to_string(c.function_deadline_max_ms);
    else if (name == "function_slice_max_insns") value = std::to_string(c.function_slice_max_insns);
    else if (name == "function_wall_factor") value = std::to_string(c.function_wall_factor);
    else if (name == "function_max_depth")          value = std::to_string(c.function_max_depth);
    else if (name == "foreign_timeout_ms")          value = std::to_string(c.foreign_timeout_ms);
    else if (name == "iteration_worker_count")      value = std::to_string(c.iteration_worker_count);
    else if (name == "listen_port")                 value = std::to_string(c.listen_port);
    else if (name == "log_page_access_trace")       value = cfg_bool(c.log_page_access_trace);
    else if (name == "use_after_free_check")        value = cfg_bool(barch::get_use_after_free_check());
    else if (name == "maintenance_poll_delay")      value = std::to_string(c.maintenance_poll_delay);
    else if (name == "max_defrag_page_count")       value = std::to_string(c.max_defrag_page_count);
    else if (name == "max_memory_bytes")            value = std::to_string(c.n_max_memory_bytes);
    else if (name == "max_modifications_before_save") value = std::to_string(c.max_modifications_before_save);
    else if (name == "max_resp_connections")        value = std::to_string(c.max_resp_connections);
    else if (name == "max_scan_iterators")          value = std::to_string(c.max_scan_iterators);
    else if (name == "min_compressed_size")         value = std::to_string(c.min_compressed_size);
    else if (name == "min_fragmentation_ratio")     value = cfg_float(c.min_fragmentation_ratio);
    else if (name == "ordered_keys")                value = cfg_bool(c.ordered_keys);
    else if (name == "hybrid_keys")                 value = cfg_bool(c.hybrid_keys);
    else if (name == "arena_dir")                   value = c.arena_dir;
    else if (name == "arena_map")                   value = c.arena_map;
    else if (name == "functions_dir")                value = c.functions_dir;
    else if (name == "functions_sync_ms")            value = std::to_string(c.functions_sync_ms);
    else if (name == "functions_git_pull")           value = cfg_bool(c.functions_git_pull);
    else if (name == "functions_git_branch")         value = c.functions_git_branch.empty() ? "main" : c.functions_git_branch;
    else if (name == "functions_git_commit")         value = c.functions_git_commit.empty() ? "off" : c.functions_git_commit;
    else if (name == "functions_git_ssh_key")        value = c.functions_git_ssh_key;
    else if (name == "checkpoint_key")               value = c.checkpoint_key.empty() ? "off" : c.checkpoint_key;
    else if (name == "traffic_capture")             value = state().traffic_capture.c_str();
    else if (name == "traffic_file")                value = c.traffic_file;
    else if (name == "traffic_max_bytes")           value = std::to_string(barch::get_traffic_max_bytes());
    else if (name == "cgroup_memory_control")       value = cfg_bool(c.cgroup_memory_control);
    else if (name == "cgroup_memory_headroom")      value = std::to_string(c.cgroup_memory_headroom);
    else if (name == "cgroup_memory_path")          value = c.cgroup_memory_path;
    else if (name == "aof_durability")              value = c.aof_durability;
    else if (name == "aof_dir")                     value = c.aof_dir;
    else if (name == "node_aof")                    value = cfg_bool(c.node_aof);
    else if (name == "queue_dir")                   value = c.queue_dir;
    else if (name == "traffic_headers")             value = c.traffic_headers;
    else if (name == "pre_evict_thresh")            value = cfg_float(c.pre_evict_thresh);
    else if (name == "rpc_client_max_wait_ms")      value = std::to_string(c.rpc_client_max_wait_ms);
    else if (name == "rpc_max_buffer")              value = std::to_string(c.rpc_max_buffer);
    else if (name == "rpc_query_buffer_limit")      value = std::to_string(c.rpc_query_buffer_limit);
    else if (name == "rpc_timeout_s")               value = std::to_string(c.rpc_read_to_s);
    else if (name == "save_interval")               value = std::to_string(c.save_interval);
    else if (name == "server_binding")              value = c.server_binding;
    else if (name == "server_port")                 value = std::to_string(c.server_port);
    else if (name == "raft_port")                   value = std::to_string(c.raft_port);
    else if (name == "cluster_heartbeat_ms")        value = std::to_string(c.cluster_heartbeat_ms);
    else if (name == "raft_snapshot_entries")       value = std::to_string(c.raft_snapshot_entries);
    else if (name == "raft_shards")                 value = std::to_string(c.raft_shards);
    // only whether it's set: CONFIG GET * shouldn't hand it out - TODO 620
    else if (name == "cluster_secret")              value = c.cluster_secret.empty() ? "off" : "(set)";
    else if (name == "raft_tls")                    value = cfg_bool(c.raft_tls);
    else if (name == "raft_tls_ca_file")            value = c.raft_tls_ca_file;
    else if (name == "static_bloom_filter")         value = cfg_bool(c.static_bloom_filter);
    else if (name == "tls_pem_certificate_chain_file") value = c.tls_pem_certificate_chain_file;
    else if (name == "tls_private_key_file")        value = c.tls_private_key_file;
    else if (name == "tls_tmp_dh_file")             value = c.tls_tmp_dh_file;
    else return false;
    return true;
}

bool barch::get_configuration_value(const std::string& name, std::string& value) {
    if (get_native_configuration_value(name, value)) return true;
    return get_redis_configuration_value(name, value);
}
