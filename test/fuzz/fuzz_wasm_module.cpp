// Fuzz target for a stored WASM function's module in WAMR, built and patched as
// barch builds it: loaded, its imports and exports walked, and, when it's one barch
// would run, instantiated and called with a cap on its instructions. The rules are
// load_checked's in src/foreign/wasm_driver.cpp, without barch's own imports.
// TODO 1153.
#include "foreign/driver.h"
#include "foreign/wasm_memory.h"
#include "wasm_export.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

extern "C" int (*barch_wasm_budget_hook)(wasm_exec_env_t exec_env);

// sastam.cpp's cgroup limits come from the configuration, which isn't linked
namespace barch {
bool get_cgroup_memory_control() { return false; }
uint64_t get_cgroup_memory_headroom() { return 0; }
std::string get_cgroup_memory_path() { return {}; }
} // namespace barch

namespace {
constexpr uint32_t stack_bytes = 64 * 1024;

int out_of_budget(wasm_exec_env_t) {
    return 0;               // no more: WAMR stops the call
}

bool ready() {
    static const bool ok = [] {
        RuntimeInitArgs init;
        std::memset(&init, 0, sizeof init);
        init.mem_alloc_type = Alloc_With_Allocator;
        init.mem_alloc_option.allocator.malloc_func = (void*) barch::foreign::wasm_alloc;
        init.mem_alloc_option.allocator.realloc_func = (void*) barch::foreign::wasm_realloc;
        init.mem_alloc_option.allocator.free_func = (void*) barch::foreign::wasm_free;
        if (!wasm_runtime_full_init(&init)) return false;
        wasm_runtime_set_log_level(WASM_LOG_LEVEL_FATAL);
        barch_wasm_budget_hook = out_of_budget;
        return true;
    }();
    return ok;
}

bool runnable(wasm_module_t m) {
    if (wasm_runtime_get_import_count(m) > 0) return false;
    bool call = false;
    const int32_t exports = wasm_runtime_get_export_count(m);
    for (int32_t i = 0; i < exports; ++i) {
        wasm_export_t ex;
        wasm_runtime_get_export_type(m, i, &ex);
        const std::string name = ex.name ? ex.name : "";
        if (name == "__post_instantiate") return false;
        if (name == "call")
            call = ex.kind == WASM_IMPORT_EXPORT_KIND_FUNC && wasm_func_type_get_param_count(ex.u.func_type) == 0
                   && wasm_func_type_get_result_count(ex.u.func_type) == 1
                   && wasm_func_type_get_result_valkind(ex.u.func_type, 0) == WASM_I32;
    }
    return call;
}

void run(wasm_module_t m, size_t size) {
    char why[128] = {0};
    InstantiationArgs2* args = nullptr;
    if (!wasm_runtime_instantiation_args_create(&args)) return;
    wasm_runtime_instantiation_args_set_max_memory_pages(args, 64);
    wasm_runtime_instantiation_args_set_default_stack_size(args, stack_bytes);
    wasm_runtime_instantiation_args_set_host_managed_heap_size(args, 0);
    barch::foreign::wasm_budget budget((64u << 16) + barch::foreign::wasm_load_budget(size));
    wasm_module_inst_t inst = wasm_runtime_instantiate_ex2(m, args, why, sizeof why);
    wasm_runtime_instantiation_args_destroy(args);
    if (!inst) return;
    if (wasm_exec_env_t env = wasm_runtime_create_exec_env(inst, stack_bytes)) {
        if (auto fn = wasm_runtime_lookup_function(inst, "call")) {
            uint32_t argv[2] = {0, 0};
            wasm_runtime_set_instruction_count_limit(env, 20000);
            wasm_runtime_call_wasm(env, fn, 0, argv);
        }
        wasm_runtime_destroy_exec_env(env);
    }
    wasm_runtime_deinstantiate(inst);
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 8 || size > 65536 || !ready()) return 0;
    // barch's own look at it comes first, and refuses a start section, which would run
    // with no cap
    barch::foreign::wasm_sections sections;
    std::string err;
    if (!barch::foreign::read_wasm_sections(std::string((const char*) data, size), sections, err)
        || sections.has_start)
        return 0;
    std::vector<uint8_t> bytes(data, data + size);      // the loader writes to it
    char why[128] = {0};
    wasm_module_t m = nullptr;
    {
        barch::foreign::wasm_budget budget(barch::foreign::wasm_load_budget(size));
        m = wasm_runtime_load(bytes.data(), (uint32_t) bytes.size(), why, sizeof why);
    }
    if (m) {
        if (runnable(m)) run(m, size);
        wasm_runtime_unload(m);
    }
    return 0;
}
