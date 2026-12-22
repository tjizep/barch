// Fuzz target for a stored function's settings (src/foreign/function_meta.cpp): the
// --@barch header of a Luau source, and a WASM module's sections and the transport
// its barch section declares. The first byte picks the raw bytes, or a JSON text put
// where the reader looks for one. What's refused has to say why.
// TODO 1153.
#include "foreign/driver.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string>

// sastam.cpp's cgroup limits come from the configuration, which isn't linked
namespace barch {
bool get_cgroup_memory_control() { return false; }
uint64_t get_cgroup_memory_headroom() { return 0; }
std::string get_cgroup_memory_path() { return {}; }
} // namespace barch

using namespace barch::foreign;

namespace {
void need(bool ok) {
    if (!ok) std::abort();
}

void leb(std::string& out, size_t v) {
    do {
        const auto b = (uint8_t) (v & 0x7f);
        v >>= 7;
        out.push_back((char) (v ? b | 0x80 : b));
    } while (v);
}

/** a module that is only a barch section holding `json` */
std::string module_of(const std::string& json) {
    std::string out("\0asm\1\0\0\0", 8);
    out.push_back(0);
    leb(out, 6 + json.size());
    out += std::string("\5barch", 6) + json;
    return out;
}

void read_all(const std::string& source) {
    std::string err;
    function_meta meta;
    need(read_function_meta(source, meta, err) || !err.empty());
    if (!is_wasm_module(source)) return;
    err.clear();
    wasm_sections sections;
    const bool whole = read_wasm_sections(source, sections, err);
    need(whole || !err.empty());
    need(sections.meta.size() <= source.size());
    err.clear();
    resp_spec resp;
    cron_spec cron;
    queue_spec queue;
    need(read_wasm_transport(source, &resp, &cron, &queue, err) || !err.empty());
    err.clear();
    http_route route;
    need(read_wasm_route(source, route, err) || !err.empty());
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 1 || size > (1u << 20)) return 0;
    const std::string rest((const char*) data + 1, size - 1);
    switch (data[0] % 4) {
        case 0: read_all(rest); break;
        case 1: read_all(module_of(rest)); break;
        case 2: read_all("--@barch " + rest); break;
        default: read_all("--[[@barch " + rest + "]]"); break;
    }
    return 0;
}
