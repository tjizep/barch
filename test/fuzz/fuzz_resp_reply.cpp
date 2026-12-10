// Fuzz target for the RESP2/RESP3 reply parser (src/resp_reply.cpp).
// Feeds arbitrary bytes in variable-sized chunks with bounded limits and drains
// completed replies.
// TODO 1075.
#include "resp_reply.h"

#include <cstddef>
#include <cstdint>
#include <string>

namespace barch {
bool get_cgroup_memory_control() { return false; }
uint64_t get_cgroup_memory_headroom() { return 0; }
std::string get_cgroup_memory_path() { return {}; }
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 2) return 0;

    const uint8_t mode = data[0];
    const char* wire = reinterpret_cast<const char*>(data + 1);
    const size_t wire_len = size - 1;

    barch::resp::limits lim;
    lim.max_bulk = 64u * 1024u;
    lim.max_reply = 256u * 1024u;
    lim.max_elements = 4096u;
    lim.max_depth = 32;

    barch::resp::reply_parser parser(lim);
    size_t at = 0;
    size_t step = 0;
    while (at < wire_len) {
        size_t chunk = 0;
        switch (mode & 3u) {
            case 0: chunk = 1; break;
            case 1: chunk = 1 + ((mode >> 2) & 0x1fu); break;
            case 2: chunk = 1 + ((static_cast<unsigned>(wire[at]) + step) % 64u); break;
            default: chunk = wire_len - at; break;
        }
        if (chunk > wire_len - at) chunk = wire_len - at;
        parser.feed(wire + at, chunk);
        at += chunk;
        ++step;

        for (size_t i = 0; i < 1024; ++i) {
            Variable out;
            std::string err;
            int rc = parser.next(out, err);
            if (rc < 0) return 0;
            if (rc == 0) break;
        }
    }
    (void)parser.buffered();
    (void)parser.idle();
    return 0;
}
