// Fuzz target for the RESP request parser (src/rpc/redis_parser.cpp).
// Splits the fuzz input into variable-sized chunks to exercise partial reads,
// pipelining, back-pressure stops, and peek_get_run / peek_set_run.
// TODO 1075.
#include "rpc/redis_parser.h"

#include <cstddef>
#include <cstdint>
#include <exception>
#include <string>
#include <string_view>

namespace barch {
bool get_cgroup_memory_control() { return false; }
uint64_t get_cgroup_memory_headroom() { return 0; }
std::string get_cgroup_memory_path() { return {}; }
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 2) return 0;

    // First byte picks the chunking pattern so the same bytes get split across
    // different read boundaries.
    const uint8_t mode = data[0];
    const char* wire = reinterpret_cast<const char*>(data + 1);
    const size_t wire_len = size - 1;

    redis::redis_parser parser;
    size_t at = 0;
    size_t step = 0;
    try {
        while (at < wire_len) {
            size_t chunk = 0;
            switch (mode & 3u) {
                case 0: chunk = 1; break;
                case 1: chunk = 1 + ((mode >> 2) & 0x1fu); break;
                case 2: chunk = 1 + ((static_cast<unsigned>(wire[at]) + step) % 64u); break;
                default: chunk = wire_len - at; break;
            }
            if (chunk > wire_len - at) chunk = wire_len - at;
            parser.add_data(wire + at, chunk);
            at += chunk;
            ++step;

            // Exercise the fast-path peekers before draining.
            if (parser.has_get_start()) {
                std::string_view keys[4];
                size_t ends[4];
                size_t n = parser.peek_get_run(keys, ends, 4);
                if (n > 0 && (mode & 4u)) {
                    parser.consume_get_run(ends[n - 1], n);
                }
            }
            {
                std::string_view set_keys[4];
                (void)parser.peek_set_run(set_keys, 4);
            }

            // Drain completed requests; occasionally stop early (back-pressure).
            size_t drained = 0;
            while (parser.remaining() > 0) {
                const auto& req = parser.read_new_request();
                if (req.empty()) break;
                ++drained;
                if ((mode & 8u) && drained >= 2 && at < wire_len) break;
                if (drained > 1024) break;
            }
        }
        // Final drain.
        for (size_t i = 0; i < 1024 && parser.remaining() > 0; ++i) {
            const auto& req = parser.read_new_request();
            if (req.empty()) break;
        }
        (void)parser.mid_request();
        (void)parser.get_max_buffer_size();
    } catch (const std::exception&) {
        // Malformed RESP is expected to throw protocol errors.
    }
    return 0;
}
