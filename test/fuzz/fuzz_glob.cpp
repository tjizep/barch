// Differential fuzz target for the glob matcher (src/glob.cpp).
// Compares the optimised path (glob::stringmatchlen) against the untouched
// Redis reference implementation (glob::stringmatchlen_impl) on every input.
// TODO 1075.
#include "value_type.h"
#define private public
#include "glob.h"
#undef private

#include <cstddef>
#include <cstdint>
#include <cstdlib>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 2) return 0;
    // Cap length so pathological backtracking patterns don't stall fuzzing.
    if (size > 256) size = 256;

    const int nocase = (data[0] & 1u) ? 1 : 0;
    const size_t body = size - 2;
    const size_t pat_len = body ? (data[1] % (body + 1)) : 0;
    const size_t str_len = body - pat_len;

    const char* pat = reinterpret_cast<const char*>(data + 2);
    const char* str = pat + pat_len;

    int skip = 0;
    int ref = glob::stringmatchlen_impl(pat, static_cast<int>(pat_len),
                                        str, static_cast<int>(str_len),
                                        nocase, &skip, 0);
    int opt = glob::stringmatchlen(art::value_type(pat, pat_len),
                                   art::value_type(str, str_len),
                                   nocase);
    if (ref != opt) {
        std::abort();
    }
    return 0;
}
