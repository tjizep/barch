//
// Endianness check helpers for binary RPC and Raft cluster links - TODO 1274.
//
#ifndef BARCH_ENDIAN_CHECK_H
#define BARCH_ENDIAN_CHECK_H

#include <cstdint>
#include <cstdlib>
#include <string_view>

namespace barch {

    // 'L' (0x4c) for little-endian, 'B' (0x42) for big-endian.
    inline uint8_t native_endian_byte() {
        const uint16_t one = 1;
        return *(const uint8_t*) &one == 1 ? (uint8_t) 'L' : (uint8_t) 'B';
    }

    // Wire marker for this process. BARCH_TEST_ENDIAN ("le" or "be") overrides it
    // so tests on one host can exercise cross-endian rejection.
    inline uint8_t wire_endian_byte() {
        static const uint8_t tag = []() -> uint8_t {
            if (const char* v = std::getenv("BARCH_TEST_ENDIAN"); v && *v) {
                const std::string_view sv(v);
                if (sv == "be" || sv == "B")
                    return (uint8_t) 'B';
                if (sv == "le" || sv == "L")
                    return (uint8_t) 'L';
            }
            return native_endian_byte();
        }();
        return tag;
    }

    inline bool is_valid_endian_byte(uint8_t tag) {
        return tag == (uint8_t) 'L' || tag == (uint8_t) 'B';
    }

    inline const char* endian_name(uint8_t tag) {
        if (tag == (uint8_t) 'L') return "little-endian";
        if (tag == (uint8_t) 'B') return "big-endian";
        return "unknown-endian";
    }

    inline const char* endian_short(uint8_t tag) {
        if (tag == (uint8_t) 'L') return "le";
        if (tag == (uint8_t) 'B') return "be";
        return "unknown";
    }

    // Extract 'L' / 'B' from a layout tag ("le-..." / "be-...") or token ("le"/"be").
    // Returns 0 when the tag carries no endian prefix (e.g. a synthetic BARCH_TEST_LAYOUT).
    inline uint8_t layout_endian(std::string_view tag) {
        if (tag == "le" || tag.rfind("le-", 0) == 0)
            return (uint8_t) 'L';
        if (tag == "be" || tag.rfind("be-", 0) == 0)
            return (uint8_t) 'B';
        return 0;
    }

}

#endif //BARCH_ENDIAN_CHECK_H
