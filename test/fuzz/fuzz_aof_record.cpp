// Fuzz target for the AOF record framing (src/aof_record.cpp).
// Exercises raw decode, valid-CRC32C decode (bypassing the checksum so the
// fuzzer reaches header and bounds validation), and encode/decode round trips.
// TODO 1075.
#include "aof_record.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <vector>

namespace {
void check_roundtrip(const barch::aof::record& rec) {
    std::vector<uint8_t> encoded;
    barch::aof::encode(rec, encoded);
    barch::aof::record again;
    auto rc = barch::aof::decode(encoded.data(), static_cast<uint32_t>(encoded.size()), again);
    if (rc != barch::aof::decoded::ok) std::abort();
    if (again.type != rec.type || again.sequence != rec.sequence
        || again.expiry_ms != rec.expiry_ms || again.options != rec.options
        || again.routing != rec.routing || again.shard != rec.shard
        || again.shard_count != rec.shard_count || again.tx != rec.tx
        || again.space != rec.space || again.key != rec.key
        || again.value != rec.value) {
        std::abort();
    }
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size > (1u << 20)) return 0;

    // 1. Raw bytes directly into decode.
    barch::aof::record out;
    if (barch::aof::decode(data, static_cast<uint32_t>(size), out) == barch::aof::decoded::ok) {
        check_roundtrip(out);
    }

    // 2. Patch the CRC32C field so the fuzzer exercises header/length checks
    //    without spending cycles guessing checksums.
    if (size >= 4) {
        std::vector<uint8_t> patched(data, data + size);
        uint32_t crc = barch::aof::crc32c(patched.data() + 4, patched.size() - 4);
        patched[0] = static_cast<uint8_t>(crc & 0xffu);
        patched[1] = static_cast<uint8_t>((crc >> 8) & 0xffu);
        patched[2] = static_cast<uint8_t>((crc >> 16) & 0xffu);
        patched[3] = static_cast<uint8_t>((crc >> 24) & 0xffu);

        barch::aof::record out2;
        if (barch::aof::decode(patched.data(), static_cast<uint32_t>(patched.size()), out2)
            == barch::aof::decoded::ok) {
            check_roundtrip(out2);
        }
    }
    return 0;
}
