// Fuzz target for the Tape-compatible ring queue file (src/queue_file.cpp).
// Writes fuzz bytes to a RAM-backed temp file, opens it with queue_file, and
// exercises peek, size, for_each, and remove on malformed/truncated files.
// TODO 1075.
#include "queue_file.h"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <fcntl.h>
#include <string>
#include <unistd.h>
#include <vector>

namespace {
std::string g_path;

void cleanup_temp() {
    if (!g_path.empty()) {
        ::unlink(g_path.c_str());
    }
}

const std::string& temp_path() {
    if (!g_path.empty()) return g_path;
    const char* dir = (::access("/dev/shm", W_OK) == 0) ? "/dev/shm" : "/tmp";
    char buf[128];
    std::snprintf(buf, sizeof(buf), "%s/barch-fuzz-qf-%ld.bin", dir, static_cast<long>(::getpid()));
    g_path = buf;
    std::atexit(cleanup_temp);
    return g_path;
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size > 65536) return 0;

    const std::string& path = temp_path();
    int fd = ::open(path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (fd < 0) return 0;
    size_t off = 0;
    while (off < size) {
        ssize_t n = ::write(fd, data + off, size - off);
        if (n <= 0) break;
        off += static_cast<size_t>(n);
    }
    ::close(fd);

    try {
        barch::sync_policy nosync{barch::sync_when::never, 0};
        barch::queue_file qf(path, nosync);
        std::vector<uint8_t> elem;
        (void)qf.empty();
        (void)qf.size();
        if (qf.peek(elem)) {
            qf.remove();
        }
        size_t seen = 0;
        qf.for_each([&](const uint8_t*, uint32_t) -> bool {
            return ++seen < 64;
        });
    } catch (const std::exception&) {
        // Corrupt or truncated queue files are expected to throw.
    }
    return 0;
}
