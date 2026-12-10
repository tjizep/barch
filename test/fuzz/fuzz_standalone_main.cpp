// Standalone runner for LLVMFuzzerTestOneInput targets when built without
// Clang's libFuzzer (for example GCC + ASan/UBSan or ctest corpus replay).
//
// Usage:
//   fuzz_target [file_or_dir ...]
//   fuzz_target --fuzz-iters=10000 [--seed=1] [seed_dir ...]
//
// TODO 1075.
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <random>
#include <string>
#include <vector>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size);

namespace {
namespace fs = std::filesystem;

bool read_file(const fs::path& p, std::vector<uint8_t>& out) {
    std::ifstream f(p, std::ios::binary | std::ios::ate);
    if (!f) return false;
    auto sz = f.tellg();
    if (sz < 0) return false;
    out.resize(static_cast<size_t>(sz));
    f.seekg(0);
    if (!out.empty()) {
        f.read(reinterpret_cast<char*>(out.data()), sz);
    }
    return true;
}

void collect_inputs(const fs::path& p, std::vector<std::vector<uint8_t>>& corpus) {
    std::error_code ec;
    if (fs::is_directory(p, ec)) {
        for (const auto& entry : fs::recursive_directory_iterator(p, ec)) {
            if (entry.is_regular_file(ec)) {
                std::vector<uint8_t> buf;
                if (read_file(entry.path(), buf)) corpus.push_back(std::move(buf));
            }
        }
    } else if (fs::is_regular_file(p, ec)) {
        std::vector<uint8_t> buf;
        if (read_file(p, buf)) corpus.push_back(std::move(buf));
    }
}

void mutate(std::vector<uint8_t>& buf, std::mt19937_64& rng) {
    static const char* const tokens[] = {
        "\r\n", "*0\r\n", "*-1\r\n", "*2\r\n$3\r\nGET\r\n$1\r\na\r\n",
        "$0\r\n\r\n", "$-1\r\n", "+OK\r\n", "-ERR\r\n", ":0\r\n", ":-1\r\n",
        "%1\r\n", "~1\r\n", "_", "#t\r\n", ",inf\r\n",
        "*", "?", "\\", "[", "]", "[^a-z]", "\\*",
    };
    const int ops = 1 + static_cast<int>(rng() % 4);
    for (int op = 0; op < ops; ++op) {
        const uint64_t kind = rng() % 6;
        if (buf.empty() || kind == 0) {
            // insert a token or random bytes
            if (rng() % 2 == 0) {
                const char* tok = tokens[rng() % (sizeof(tokens) / sizeof(tokens[0]))];
                size_t len = std::strlen(tok);
                size_t pos = buf.empty() ? 0 : (rng() % (buf.size() + 1));
                buf.insert(buf.begin() + pos, tok, tok + len);
            } else {
                size_t len = 1 + (rng() % 32);
                size_t pos = buf.empty() ? 0 : (rng() % (buf.size() + 1));
                buf.insert(buf.begin() + pos, len, 0);
                for (size_t i = 0; i < len; ++i) buf[pos + i] = static_cast<uint8_t>(rng());
            }
        } else if (kind == 1) {
            // flip a bit
            size_t pos = rng() % buf.size();
            buf[pos] ^= static_cast<uint8_t>(1u << (rng() % 8));
        } else if (kind == 2) {
            // overwrite a byte with an edge value
            static const uint8_t edges[] = {0, 1, 0x7f, 0x80, 0xff, '\r', '\n', '$', '*', '-', '0', '9'};
            buf[rng() % buf.size()] = edges[rng() % sizeof(edges)];
        } else if (kind == 3 && buf.size() > 1) {
            // delete a slice
            size_t pos = rng() % buf.size();
            size_t len = 1 + (rng() % std::min<size_t>(16, buf.size() - pos));
            buf.erase(buf.begin() + pos, buf.begin() + pos + len);
        } else if (kind == 4) {
            // duplicate a slice
            size_t pos = rng() % buf.size();
            size_t len = 1 + (rng() % std::min<size_t>(16, buf.size() - pos));
            if (buf.size() + len <= 4096) {
                std::vector<uint8_t> slice(buf.begin() + pos, buf.begin() + pos + len);
                size_t dst = rng() % (buf.size() + 1);
                buf.insert(buf.begin() + dst, slice.begin(), slice.end());
            }
        } else {
            // truncate
            buf.resize(rng() % buf.size());
        }
        if (buf.size() > 4096) buf.resize(4096);
    }
}
} // namespace

int main(int argc, char** argv) {
    uint64_t fuzz_iters = 0;
    uint64_t seed = 1;
    std::vector<fs::path> paths;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg.rfind("--fuzz-iters=", 0) == 0) {
            fuzz_iters = std::strtoull(arg.c_str() + 13, nullptr, 10);
        } else if (arg.rfind("--seed=", 0) == 0) {
            seed = std::strtoull(arg.c_str() + 7, nullptr, 10);
        } else {
            paths.emplace_back(arg);
        }
    }

    std::vector<std::vector<uint8_t>> corpus;
    for (const auto& p : paths) collect_inputs(p, corpus);

    // Always run empty input and any loaded corpus files first.
    LLVMFuzzerTestOneInput(nullptr, 0);
    for (const auto& buf : corpus) {
        LLVMFuzzerTestOneInput(buf.empty() ? nullptr : buf.data(), buf.size());
    }

    if (fuzz_iters == 0 && corpus.empty()) {
        fuzz_iters = 5000;
    }

    if (fuzz_iters > 0) {
        std::mt19937_64 rng(seed);
        if (corpus.empty()) {
            corpus.push_back({});
            corpus.push_back({'*', '2', '\r', '\n', '$', '3', '\r', '\n', 'G', 'E', 'T', '\r', '\n', '$', '1', '\r', '\n', 'k', '\r', '\n'});
        }
        std::vector<uint8_t> cur;
        for (uint64_t i = 0; i < fuzz_iters; ++i) {
            cur = corpus[rng() % corpus.size()];
            mutate(cur, rng);
            LLVMFuzzerTestOneInput(cur.empty() ? nullptr : cur.data(), cur.size());
            if (corpus.size() < 256 && (rng() % 64) == 0) {
                corpus.push_back(cur);
            }
        }
        std::printf("fuzz_standalone: %llu iterations clean (seed=%llu)\n",
                    static_cast<unsigned long long>(fuzz_iters),
                    static_cast<unsigned long long>(seed));
    } else {
        std::printf("fuzz_standalone: replayed %zu inputs clean\n", corpus.size());
    }
    return 0;
}
