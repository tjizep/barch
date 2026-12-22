// Fuzz target for a Raft group's file as a node starting up reads it
// (src/cluster/group_store.cpp). The first byte picks the raw bytes as the file, or
// records made from the input with the right length and checksum, which a random
// change would never get past. The store has to open it or say it can't, answer the
// same after it's opened again, and still take an entry.
// TODO 1153.
#include "aof_record.h"
#include "cluster/group_store.h"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <fcntl.h>
#include <memory>
#include <string>
#include <unistd.h>

using barch::cluster::group_store;

namespace {
void need(bool ok) {
    if (!ok) std::abort();
}

std::string g_path;

const std::string& temp_path() {
    if (g_path.empty()) {
        const char* dir = ::access("/dev/shm", W_OK) == 0 ? "/dev/shm" : "/tmp";
        g_path = std::string(dir) + "/barch-fuzz-gf-" + std::to_string(::getpid()) + ".raft";
        std::atexit([] { ::unlink(g_path.c_str()); });
    }
    return g_path;
}

void put_u32(std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i) out.push_back((char) ((v >> (8 * i)) & 0xff));
}

/** type, a 2 byte length, that much payload, and again */
std::string records(const uint8_t* p, size_t n) {
    std::string out = "braftg01";
    size_t at = 0;
    while (n - at >= 3) {
        const std::string type(1, (char) (p[at] % 16));
        size_t len = p[at + 1] | (size_t) p[at + 2] << 8;
        at += 3;
        if (len > n - at) len = n - at;
        const std::string body = type + std::string((const char*) p + at, len);
        at += len;
        put_u32(out, (uint32_t) body.size());
        out += body;
        put_u32(out, barch::aof::crc32c((const uint8_t*) body.data(), body.size()));
    }
    out.append((const char*) p + at, n - at);     // a torn tail
    return out;
}

bool write_file(const std::string& bytes) {
    const int fd = ::open(temp_path().c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (fd < 0) return false;
    const bool ok = ::write(fd, bytes.data(), bytes.size()) == (ssize_t) bytes.size();
    ::close(fd);
    return ok;
}

/** NuRaft's own records are its to refuse, by throwing */
template <typename F>
void may_throw(F&& f) {
    try {
        f();
    } catch (const std::exception&) {
    }
}

/** all the store says of its log and what's beside it, as text */
std::string said(group_store& s) {
    const auto start = s.start_index(), next = s.next_slot();
    need(start >= 1 && next >= start);
    std::string out = std::to_string(start) + " " + std::to_string(next);
    const auto all = s.log_entries(start, next);
    need(all && all->size() == next - start);
    for (const auto& e : *all)
        out += " " + std::to_string(e->get_term()) + "/" + std::to_string((int) e->get_val_type()) + "/"
               + std::string((const char*) e->get_buf().data_begin(), e->get_buf().size());
    need(next == start || s.term_at(next - 1) == s.last_entry()->get_term());
    int32_t id = 0;
    uint64_t a = 0, b = 0;
    std::string text;
    if (s.self(id, text)) out += " self " + std::to_string(id) + text;
    if (s.range(a, b)) out += " range " + std::to_string(a) + "-" + std::to_string(b);
    if (s.space(text, a)) out += " space " + text + std::to_string(a);
    out += " handoff " + s.pending_handoff() + " xstate " + s.xstate();
    may_throw([&] { if (auto c = s.load_config()) out += " config " + std::to_string(c->get_log_idx()); });
    may_throw([&] { if (auto v = s.read_state()) out += " term " + std::to_string(v->get_term()); });
    may_throw([&] { if (auto p = s.last_snapshot()) out += " snapshot " + std::to_string(p->get_last_log_idx()); });
    return out;
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 1 || size > 65536) return 0;
    if (!write_file(data[0] & 1 ? records(data + 1, size - 1) : std::string((const char*) data + 1, size - 1)))
        return 0;
    std::string first;
    try {
        group_store s(temp_path());
        first = said(s);
    } catch (const std::exception&) {
        return 0;       // not a group's file
    }
    // it opened once, so it opens again, and says the same
    nuraft::ulong at = 0;
    {
        group_store s(temp_path());
        need(said(s) == first);
        // the last index the store reads back: no log gets there, and one more wouldn't be read
        if (s.next_slot() >= 1ull << 62) return 0;
        auto b = nuraft::buffer::alloc(3);
        b->put_raw((const nuraft::byte*) "new", 3);
        auto e = nuraft::cs_new<nuraft::log_entry>(7, b);
        at = s.next_slot();
        need(s.append(e) == at);
        s.end_of_append_batch(at, 1);
    }
    group_store s(temp_path());
    need(s.next_slot() == at + 1 && s.term_at(at) == 7);
    need(s.compact(at) && s.start_index() == at + 1);
    return 0;
}
