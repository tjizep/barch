// Fuzz target for what a Raft entry holds (src/cluster/entry_words.cpp and
// src/tx_words.cpp): a batch's or a command's strings, a split's hand-off, the
// batches a snapshot keeps, and a transaction's reads. The first byte picks one.
// What a reader takes has to read back the same once it's written again.
// TODO 1153.
#include "cluster/entry_words.h"
#include "tx_session.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <vector>

// sastam.cpp's cgroup limits come from the configuration, which isn't linked
namespace barch {
bool get_cgroup_memory_control() { return false; }
uint64_t get_cgroup_memory_headroom() { return 0; }
std::string get_cgroup_memory_path() { return {}; }
} // namespace barch

using namespace barch::cluster;

namespace {
void need(bool ok) {
    if (!ok) std::abort();
}

void strings(const uint8_t* p, size_t n) {
    std::vector<std::string> words;
    std::string why;
    if (!read_strings(p, n, words, why)) {
        need(!why.empty());
        return;
    }
    // the 9 byte head is its reader's business
    std::string again((const char*) p, 9);
    uint8_t count[4];
    put_u32(count, (uint32_t) words.size());
    again.append((const char*) count, 4);
    for (const auto& w : words) put_str(again, w);
    need(again == std::string((const char*) p, n));
}

void handoff(const std::string& line) {
    handoff_words h;
    if (!parse_handoff(line, h)) return;
    // the shards [m, b) leave a group, which keeps at least one, for a new group
    // that has voters. The cluster's own group is 0
    need(h.m > 0 && h.m < h.b && h.h > 0 && !h.ids.empty());
    std::string ids;
    for (const auto i : h.ids) ids += (ids.empty() ? "" : ",") + std::to_string(i);
    handoff_words again;
    need(parse_handoff("handoff " + h.space + " " + std::to_string(h.m) + " " + std::to_string(h.b) + " "
                       + std::to_string(h.h) + " " + h.label + " " + ids, again));
    need(again.space == h.space && again.m == h.m && again.b == h.b && again.h == h.h
         && again.label == h.label && again.ids == h.ids);
}

void batches(const std::string& bytes) {
    std::vector<stored_batch> got, again;
    std::string why, out;
    if (!read_batches(bytes, got, why)) need(!why.empty());
    for (const auto& b : got) {
        put_batch(out, b);
        const auto t = read_tx_state(b.groups, b.words.size());
        need(t.records <= b.words.size());
    }
    need(read_batches(out, again, why) && again.size() == got.size());
    for (size_t i = 0; i < got.size(); ++i)
        need(again[i].id == got[i].id && again[i].index == got[i].index && again[i].open == got[i].open
             && again[i].groups == got[i].groups && again[i].closed_ms == got[i].closed_ms
             && again[i].words == got[i].words);
}

void groups(const std::string& csv) {
    // a number that doesn't fit isn't another group's
    const auto got = group_list(csv);
    std::string again;
    for (const auto g : got) again += (again.empty() ? "" : ",") + std::to_string(g);
    need(group_list(again) == got);
    if (got.size() == 1 && csv.find_first_not_of("0123456789") == std::string::npos) {
        const auto digits = csv.find_first_not_of('0');
        need(std::to_string(got[0]) == (digits == std::string::npos ? "0" : csv.substr(digits)));
    }
}

void read_word(const std::string& word) {
    uint32_t shard = 0;
    uint64_t hash = 0;
    std::string space, key, lo, hi;
    if (!barch::tx_read_from(word, shard, space, key, hash)) return;
    need(barch::tx_read_word(shard, space, key, hash) == word);
    if (barch::tx_range_from(key, lo, hi))
        need(barch::tx_range_key({lo.data(), lo.size()}, {hi.data(), hi.size()}) == key);
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 1 || size > (1u << 20)) return 0;
    const std::string rest((const char*) data + 1, size - 1);
    switch (data[0] % 5) {
        case 0: strings(data + 1, size - 1); break;
        case 1: handoff(rest); break;
        case 2: batches(rest); break;
        case 3: groups(rest); break;
        default: read_word(rest); break;
    }
    return 0;
}
