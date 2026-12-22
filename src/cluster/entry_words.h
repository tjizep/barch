//
// Reading what a Raft entry, a control entry and a snapshot's batches hold - TODO 1153.
//
#ifndef BARCH_CLUSTER_ENTRY_WORDS_H
#define BARCH_CLUSTER_ENTRY_WORDS_H

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace barch::cluster {
    /*
     * These take bytes another member wrote, or this one's own file, and nothing
     * else of the server. test/fuzz/fuzz_raft_entry.cpp runs them alone.
     */

    /** little endian */
    void put_u32(uint8_t* p, uint32_t v);
    uint32_t get_u32(const uint8_t* p);

    /** a batch's or a command's strings: a u32 count after the 9 byte head, then each with its length */
    bool read_strings(const uint8_t* p, size_t n, std::vector<std::string>& out, std::string& why);

    /** "1,2,5" as numbers; the first is the transaction's home group - TODO 694 */
    std::vector<uint32_t> group_list(const std::string& csv);

    /** a split's hand-off: the shards [m, b) of `space` go to group `h`, labelled `label` - TODO 616 */
    struct handoff_words {
        std::string space;
        size_t m{0}, b{0};
        uint32_t h{0};
        std::string label;
        std::vector<int32_t> ids;       // the new group's voters
    };
    /** `handoff <space> <m> <b> <h> <label> <voter,...>`; false for anything else, with every number checked */
    bool parse_handoff(const std::string& line, handoff_words& out);

    /** a string after its length */
    void put_str(std::string& out, const std::string& v);
    bool get_str(const std::string& in, size_t& at, std::string& v);

    /** a batch across groups, or a transaction, as a snapshot keeps it - TODO 666, 693 */
    struct stored_batch {
        std::string id;
        uint64_t index{0};
        bool open{false};
        std::string groups;
        uint64_t closed_ms{0};
        std::vector<std::string> words; // the entry's strings, while it's open
    };
    void put_batch(std::string& out, const stored_batch& b);
    /** false with `why` when `bytes` ends badly; `out` then has the ones before that */
    bool read_batches(const std::string& bytes, std::vector<stored_batch>& out, std::string& why);

    /** what a transaction's `groups` field says */
    struct stored_tx {
        std::string state;
        std::vector<uint32_t> groups;
        std::string space;
        size_t records{0};              // how many of its words are records; the rest are reads
    };
    stored_tx read_tx_state(const std::string& field, size_t words);
}

#endif //BARCH_CLUSTER_ENTRY_WORDS_H
