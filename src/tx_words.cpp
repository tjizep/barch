//
// A transaction's reads as words of a prepare entry, and back - TODO 694, 701.
// On their own so test/fuzz/fuzz_raft_entry.cpp can run them - TODO 1153.
//
#include "tx_session.h"

namespace barch {
    namespace {
        void put_word(std::string& out, uint32_t v) {
            for (int i = 0; i < 4; ++i) out.push_back((char) ((v >> (8 * i)) & 0xff));
        }
        bool get_word(const std::string& in, size_t& at, uint32_t& v) {
            if (in.size() - at < 4) return false;
            v = 0;
            for (int i = 3; i >= 0; --i) v = (v << 8) | (uint8_t) in[at + (size_t) i];
            at += 4;
            return true;
        }
    }

    std::string tx_range_key(art::value_type lo, art::value_type hi) {
        std::string out;
        put_word(out, (uint32_t) lo.size);
        out.append(lo.chars(), lo.size);
        out.append(hi.chars(), hi.size);
        return out;
    }

    bool tx_range_from(const std::string& packed, std::string& lo, std::string& hi) {
        size_t at = 0;
        uint32_t n = 0;
        if (!get_word(packed, at, n) || packed.size() - at < n)
            return false;
        lo.assign(packed, at, n);
        hi.assign(packed, at + n, std::string::npos);
        return true;
    }

    std::string tx_read_word(uint32_t shard, const std::string& space, const std::string& key, uint64_t hash) {
        std::string out;
        put_word(out, shard);
        put_word(out, (uint32_t) space.size());
        out += space;
        put_word(out, (uint32_t) key.size());
        out += key;
        put_word(out, (uint32_t) (hash & 0xffffffffu));
        put_word(out, (uint32_t) (hash >> 32));
        return out;
    }

    bool tx_read_from(const std::string& word, uint32_t& shard, std::string& space, std::string& key,
                      uint64_t& hash) {
        size_t at = 0;
        uint32_t n = 0, lo = 0, hi = 0;
        if (!get_word(word, at, shard) || !get_word(word, at, n) || word.size() - at < n)
            return false;
        space.assign(word, at, n);
        at += n;
        if (!get_word(word, at, n) || word.size() - at < n)
            return false;
        key.assign(word, at, n);
        at += n;
        if (!get_word(word, at, lo) || !get_word(word, at, hi) || at != word.size())
            return false;
        hash = ((uint64_t) hi << 32) | lo;
        return true;
    }
}
