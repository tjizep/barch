//
// Reading what a Raft entry, a control entry and a snapshot's batches hold - TODO 1153.
//
#include "entry_words.h"

#include <algorithm>
#include <charconv>
#include <sstream>
#include <stdexcept>

namespace barch::cluster {
    namespace {
        /** all of `s` as a T, or false: no sign on an unsigned, nothing after it, nothing too big */
        template <typename T>
        bool whole_number(const std::string& s, T& out) {
            const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
            return ec == std::errc{} && end == s.data() + s.size();
        }
    }

    void put_u32(uint8_t* p, uint32_t v) {
        for (int i = 0; i < 4; ++i) p[i] = (uint8_t) ((v >> (8 * i)) & 0xff);
    }
    uint32_t get_u32(const uint8_t* p) {
        uint32_t v = 0;
        for (int i = 3; i >= 0; --i) v = (v << 8) | p[i];
        return v;
    }

    bool read_strings(const uint8_t* p, size_t n, std::vector<std::string>& out, std::string& why) {
        if (n < 13) {
            why = "an entry too short for its count";
            return false;
        }
        const uint32_t count = get_u32(p + 9);
        size_t at = 13;
        for (uint32_t i = 0; i < count; ++i) {
            if (n - at < 4) {
                why = "an entry cut short";
                return false;
            }
            const uint32_t len = get_u32(p + at);
            if (n - at - 4 < len) {
                why = "an entry cut short";
                return false;
            }
            out.emplace_back((const char*) p + at + 4, len);
            at += 4 + (size_t) len;
        }
        if (at != n) {
            why = "an entry longer than its count";
            return false;
        }
        return true;
    }

    std::vector<uint32_t> group_list(const std::string& csv) {
        std::vector<uint32_t> out;
        std::istringstream in(csv);
        for (std::string n; std::getline(in, n, ',');) {
            uint32_t g = 0;
            if (whole_number(n, g))
                out.push_back(g);
        }
        return out;
    }

    bool parse_handoff(const std::string& line, handoff_words& out) {
        out = handoff_words{};
        std::istringstream in(line);
        std::string word, m, b, h, voters, extra;
        if (!(in >> word >> out.space >> m >> b >> h >> out.label >> voters) || (in >> extra) || word != "handoff")
            return false;
        // the old group keeps at least one shard, and group 0 is the cluster's own
        if (!whole_number(m, out.m) || !whole_number(b, out.b) || !whole_number(h, out.h)
            || out.m == 0 || out.m >= out.b || out.h == 0)
            return false;
        if (voters.empty() || voters.back() == ',')
            return false;
        std::istringstream vs(voters);
        for (std::string v; std::getline(vs, v, ',');) {
            // a voter left out is a group started with the wrong members - TODO 1153
            int32_t id = 0;
            if (!whole_number(v, id) || id <= 0)
                return false;
            out.ids.push_back(id);
        }
        return !out.ids.empty();
    }

    void put_str(std::string& out, const std::string& v) {
        uint8_t b[4];
        put_u32(b, (uint32_t) v.size());
        out.append((const char*) b, 4);
        out.append(v);
    }

    bool get_str(const std::string& in, size_t& at, std::string& v) {
        if (at > in.size() || in.size() - at < 4)
            return false;
        const uint32_t n = get_u32((const uint8_t*) in.data() + at);
        at += 4;
        if (in.size() - at < n)
            return false;
        v.assign(in, at, n);
        at += n;
        return true;
    }

    void put_batch(std::string& out, const stored_batch& b) {
        put_str(out, b.id);
        put_str(out, std::to_string(b.index));
        put_str(out, b.open ? "1" : "0");
        put_str(out, b.groups);
        put_str(out, std::to_string(b.closed_ms));
        put_str(out, std::to_string(b.words.size()));
        for (const auto& w : b.words)
            put_str(out, w);
    }

    bool read_batches(const std::string& bytes, std::vector<stored_batch>& out, std::string& why) {
        size_t at = 0;
        try {
            while (at < bytes.size()) {
                stored_batch b;
                std::string index, open, closed, count;
                if (!get_str(bytes, at, b.id) || !get_str(bytes, at, index) || !get_str(bytes, at, open)
                    || !get_str(bytes, at, b.groups) || !get_str(bytes, at, closed) || !get_str(bytes, at, count))
                    throw std::runtime_error("cut short");
                if (!whole_number(index, b.index) || (open != "0" && open != "1")
                    || !whole_number(closed, b.closed_ms))
                    throw std::runtime_error("bad batch field");
                b.open = open == "1";
                uint64_t count_n = 0;
                if (!whole_number(count, count_n))
                    throw std::runtime_error("bad batch count");
                for (uint64_t k = count_n; k > 0; --k) {
                    std::string w;
                    if (!get_str(bytes, at, w))
                        throw std::runtime_error("cut short");
                    b.words.push_back(std::move(w));
                }
                out.push_back(std::move(b));
            }
        } catch (const std::exception& e) {
            why = e.what();
            return false;
        }
        return true;
    }

    /*
     * STATE|groups|records|space since TODO 695, where `records` is how many of the
     * words are records and the rest are reads; STATE|groups|space from TODO 694,
     * all records; the state alone from TODO 693
     */
    stored_tx read_tx_state(const std::string& field, size_t words) {
        std::vector<std::string> parts;
        size_t at = 0;
        while (parts.size() < 3) {
            const auto bar = field.find('|', at);
            if (bar == std::string::npos)
                break;
            parts.push_back(field.substr(at, bar - at));
            at = bar + 1;
        }
        parts.push_back(field.substr(at));
        stored_tx t;
        t.state = parts[0];
        t.records = words;
        if (parts.size() >= 3)
            t.groups = group_list(parts[1]);
        if (parts.size() == 4) {
            try {
                t.records = std::min<size_t>(std::stoull(parts[2]), words);
            } catch (const std::exception&) {
            }
            t.space = parts[3];
        } else if (parts.size() == 3) {
            t.space = parts[2];
        }
        return t;
    }
}
