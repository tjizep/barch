//
// Created by teejip on 7/15/25.
//

#include "redis_parser.h"

#include <thread>
#include "sastam.h"
#include "statistics.h"
#include "asio/buffer.hpp"
#include <cstdint>
#include <limits>
namespace redis {
    enum {
        state_start = 0,
        state_array_size,
        state_bstr_size,
        state_bstr,
        state_crlf,
        state_end,
        state_error,
        state_max
    };
    // RESP array and bulk lengths are small integers. fast_float is for
    // real numbers; a digit loop is enough here and showed up at ~2% self
    static bool parse_resp_int32(std::string_view v, int32_t& out) {
        if (v.empty()) return false;
        const char* p = v.data();
        const char* e = p + v.size();
        bool neg = false;
        if (*p == '-') {
            neg = true;
            ++p;
            if (p == e) return false;
        }
        uint32_t acc = 0;
        for (; p != e; ++p) {
            unsigned d = (unsigned char)*p - '0';
            if (d > 9) return false;
            if (acc > (uint32_t)std::numeric_limits<int32_t>::max() / 10)
                return false;
            acc = acc * 10 + d;
        }
        if (neg) {
            if (acc > (uint32_t)std::numeric_limits<int32_t>::max() + 1)
                return false;
            out = acc == (uint32_t)std::numeric_limits<int32_t>::max() + 1
                      ? std::numeric_limits<int32_t>::min()
                      : -(int32_t)acc;
        } else {
            if (acc > (uint32_t)std::numeric_limits<int32_t>::max())
                return false;
            out = (int32_t)acc;
        }
        return true;
    }
    /**
     * If there is a valid (CRLF terminated) item in buffer,
     * populate 'item' with it and return true.
     *
     * Returns false otherwise.
    */
    bool redis_parser::buffer_get_valid_item(art::value_type &item, ptrdiff_t hint) {
        if (buffer_size - buffer_start < 2) {
            item.size = buffer_size - buffer_start;
            return false;
        }
        ptrdiff_t rem = (ptrdiff_t)(buffer_size - buffer_start);
        if (hint >= 0) {
            // payload length, including 0 for `$0\r\n\r\n`. wait for the
            // terminator at that offset; an earlier CRLF is data.
            if (hint + 1 >= rem) {
                item.size = rem;
                return false;
            }
            if (item.bytes[hint] == '\r' &&
                item.bytes[hint + 1] == '\n') {
                item.size = hint + 2;
                buffer_start += hint + 2;
                ++parameters_processed;
                return true;
            }
            throw_exception<std::domain_error>("Bulk string not terminated by CRLF");
        } else if (rem >= 4) {
            // *2\r\n, $3\r\n, $16\r\n: CRLF sits in the first few bytes.
            ptrdiff_t maxc = rem < 14 ? rem - 1 : 13;
            for (ptrdiff_t i = 2; i < maxc; ++i) {
                if (item.bytes[i] == '\r' && item.bytes[i + 1] == '\n') {
                    item.size = i + 2;
                    buffer_start += i + 2;
                    ++parameters_processed;
                    return true;
                }
            }
        }
        item.size = (size_t) rem;

        // '\r' must have room for a following '\n' inside [0, rem). TODO 1075.
        for (ptrdiff_t pos = 0; pos + 1 < rem; ) {
            const auto* d = (const uint8_t*) memchr(item.bytes + pos, '\r', (size_t)(rem - 1 - pos));
            if (d == nullptr) break;
            pos = d - item.bytes;
            if (item.bytes[pos + 1] == '\n') {
                item.size = pos + 2;
                buffer_start += pos + 2;
                ++parameters_processed;
                return true;
            }
            ++pos;
        }

        return false;
    }

    void redis_parser::add_data(const char * data, size_t len) {
        // only drop a consumed buffer between requests. a partial parse
        // holds offsets into full_buffer, so clearing here used to make
        // params[0] a slice of the next packet
        if (state == state_start && item_nr == 0 && buffer_start >= buffer_size) {
            buffer_start = 0;
            full_buffer.clear();
            buffer_size = 0;
        } else {
            /*
             * Part of the next request is already in. The clear above never
             * happens then, so a client pipelining without pause, whose reads
             * mostly end mid-request, grew this by every byte it ever sent - TODO
             * 490. The consumed front can go. Only once it's at least half, so the
             * copy is never more than what was consumed.
             *
             * Part way into a request, only what came before it can go - TODO
             * 1024. Its items so far are offsets, so they move with it. A read
             * that always ends at the same place in a request, as io_uring's
             * fixed size reads do with requests of one size, never ends between
             * requests, and this grew by every byte sent.
             */
            const bool between = state == state_start && item_nr == 0;
            const size_t front = between ? buffer_start : request_at;
            if (front > 0 && front <= buffer_start && front >= buffer_size - front) {
                full_buffer.erase(0, front);
                buffer_size -= front;
                buffer_start -= front;
                request_at = 0;
                if (!between) {
                    for (int i = 0; i < item_nr && (size_t) i < spans.size(); ++i) {
                        if (spans[(size_t) i].first != UINT32_MAX)
                            spans[(size_t) i].first -= (uint32_t) front;
                    }
                }
            }
        }
        full_buffer.append(data, len);
        buffer_size += len;
        max_buffer_size = std::max(buffer_size,max_buffer_size);
    }
    size_t redis_parser::remaining() const {
        return std::max(buffer_size, buffer_start) - buffer_start; //buffer.size();
    }
    std::string_view redis_parser::read_next_item() {
        auto item = art::value_type{full_buffer.data() + buffer_start, 0};
        if(!buffer_get_valid_item(item)) {
            if (item.size > redis_max_item_len) {
                throw_exception<std::domain_error>("item exceeds maximum length");
            }
            return std::string_view{};
        }
        return std::string_view{item.chars(),item.size};
    }
    std::string_view redis_parser::read_next_item(ptrdiff_t hint) {
        auto item = art::value_type{full_buffer.data() + buffer_start, 0};
        if(!buffer_get_valid_item(item, hint)) {
            if (item.size > redis_max_item_len) {
                throw_exception<std::domain_error>("item exceeds maximum length");
            }
            return std::string_view{};
        }
        return std::string_view{item.chars(),item.size};
    }

    /**
     * size_item must look like:
     * "*<number-of-elements>\r\n"
    */
    bool redis_parser::validate_array_size(const std::string_view& size_item) {

        int len = size_item.length();
        // Must be atleast 4 characters
        if (len < 4) {
            return false;
        }
        // Must begin with *
        if (size_item[0] != '*') {
            return false;
        }
        // Must end with \r\n
        if (size_item[len-1] != '\n' || size_item[len-2] != '\r') {
            return false;
        }
        // Rest should be a number

        // valid
        return true;
    }

    /**
     * size_item must look like:
     * $<length>\r\n
    */
    bool redis_parser::validate_bstr_size(const std::string_view& size_item) {

        size_t len = size_item.length();
        // Must be atleast 4 characters
        if (len < 4) {
            return false;
        }
        // Must begin with $
        if (size_item[0] != '$') {
            return false;
        }
        // Must end with \r\n
        if (size_item[len-1] != '\n' || size_item[len-2] != '\r') {
            return false;
        }
        // Rest should be a number - is checked by conversion
        // valid
        return true;
    }

    /**
     * Returns true is bstr is terminated with CRLF
    */
    bool redis_parser::validate_crlf(const std::string_view& bstr) {

        size_t len = bstr.length();
        if (len < 2) {
            return false;
        }
        return bstr[len-2] == '\r' && bstr[len-1] == '\n';

    }

    size_t redis_parser::get_max_buffer_size() const {
        return max_buffer_size;
    }

    /**
     * A request that is all in the buffer, in one pass - TODO 845. The state
     * machine below found each CRLF, checked the ends, then read the digits
     * again, one item per turn of the loop. This reads `*n`, then each `$len`
     * and its bytes, the way it goes by.
     *
     * Anything partial or malformed returns false with nothing changed, and the
     * state machine takes it from the start, so its errors are the ones sent.
     */
    bool redis_parser::read_whole_request() {
        char* b = full_buffer.data();
        size_t p = buffer_start;
        const size_t e = buffer_size;
        // the empty lines the state machine skips - TODO 589
        while (e - p >= 2 && b[p] == '\r' && b[p + 1] == '\n') p += 2;
        // digits then CRLF. past 9 digits the state machine checks the range
        auto num = [&](int32_t& out) -> bool {
            uint32_t acc = 0;
            const size_t s = p;
            while (p < e && (unsigned) (b[p] - '0') <= 9) {
                acc = acc * 10 + (unsigned) (b[p] - '0');
                if (++p - s > 9) return false;
            }
            if (p == s || p + 1 >= e || b[p] != '\r' || b[p + 1] != '\n') return false;
            p += 2;
            out = (int32_t) acc;
            return true;
        };
        if (p >= e || b[p] != '*') return false;
        ++p;
        int32_t n = 0;
        // Every bulk string takes at least 6 bytes ($0\r\n\r\n), so a whole
        // request cannot hold more than (e - p) / 6 elements - TODO 1079.
        if (!num(n) || n <= 0 || n > redis_max_array_len || (size_t) n > (e - p) / 6) return false;
        req.resize((size_t) n);
        for (int32_t i = 0; i < n; ++i) {
            if (p >= e || b[p] != '$') return false;
            ++p;
            int32_t len = 0;
            if (!num(len) || len > redis_max_item_len) return false;
            if ((size_t) len + 2 > e - p) return false;
            if (b[p + len] != '\r' || b[p + len + 1] != '\n') return false;
            req[(size_t) i] = std::string_view{b + p, (size_t) len};
            p += (size_t) len + 2;
        }
        // only once it is whole: the state machine checks the CR these overwrite
        for (auto& r : req) *(char*) (r.data() + r.size()) = 0x00;
        buffer_start = p;
        parameters_processed += 1 + 2 * (size_t) n;
        ++messages_processed;
        return true;
    }

    /**
     * keys of a run of requests `name key [one more]`. name is 3 lowercase letters.
     * template arguments, so each caller's loop compares against constants
     */
    template<char n0, char n1, char n2, int argc>
    size_t redis_parser::peek_run(std::string_view* keys, size_t* ends, size_t most) const {
        // part way into a request, buffer_start is not where one begins
        if (state != state_start) return 0;
        const char* b = full_buffer.data();
        size_t p = buffer_start;
        const size_t e = buffer_size;
        // the same reading as read_whole_request, without the writes
        auto num = [&](int32_t& out) -> bool {
            uint32_t acc = 0;
            const size_t s = p;
            while (p < e && (unsigned) (b[p] - '0') <= 9) {
                acc = acc * 10 + (unsigned) (b[p] - '0');
                if (++p - s > 9) return false;
            }
            if (p == s || p + 1 >= e || b[p] != '\r' || b[p + 1] != '\n') return false;
            p += 2;
            out = (int32_t) acc;
            return true;
        };
        auto bulk = [&](std::string_view& out) -> bool {
            int32_t len = 0;
            if (p >= e || b[p] != '$') return false;
            ++p;
            if (!num(len) || (size_t) len + 2 > e - p) return false;
            if (b[p + len] != '\r' || b[p + len + 1] != '\n') return false;
            out = std::string_view{b + p, (size_t) len};
            p += (size_t) len + 2;
            return true;
        };
        size_t found = 0;
        while (found < most) {
            // the empty lines the state machine skips - TODO 589
            while (e - p >= 2 && b[p] == '\r' && b[p + 1] == '\n') p += 2;
            if (e - p < 4 || b[p] != '*' || b[p + 1] != char('0' + argc) || b[p + 2] != '\r' || b[p + 3] != '\n') break;
            p += 4;
            std::string_view c, k, v;
            if (!bulk(c) || !bulk(k) || (argc == 3 && !bulk(v))) break;
            if (c.size() != 3 || (c[0] | 0x20) != n0 || (c[1] | 0x20) != n1 || (c[2] | 0x20) != n2) break;
            keys[found] = k;
            if (ends) ends[found] = p;
            ++found;
        }
        return found;
    }

    size_t redis_parser::peek_get_run(std::string_view* keys, size_t most) const {
        return peek_run<'g', 'e', 't', 2>(keys, nullptr, most);
    }
    size_t redis_parser::peek_get_run(std::string_view* keys, size_t* ends, size_t most) const {
        return peek_run<'g', 'e', 't', 2>(keys, ends, most);
    }
    // plain SET key value only: one with options is left out
    size_t redis_parser::peek_set_run(std::string_view* keys, size_t most) const {
        return peek_run<'s', 'e', 't', 3>(keys, nullptr, most);
    }

    const std::vector<string_param_t>& redis_parser::read_new_request(){
        if (state == state_start && read_whole_request())
            return req;
        while (state != state_end) {
            // Assumes each RESP request is an array of bulk strings
            switch (state) {
                case state_start: {
                    /*
                     * An empty line between requests is skipped, the way redis skips
                     * an empty inline command. redis-cli --pipe sends one right before
                     * the ECHO it closes with, and the item scan below starts two bytes
                     * in, so the blank line was read as part of the next header and
                     * refused as "invalid array size" - TODO 589. A lone CR waits for
                     * its LF like any other partial item.
                     */
                    while (buffer_size - buffer_start >= 2 &&
                           full_buffer[buffer_start] == '\r' &&
                           full_buffer[buffer_start + 1] == '\n')
                        buffer_start += 2;
                    request_at = buffer_start;
                    arr_size_item = read_next_item();
                    if (arr_size_item.empty()) {
                        return empty;
                    }
                    if (!validate_array_size(arr_size_item)){
                        throw_exception<std::domain_error>("invalid array size");
                    }
                    auto sv = std::string_view{arr_size_item.data()+1, arr_size_item.length()-3};
                    int32_t n = 0;
                    if (!parse_resp_int32(sv, n) || n < 0 || n > redis_max_array_len) {
                        throw_exception<std::domain_error>("invalid array size");
                    }
                    if (n == 0) {
                        // empty multibulk request: skip so pipelined commands behind it still run
                        ++messages_processed;
                        continue;
                    }
                    size = n;
                    state = state_array_size;
                }
                    break;
                case state_array_size:
                    spans.clear();
                    state = state_bstr;
                    item_nr = 0;
                    break;
                case state_bstr: {
                    if (item_nr >= size) {
                        req.resize((size_t)size);
                        const char* base = full_buffer.data();
                        for (int i = 0; i < size; ++i) {
                            auto [off, len] = spans[(size_t)i];
                            req[(size_t)i] = std::string_view{base + off, len};
                        }
                        state = state_start;
                        size = 0;
                        item_nr = 0;
                        ++messages_processed;
                        return req;
                    }
                    // Read <size> bulk strings
                    // Read size of the bulk string
                    bstr_size_item = read_next_item();
                    if (bstr_size_item.empty()) {
                        return empty;
                    }
                    if (!validate_bstr_size(bstr_size_item)){
                        throw_exception<std::domain_error>("invalid bulk string size");
                    }

                    auto sv = std::string_view{bstr_size_item.data()+1, bstr_size_item.length()-3};
                    if (!parse_resp_int32(sv, bstr_size)) {
                        throw_exception<std::domain_error>("invalid array size");
                    }

                    if (bstr_size == -1) {
                        // a null bulk is not a value a command can be given. It
                        // used to be replaced with the literal text "NULL", which
                        // quietly addressed the key of that name; refuse it
                        // instead. See TODO 449.
                        throw_exception<std::domain_error>("null bulk string in a request");
                    }
                    if (bstr_size < -1) {
                        throw_exception<std::domain_error>("Bulk string size < -1");
                    }
                    if (bstr_size > redis_max_item_len) {
                        throw_exception<std::domain_error>("item exceeds maximum length");
                    }
                    state = state_bstr_size;
                }
                    break;
                case state_bstr_size: {
                    bstr_item = read_next_item(bstr_size);
                    if (bstr_item.empty()) {
                        return empty;
                    }
                    if (!validate_crlf(bstr_item)) {
                        throw_exception<std::domain_error>("Bulk string not terminated by CRLF");
                    }
                    std::string_view bstr = std::string_view{bstr_item.data(),bstr_item.length()-2};
                    if (bstr.length() != (size_t)bstr_size) {
                        throw_exception<std::domain_error>("Bulk string size does not match");
                    }
                    *(char*)(bstr.data()+bstr.size()) = 0x00;
                    auto off = (uint32_t)(bstr.data() - full_buffer.data());
                    spans.emplace_back(off, (uint32_t)bstr.length());
                    ++item_nr;

                    state = state_bstr;
                }
                    break;
                default:
                    throw_exception<std::domain_error>("Bulk string not terminated by CRLF");
            }
        }
        return empty;
    }
}
