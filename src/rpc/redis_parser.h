//
// Created by teejip on 7/15/25.
//

#ifndef REDIS_PARSER_H
#define REDIS_PARSER_H
#include <iostream>
#include <vector>
#include <string_view>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <type_traits>
#include "variable.h"
#include "ioutil.h"
#include "sastam.h"
#include "statistics.h"

namespace redis {
    // views into the recv buffer for the request being run. they are only
    // valid until the next add_data; MULTI and async copy them to strings
    typedef std::string_view string_param_t;
    enum {
        redis_max_item_len = 6400000,
        redis_max_array_len = 1048576
    };
    typedef std::function<size_t (char* buf,size_t bytes)> reader_t;
    static char CRLF[2] = {'\r','\n'};

    /**
     * Common base for RESP request parser errors - TODO 1285.
     * Inherits std::domain_error so existing catch sites and wire replies keep
     * working; counts each error by code and bumps exceptions_raised without
     * writing to barch::err.
     */
    class parse_error : public std::domain_error {
    public:
        const statistics::resp::parse_error_code code;
        parse_error(statistics::resp::parse_error_code c, const char* msg)
            : std::domain_error(msg), code(c) {
            ++statistics::exceptions_raised;
            if (static_cast<size_t>(c) < statistics::resp::err_count) {
                statistics::resp::parse_errors[static_cast<size_t>(c)]
                    .fetch_add(1, std::memory_order_relaxed);
            }
        }
    };

    template<statistics::resp::parse_error_code Code>
    class numbered_parse_error : public parse_error {
    public:
        explicit numbered_parse_error(const char* msg) : parse_error(Code, msg) {}
    };

    using invalid_array_size_error = numbered_parse_error<statistics::resp::err_invalid_array_size>;
    using invalid_bulk_size_error  = numbered_parse_error<statistics::resp::err_invalid_bulk_size>;
    using null_bulk_string_error   = numbered_parse_error<statistics::resp::err_null_bulk_string>;
    using negative_bulk_size_error = numbered_parse_error<statistics::resp::err_negative_bulk_size>;
    using item_too_long_error      = numbered_parse_error<statistics::resp::err_item_too_long>;
    using missing_crlf_error       = numbered_parse_error<statistics::resp::err_missing_crlf>;
    using bulk_size_mismatch_error = numbered_parse_error<statistics::resp::err_bulk_size_mismatch>;
    using invalid_state_error      = numbered_parse_error<statistics::resp::err_invalid_state>;

    class redis_parser {
    private:
        bool buffer_get_valid_item(art::value_type &item, ptrdiff_t hint = -1);
        std::string_view read_next_item();
        std::string_view read_next_item(ptrdiff_t hint) ;
        bool validate_array_size(const std::string_view& size_item);
        bool validate_bstr_size(const std::string_view& size_item);
        bool validate_crlf(const std::string_view& bstr);
        bool read_whole_request();
        std::vector<string_param_t> empty{};
    public:
        redis_parser() = default;
        void init(char cs){
            full_buffer=cs;
            buffer_size=1;
        };
        void add_data(const char * data, size_t len);
        [[nodiscard]] size_t remaining() const ;
        /** a request is part way in, or complete ones are still waiting - TODO 440 */
        [[nodiscard]] bool mid_request() const { return state != 0 || remaining() > 0; }
        const std::vector<string_param_t>& read_new_request();
        /**
         * the keys of the plain `GET key` requests at the front of the buffer, up
         * to `most`, stopping at the first request that is anything else or is not
         * all here. changes nothing: the views are into the raw bytes, are not
         * terminated, and last only until the next add_data. TODO 851
         */
        size_t peek_get_run(std::string_view* keys, size_t most) const;
        size_t peek_get_run(std::string_view* keys, size_t* ends, size_t most) const;
        void consume_get_run(size_t end_pos, size_t count) {
            buffer_start = end_pos;
            parameters_processed += 5 * count;
            messages_processed += count;
        }
        [[nodiscard]] bool has_get_start() const {
            return state == 0 && buffer_size - buffer_start >= 4
                   && full_buffer[buffer_start] == '*'
                   && full_buffer[buffer_start + 1] == '2'
                   && full_buffer[buffer_start + 2] == '\r'
                   && full_buffer[buffer_start + 3] == '\n';
        }
        size_t peek_set_run(std::string_view* keys, size_t most) const;
    private:
        template<char n0, char n1, char n2, int argc>
        size_t peek_run(std::string_view* keys, size_t* ends, size_t most) const;
    public:
        size_t get_max_buffer_size() const;
    private:
        int state = 0;
        int size = 0;
        std::vector<string_param_t> req{};
        // offsets into full_buffer so a realloc during a partial parse
        // does not dangle. UINT32_MAX is the static null bulk placeholder
        std::vector<std::pair<uint32_t, uint32_t>> spans{};
        int item_nr = 0;
        int32_t bstr_size = 0;
        size_t buffer_start = 0l;
        // where the request part way in starts, so add_data can drop what's before it
        size_t request_at = 0l;
        size_t buffer_size = 0l;
        size_t max_buffer_size = 0l;
        size_t parameters_processed = 0l;
        size_t messages_processed = 0l;
        std::string full_buffer{};
        std::string_view arr_size_item{};
        std::string_view bstr_item{};
        std::string_view bstr_size_item{};
    };

    inline bool is_bulk(const std::string& item) {
        if (item.empty()) { return false;}
        return item[0] == '$';
    }
    template<typename TS>
    inline void rwrite_u64(TS& io, uint64_t n) {
        char buf[24];
        auto r = std::to_chars(buf, buf + sizeof(buf), n);
        writep(io, buf, (size_t)(r.ptr - buf));
    }
    template<typename TS>
    inline void rwrite_bulk(TS& io, const char* data, size_t len) {
        if constexpr (std::is_same_v<TS, vector_stream>) {
            // one grow and one copy, not three writep - TODO 846
            char hdr[24];
            auto r = std::to_chars(hdr, hdr + sizeof(hdr), len);
            const size_t hl = (size_t) (r.ptr - hdr);
            char* o = io.claim(1 + hl + 2 + len + 2);
            *o++ = '$';
            memcpy(o, hdr, hl); o += hl;
            *o++ = '\r'; *o++ = '\n';
            if (len) memcpy(o, data, len);
            o += len;
            *o++ = '\r'; *o = '\n';
            return;
        }
        char hdr[32];
        hdr[0] = '$';
        auto r = std::to_chars(hdr + 1, hdr + 30, len);
        *r.ptr++ = '\r';
        *r.ptr++ = '\n';
        writep(io, hdr, (size_t)(r.ptr - hdr));
        if (len)
            writep(io, data, len);
        writep(io, CRLF);
    }
    template<typename TS>
    inline void rwrite(TS& io, const std::string& v) {
        if (is_bulk(v)) {
            rwrite_bulk(io, v.data() + 1, v.size() - 1);
        }else {
            writep(io,'+');
            writep(io, v.data(), v.size());
            writep(io, CRLF);
        }

    }
    template<typename TS>
    inline void rwrite(TS& io, const error& v) {
        writep(io,'-');
        writep(io, v.what(), v.size());
        writep(io, CRLF);
    }
    template<typename TS>
    inline void rwrite(TS& io, bool v) {
        writep(io,':');
        writep(io, v ? '1':'0');
        writep(io, CRLF);
    }

    template<typename TS>
    inline void rwrite(TS& io, int64_t i) {
        std::string v = std::to_string(i);
        writep(io,':');
        writep(io, v.data(), v.size());
        writep(io, CRLF);
    }
    template<typename TS>
    inline void rwrite(TS& io, uint64_t i) {
        std::string v = std::to_string(i);
        writep(io,':');
        writep(io, v.data(), v.size());
        writep(io, CRLF);
    }
    template<typename TS>
    inline void rwrite(TS& io, double d) {
        // this used to hand v.c_str() back to rwrite, where const char* binds to the
        // bool overload ahead of std::string, so every double went out as ':1'
        std::string v = fmt::format("{}", d);
        writep(io, '$');
        std::string size = std::to_string(v.size());
        writep(io, size.data(), size.size());
        writep(io, CRLF);
        writep(io, v.data(), v.size());
        writep(io, CRLF);
    }

    template<typename TS>
    inline void rwrite(TS& io, std::nullptr_t) {
        writep(io,'$');
        writep(io, "-1");
        writep(io, CRLF);
    }

    /**
     * RESP3 is a superset of RESP2: '+', '-', ':', '$' and '*' mean the same in both, so
     * only the shapes that gained a type of their own are switched on the protocol.
     * A connection that never sent HELLO 3 stays on 2 and sees exactly what it always did.
     */
    inline constexpr bool resp3(int protocol) {
        return protocol >= 3;
    }
    // a header such as '*3', '%2' or '~4'
    template<typename TS>
    inline void rwrite_header(TS& io, char type, size_t count) {
        writep(io, type);
        std::string size = std::to_string(count);
        writep(io, size.data(), size.size());
        writep(io, CRLF);
    }
    template<typename TS>
    inline void rwrite_null(TS& io, int protocol) {
        if (resp3(protocol)) {
            writep(io, '_');
            writep(io, CRLF);
            return;
        }
        rwrite(io, nullptr);
    }
    template<typename TS>
    inline void rwrite_bool(TS& io, bool value, int protocol) {
        if (resp3(protocol)) {
            writep(io, '#');
            writep(io, value ? 't' : 'f');
            writep(io, CRLF);
            return;
        }
        rwrite(io, value);
    }
    template<typename TS>
    inline void rwrite_double(TS& io, double d, int protocol) {
        std::string v = fmt::format("{}", d);
        if (resp3(protocol)) {
            writep(io, ',');
            writep(io, v.data(), v.size());
            writep(io, CRLF);
            return;
        }
        // RESP2 has no double, so it travels as a bulk string the way redis sends it
        writep(io, '$');
        std::string size = std::to_string(v.size());
        writep(io, size.data(), size.size());
        writep(io, CRLF);
        writep(io, v.data(), v.size());
        writep(io, CRLF);
    }
    template<typename TS>
    inline void rwrite_verbatim(TS& io, const verbatim_t& v, int protocol) {
        if (resp3(protocol)) {
            // '=' carries a three letter format, a colon, then the text
            writep(io, '=');
            std::string size = std::to_string(v.text.size() + 4);
            writep(io, size.data(), size.size());
            writep(io, CRLF);
            std::string format = v.format.substr(0, 3);
            while (format.size() < 3) format += ' ';
            writep(io, format.data(), format.size());
            writep(io, ':');
            writep(io, v.text.data(), v.text.size());
            writep(io, CRLF);
            return;
        }
        writep(io, '$');
        std::string size = std::to_string(v.text.size());
        writep(io, size.data(), size.size());
        writep(io, CRLF);
        writep(io, v.text.data(), v.text.size());
        writep(io, CRLF);
    }

    /**
     * Writes v as it is held. Each element of an array is a wrapped_variable_t. It
     * was cast to a Variable, which copied it and everything under it, so writing a
     * reply allocated - TODO 1118. A pop that wrote then replied lost its values
     * when that failed.
     */
    template<typename TS>
    inline void rwrite_var(TS& io, const variable_t& v, int protocol) {
        switch (v.index()) {
            case var_bool:
                rwrite_bool(io, *std::get_if<bool>(&v), protocol);
                break;
            case var_int64:
                rwrite(io, *std::get_if<int64_t>(&v));
                break;
            case var_uint64:
                rwrite(io, *std::get_if<uint64_t>(&v));
                break;
            case var_double:
                rwrite_double(io, *std::get_if<double>(&v), protocol);
                break;
            case var_string:
                rwrite(io, *std::get_if<std::string>(&v));
                break;
            case var_null:
                rwrite_null(io, protocol);
                break;
            case var_array:
            case var_map:
            case var_set: {
                const auto &a = v.index() == var_map ? std::get<map_t>(v).items
                              : v.index() == var_set ? std::get<set_t>(v).items
                              : std::get<heap::vector<wrapped_variable_t>>(v);
                // a map counts pairs, not elements, and both fall back to a flat array
                // on RESP2 - which is exactly how RESP2 has always carried them
                if (resp3(protocol) && v.index() == var_map) {
                    rwrite_header(io, '%', a.size() / 2);
                } else if (resp3(protocol) && v.index() == var_set) {
                    rwrite_header(io, '~', a.size());
                } else {
                    rwrite_header(io, '*', a.size());
                }
                for (const auto& el: a) {
                    rwrite_var(io, el.var, protocol);
                }
            }
                break;
            case var_verbatim:
                rwrite_verbatim(io, *std::get_if<verbatim_t>(&v), protocol);
                break;
            case var_error:
                rwrite(io, *std::get_if<error>(&v));
                break;
            default:
                break;
        }
    }

    template<typename TS>
    inline void rwrite(TS& io, const Variable& v, int protocol = 2) {
        rwrite_var(io, static_cast<const variable_t&>(v), protocol);
    }

    template<typename TS>
    inline void rwrite(TS& io, const heap::vector<Variable>& v, int protocol = 2) {
        if (v.empty()) {
            rwrite_null(io, protocol);
            return;
        }
        if (v.size() == 1) {
            rwrite(io, v[0], protocol);
            return;
        }
        rwrite_header(io, '*', v.size());
        for (const auto &item: v) {
            rwrite(io, item, protocol);
        }
    }
}
#endif //REDIS_PARSER_H
