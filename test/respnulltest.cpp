//
// A null bulk string in a request.
//
// RESP carries a null bulk as `$-1\r\n`. The request parser used to replace it
// with the literal text "NULL", so a null key silently addressed the key named
// NULL and a null value stored the word. A command cannot be given a null, so it
// is now refused. See TODO 449.
//
#include "rpc/redis_parser.h"

#include <cstdio>
#include <cstring>
#include <exception>
#include <string>

namespace {
    int failures = 0;

    void check(bool ok, const char* what) {
        if (!ok) {
            std::printf("FAIL: %s\n", what);
            ++failures;
        }
    }

    bool refused(const char* request) {
        redis::redis_parser parser;
        try {
            parser.add_data(request, std::strlen(request));
            parser.read_new_request();
        } catch (const std::exception&) {
            return true;
        }
        return false;
    }
}

int main() {
    // a well formed request still parses, so the refusal is not simply "nothing works"
    {
        redis::redis_parser parser;
        const char* request = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n";
        parser.add_data(request, std::strlen(request));
        const auto& r = parser.read_new_request();
        check(r.size() == 3, "a well formed request parses");
        if (r.size() == 3) {
            check(std::string(r[0]) == "SET", "command");
            check(std::string(r[1]) == "k", "key");
            check(std::string(r[2]) == "hello", "value");
        }
    }

    // a null bulk key
    check(refused("*2\r\n$-1\r\n$1\r\nv\r\n"),
          "a null bulk key is refused, not read as the text NULL");

    // a null bulk value
    check(refused("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$-1\r\n"),
          "a null bulk value is refused, not stored as the text NULL");

    // a null bulk in a longer request, after a good argument
    check(refused("*4\r\n$4\r\nZADD\r\n$1\r\nz\r\n$-1\r\n$1\r\nm\r\n"),
          "a null bulk among good arguments is refused");

    // Discrete numbered parser exceptions and statistics counters - TODO 1285
    statistics::reset_statistics();
    auto expect_err = [&](const char* wire, statistics::resp::parse_error_code want, const char* label) {
        const uint64_t before_code = statistics::resp::parse_errors[want].load();
        const uint64_t before_exc = statistics::exceptions_raised.load();
        redis::redis_parser parser;
        bool caught = false;
        try {
            parser.add_data(wire, std::strlen(wire));
            parser.read_new_request();
        } catch (const redis::parse_error& e) {
            caught = (e.code == want);
        }
        check(caught, label);
        check(statistics::resp::parse_errors[want].load() == before_code + 1,
              (std::string(label) + " increments per-code counter").c_str());
        check(statistics::exceptions_raised.load() == before_exc + 1,
              (std::string(label) + " increments exceptions_raised").c_str());
    };

    expect_err("BOGUS\r\n", statistics::resp::err_invalid_array_size,
               "invalid array header throws err_invalid_array_size");
    expect_err("*-5\r\n", statistics::resp::err_invalid_array_size,
               "negative array size throws err_invalid_array_size");
    expect_err("*1\r\nNOTBULK\r\n", statistics::resp::err_invalid_bulk_size,
               "invalid bulk header throws err_invalid_bulk_size");
    expect_err("*1\r\n$abc\r\n", statistics::resp::err_invalid_bulk_size,
               "non-numeric bulk size throws err_invalid_bulk_size");
    expect_err("*1\r\n$-1\r\n", statistics::resp::err_null_bulk_string,
               "null bulk throws err_null_bulk_string");
    expect_err("*1\r\n$-5\r\n", statistics::resp::err_negative_bulk_size,
               "bulk size < -1 throws err_negative_bulk_size");
    expect_err("*1\r\n$99999999\r\n", statistics::resp::err_item_too_long,
               "oversized bulk length throws err_item_too_long");
    expect_err("*1\r\n$3\r\nabcXX", statistics::resp::err_missing_crlf,
               "missing bulk CRLF throws err_missing_crlf");
    check(statistics::resp::parse_errors_total() == 8,
          "parse_errors_total sums all discrete parser error counters");

    statistics::reset_statistics();
    check(statistics::resp::parse_errors_total() == 0,
          "reset_statistics zeroes all RESP parser error counters");

    if (failures) {
        std::printf("%d check(s) failed\n", failures);
        return 1;
    }
    std::printf("resp null bulk: ok\n");
    return 0;
}
