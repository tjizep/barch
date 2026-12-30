//
// Created by teejip on 9/17/25.
//

#ifndef BARCH_BARCH_RPC_H
#define BARCH_BARCH_RPC_H
#include "source.h"
#include <unistd.h>

#include "../art/art.h"
#include "../art/iterator.h"
#include "netstat.h"
#include "shard.h"
#include "constants.h"
#include "endian_check.h"

enum {
    cmd_ping = 1,
    // 2 was cmd_stream, one shard of the default space, which never sent
    // anything - TODO 482. Left unused so an old peer's 2 isn't taken for
    // something else
    cmd_art_fun = 3,
    cmd_barch_call = 4,
    cmd_stream_space = 5    // a whole key space, as shard files - RETRIEVE, TODO 480
};

enum {
    opt_read_timout = 60000
};


namespace barch {

    template<typename T>
    bool time_wait(uint64_t millis, T&& fwait ) {
        if (fwait()) {
            return true;
        }
        auto start = std::chrono::steady_clock::now();
        while (true) {
            if (fwait()) {
                return true;
            }
            auto now = std::chrono::steady_clock::now();
            if (std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count() > (int64_t)millis) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    template<typename T>
    void push_size_t(heap::vector<uint8_t>& buffer, T s) {
        static_assert(sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8);
        uint8_t tb[sizeof(T)];
        if constexpr (sizeof(T) == 1) {
            memcpy(tb, &s, 1);
        } else if constexpr (sizeof(T) == 2) {
            uint16_t u = 0;
            memcpy(&u, &s, 2);
            tb[0] = (uint8_t)(u >> 8);
            tb[1] = (uint8_t)u;
        } else if constexpr (sizeof(T) == 4) {
            uint32_t u = 0;
            memcpy(&u, &s, 4);
            tb[0] = (uint8_t)(u >> 24);
            tb[1] = (uint8_t)(u >> 16);
            tb[2] = (uint8_t)(u >> 8);
            tb[3] = (uint8_t)u;
        } else {
            uint64_t u = 0;
            memcpy(&u, &s, 8);
            tb[0] = (uint8_t)(u >> 56);
            tb[1] = (uint8_t)(u >> 48);
            tb[2] = (uint8_t)(u >> 40);
            tb[3] = (uint8_t)(u >> 32);
            tb[4] = (uint8_t)(u >> 24);
            tb[5] = (uint8_t)(u >> 16);
            tb[6] = (uint8_t)(u >> 8);
            tb[7] = (uint8_t)u;
        }
        buffer.insert(buffer.end(), tb, tb + sizeof(T));
    }
    template<typename T>
    T get_size_t(size_t at, const heap::vector<uint8_t>& buffer) {
        static_assert(sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8);
        if (at > buffer.size() || sizeof(T) > buffer.size() - at) {
            throw_exception<std::runtime_error>("invalid size");
        }
        const uint8_t* p = buffer.data() + at;
        T out{};
        if constexpr (sizeof(T) == 1) {
            memcpy(&out, p, 1);
        } else if constexpr (sizeof(T) == 2) {
            uint16_t u = (uint16_t(p[0]) << 8) | uint16_t(p[1]);
            memcpy(&out, &u, 2);
        } else if constexpr (sizeof(T) == 4) {
            uint32_t u = (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16)
                       | (uint32_t(p[2]) << 8)  | uint32_t(p[3]);
            memcpy(&out, &u, 4);
        } else {
            uint64_t u = (uint64_t(p[0]) << 56) | (uint64_t(p[1]) << 48)
                       | (uint64_t(p[2]) << 40) | (uint64_t(p[3]) << 32)
                       | (uint64_t(p[4]) << 24) | (uint64_t(p[5]) << 16)
                       | (uint64_t(p[6]) << 8)  | uint64_t(p[7]);
            memcpy(&out, &u, 8);
        }
        return out;
    }
    template<typename TBF>
    void timeout(TBF&& check, int max_to = 1000) {
        int to = max_to;
        while (check() && to > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            --to;
        }
    }
    inline void push_options(heap::vector<uint8_t>& buffer, const art::key_options& options) {
        buffer.push_back(options.flags);
        if (options.has_expiry())
            push_size_t<uint64_t>(buffer, options.get_expiry());
    }
    inline std::pair<art::key_options,size_t> get_options(size_t at, const heap::vector<uint8_t>& buffer) {
        if (at >= buffer.size()) {
            throw_exception<std::runtime_error>("invalid size");
        }
        art::key_options r;
        r.flags = buffer[at];
        if (r.has_expiry()) {
            r.set_expiry(get_size_t<uint64_t>(at+1, buffer));
            return {r, at+sizeof(uint64_t)+1};
        }
        return {r, at+1};
    }
    inline std::pair<art::value_type,size_t> get_value(size_t at, const heap::vector<uint8_t>& buffer) {
        auto size = get_size_t<uint32_t>(at, buffer);
        const size_t body = at + sizeof(uint32_t);
        if (body >= buffer.size() || size > buffer.size() - body - 1) {
            throw_exception<std::runtime_error>("invalid size");
        }
        art::value_type r = {buffer.data() + body, size};
        return {r, body + size + 1};
    }

    inline void push_value(heap::vector<uint8_t>& buffer, art::value_type v) {
        push_size_t<uint32_t>(buffer, v.size);
        buffer.insert(buffer.end(), v.bytes, v.bytes + v.size);
        buffer.push_back(0x00);
    }
    inline void push_value(heap::vector<uint8_t>& buffer, const std::string& v) {
        push_value(buffer, art::value_type{v});
    }
    inline void push_value(heap::vector<uint8_t>& buffer, const Variable& v) {
        uint8_t i = v.index();
        if (i >= 255) {
            throw_exception<std::runtime_error>("invalid index");
        }
        buffer.push_back(i);
        switch (i) {
            case var_bool:
                buffer.push_back(*std::get_if<bool>(&v) ? 1 : 0);
                break;
            case var_int64:
                push_size_t<int64_t>(buffer, *std::get_if<int64_t>(&v));
                break;
            case var_uint64:
                push_size_t<uint64_t>(buffer, *std::get_if<uint64_t>(&v));
                break;
            case var_double:
                push_size_t<double>(buffer, *std::get_if<double>(&v));
                break;
            case var_string:
                push_value(buffer, *std::get_if<std::string>(&v));
                break;
            case var_error: {
                // with its text - TODO 502. It went as the type byte alone, which
                // get_variable couldn't read, so every error a peer answered with
                // reached the caller as a broken connection
                const auto& e = *std::get_if<error>(&v);
                push_value(buffer, art::value_type{e.what(), (unsigned) e.size()});
                break;
            }
            default:
                break;
        }

    }

    inline std::pair<Variable,size_t> get_variable(size_t at, const heap::vector<uint8_t>& buffer) {
        std::pair<art::value_type,size_t> vt;
        auto bsize = buffer.size();
        if (at >= bsize) {
            throw_exception<std::runtime_error>("invalid at");
        }
        uint8_t i = buffer[at];
        if (i >= 255) {
            throw_exception<std::runtime_error>("invalid index");
        }
        ++at;
        switch (i) {
            case var_bool:
                if (at + 1 > bsize) {
                    throw_exception<std::runtime_error>("invalid at");
                }
                return { buffer[at] == 1,at+1} ;
            case var_int64:
                if (at + sizeof(int64_t) > bsize) {
                    throw_exception<std::runtime_error>("invalid at");
                }
                return  {get_size_t<int64_t>(at, buffer),at+sizeof(int64_t)};
            case var_uint64:
                if (at + sizeof(uint64_t) > bsize) {
                    throw_exception<std::runtime_error>("invalid at");
                }
                return  {get_size_t<uint64_t>(at, buffer),at+sizeof(uint64_t)};
            case var_double:
                if (at + sizeof(double) > bsize) {
                    throw_exception<std::runtime_error>("invalid at");
                }
                return { get_size_t<double>(at, buffer), at+sizeof(double)};
            case var_string:
                vt = get_value(at, buffer);
                return { std::string(vt.first.chars(), vt.first.size),vt.second};
            case var_null:
                return { nullptr,at};
            case var_error:
                vt = get_value(at, buffer);
                return { error(std::string(vt.first.chars(), vt.first.size)), vt.second};
            default:
                break;
        }
        throw_exception<std::runtime_error>("invalid index");
        return {};
    }
    template<typename Stream>
    bool recv_buffer(Stream& stream, heap::vector<uint8_t>& buffer) {
        uint32_t buffers_size = 0;
        readp(stream,buffers_size);
        if (buffers_size == 0 || buffers_size > rpc_max_param_buffer_size) {
            return false;
        }
        buffer.clear();
        buffer.resize(buffers_size);
        readp(stream, buffer.data(), buffer.size());
        return true;
    }

    inline host_id get_host_id() {
        return {"localhost", getpid() % 10000000000000000000ULL};
    }
    struct af_result {
        size_t add_called {};
        size_t add_applied {};
        size_t remove_called {};
        size_t remove_applied {};
        size_t find_called {};
        size_t find_applied {};
        bool error{false};
    };

    template<typename SockT>
    bool run_to(asio::io_context& ioc, SockT& s, std::chrono::steady_clock::duration timeout) {
        ioc.restart();
        ioc.run_for(timeout);
        if (!ioc.stopped()) {
            s.close();
            ioc.run();
            return false;
        }
        return true;
    }
    template<typename SockT,typename BufT>
    void async_write_to(SockT& sock, const BufT& buf, std::error_code& error) {
        asio::async_write(sock, buf,[&](const std::error_code& result_error,
        std::size_t result_n)
        {
            error = result_error;
            if (error) {
                err({"error (",result_error.value(),") writing ",result_n,"bytes to socket:",result_error.message()});
                ++statistics::repl::request_errors;
            }else {
                net_stat stat;
                stream_write_ctr += result_n;
            }
        });
    }
    struct sock_fun : public source {
        sock_fun() = default;
        asio::io_context io{};
        tcp::resolver resolver{io};
        tcp::socket s{io};
        std::error_code error{};

        bool close() override {
            try {
                error = {};
                s.close();
            }catch (const std::system_error& e) {
                err({"error closing socket:",e.code().message(),e.code().value()});
                return false;
            }
            return true;
        }

        [[nodiscard]] bool is_open() const override {
            return s.is_open();
        }
        bool connect(const std::string& host,  const std::string& port) override {
            error.clear();
            auto resolution = resolver.resolve(host,port);
            asio::async_connect(s, resolution,[&](const std::error_code& ec, tcp::endpoint unused(endpoint)) {
                error = ec;
            });
            if (!run_to(io, s, get_rpc_connect_to_s())) {
                return false;
            }
            return !error ;
        }
        bool write(const vector_stream &to_send) {
            return write(to_send.buf.data(), to_send.buf.size());
        }
        bool write(const uint8_t* data, size_t size) {
            async_write_to( s, asio::buffer(data, size), error);
            return run_to(io, s, get_rpc_write_to_s()) && !error;
        }
        bool write(const char* data, size_t size) override {
            async_write_to( s, asio::buffer(data, size), error);
            return run_to(io, s, get_rpc_write_to_s()) && !error;
        }
        bool write(const heap::vector<uint8_t> &to_send) {
            return write(to_send.data(), to_send.size());
        }
        bool readu(uint8_t* data, size_t size) {
            asio::async_read(s, asio::buffer(data, size),
        [&](const std::error_code& result_error,std::size_t unused(result_n))
            {
                error = result_error;
                if (error) {
                    err({"error (",error.value(),") reading socket:[",error.message(),"]"});
                    ++statistics::repl::request_errors;
                }
            });
            if (!run_to(io, s, get_rpc_read_to_s())) {
                return false;
            }
            return !error;

        }
        bool read(char* data, size_t size) override {
            return readu((uint8_t*)data, size);
        }
        [[nodiscard]] bool ok() const {
            return !error;
        }
        [[nodiscard]] bool fail() const override{
            return !ok();
        }

        template<typename BufferT>
        bool read(BufferT& data) {
            return readu(data.data(), data.size());
        }
        void flush() override{
        }
        virtual ~sock_fun() = default;
    };

    struct art_fun : sock_fun {
        art_fun() = default;
        vector_stream stream{};
        uint32_t message_count = 0;

        bool send(const std::string& name, const std::string& host, uint16_t port, const heap::vector<uint8_t> &to_send) {
            stream.clear();
            error.clear();
            if (connect(host,std::to_string(port))) {
                uint32_t cmd = cmd_art_fun;
                uint32_t buffers_size = to_send.size();
                uint32_t name_size = name.size();
                writep(stream, uint8_t{0x00});
                writep(stream, barch::wire_endian_byte());
                writep(stream, cmd);
                writep(stream, message_count);
                writep(stream, name_size);
                if (buffers_size == 0) {
                    err({"invalid buffer size", buffers_size});
                    return false;
                }
                writep(stream, buffers_size);
                writep(stream, name.data(), name.size());
                writep(stream, to_send.data(), to_send.size());
                return write(stream);
            }
            return false;
        }
    };

}
#endif //BARCH_BARCH_RPC_H