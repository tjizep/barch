//
// A blocking socket stream where every read and write has a time limit - TODO 1063.
//

#ifndef BARCH_IDLE_STREAM_H
#define BARCH_IDLE_STREAM_H

#include <iostream>
#include <string>
#include "asio_includes.h"
#include "configuration.h"

namespace barch::repl {
    /*
     * asio's socket iostream takes one expiry for the stream as a whole. A space
     * copy can take minutes, so one deadline either cuts a big copy short or
     * waits forever on a peer that's gone. This streambuf moves the deadline
     * forward before each read and each write, so the limit is on silence, not
     * on the length of the copy. A peer that died without its FIN arriving
     * fails the next read in rpc_timeout_s instead of hanging it.
     *
     * The old code called expires_from_now(), which this asio doesn't have. The
     * check in ioutil.h found nothing and set no timeout at all.
     */
    template<typename Proto>
    class idle_streambuf : public asio::basic_socket_streambuf<Proto> {
        using base = asio::basic_socket_streambuf<Proto>;
    public:
        using int_type = typename base::int_type;
        idle_streambuf() = default;
        explicit idle_streambuf(typename Proto::socket s) : base(std::move(s)) {}
    protected:
        int_type underflow() override {
            this->expires_after(get_rpc_read_to_s());
            return base::underflow();
        }
        int_type overflow(int_type c) override {
            this->expires_after(get_rpc_write_to_s());
            return base::overflow(c);
        }
    };

    template<typename Proto>
    class idle_stream : public std::iostream {
        idle_streambuf<Proto> buf;
    public:
        /** connects, with rpc_timeout_s to do it in */
        idle_stream(const std::string& host, const std::string& port) : std::iostream(nullptr) {
            init(&buf);
            setf(std::ios_base::unitbuf);       // as asio's iostream does: each write goes out
            buf.expires_after(get_rpc_connect_to_s());
            if (!buf.connect(host, port))
                setstate(std::ios_base::failbit);
        }
        /** takes a socket that's already connected */
        explicit idle_stream(typename Proto::socket s) : std::iostream(nullptr), buf(std::move(s)) {
            init(&buf);
            setf(std::ios_base::unitbuf);
            if (!buf.socket().is_open())
                setstate(std::ios_base::failbit);
        }
        void close() {
            if (!buf.close())
                setstate(std::ios_base::failbit);
        }
        const asio::error_code& error() const { return buf.error(); }
    };
}

#endif //BARCH_IDLE_STREAM_H
