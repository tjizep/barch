//
// Created by teejip on 9/17/25.
//

#ifndef BARCH_BARCH_SESSION_H
#define BARCH_BARCH_SESSION_H
#include "barch_parser.h"
#include "endian_check.h"
#include "statistics.h"
#include "vector_stream.h"
#include "asio_includes.h"
#include <memory>

namespace barch {
    template<typename Proto>
    class barch_session : public std::enable_shared_from_this<barch_session<Proto>>
    {
    public:
        barch_session(const barch_session&) = delete;
        barch_session& operator=(const barch_session&) = delete;
        explicit barch_session(Proto::socket socket)
          : socket_(std::move(socket))
        {
            ++statistics::repl::redis_sessions;
        }
        ~barch_session() {
            --statistics::repl::redis_sessions;
        }

        void start()
        {
            do_read();
        }

    private:
        void do_read()
        {
            auto self(this->shared_from_this());
            socket_.async_read_some(asio::buffer(data_, rpc_io_buffer_size),
                [this, self](std::error_code ec, std::size_t length)
            {

                if (!ec){
                    stream_read_ctr += length;
                    parser.add_data(data_, length);
                    /*
                     * One read or one write in flight, never both - TODO 498. This
                     * used to write and read again here, and the write's completion
                     * read again too, so two reads were out at once and ran on two
                     * pool threads against one parser. The reply was also a local
                     * here, gone before the write finished. One small call at a time
                     * rarely showed either; batched replication records span several
                     * packets and corrupted the heap within seconds.
                     */
                    try {
                        out_.clear();
                        const size_t prefix = sent_endian_ ? 0 : 1;
                        if (!sent_endian_) {
                            writep(out_, barch::wire_endian_byte());
                        }
                        parser.process(out_);
                        if (out_.tellg() > prefix) {
                            sent_endian_ = true;
                            do_write();         // reads again once it's written unless errored
                        }else if (!parser.has_error()) {
                            do_read();
                        }
                    }catch (std::exception& e) {
                        barch::err({"error", e.what()});
                    }
                }else {
                    //art::err({"error", ec.message(), ec.value()});
                }
            });
        }

        void do_write() {
            auto self(this->shared_from_this());

            asio::async_write(socket_, asio::buffer(out_.buf),
                [this, self](std::error_code ec, std::size_t /*length*/){
                    if (!ec && !parser.has_error()){
                        do_read();
                    }
                });
        }
        Proto::socket socket_;
        uint8_t data_[rpc_io_buffer_size]{};
        // the reply being written, kept here until the write is done
        vector_stream out_{};
        barch_parser parser{};
        bool sent_endian_{false};
    };
}
#endif //BARCH_BARCH_SESSION_H