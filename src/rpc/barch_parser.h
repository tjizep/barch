//
// Created by teejip on 9/17/25.
//

#ifndef BARCH_BARCH_PARSER_H
#define BARCH_BARCH_PARSER_H
#include "vector_stream.h"
#include "barch_rpc.h"

namespace barch {
    class barch_parser {
    public:
        enum {
            header_size = 4
        };
        enum {
            barch_wait_for_header = 1,
            barch_wait_for_buffer_size,
            barch_wait_for_buffer,
            barch_parse_params
        };
        barch_parser& operator=(const barch_parser&) = delete;
        barch_parser(const barch_parser&) = delete;

        barch_parser() {
            caller.set_context(ctx_rpc);
        };

        ~barch_parser() = default;
        vector_stream in{};
        int state = barch_wait_for_header;
        uint32_t calls = 0;
        uint32_t c = 0;
        uint32_t buffers_size = 0;
        uint32_t replies_size = 0;

        rpc_caller caller{};
        heap::vector<uint8_t> replies{};
        heap::vector<uint8_t> buffer{};
        void clear() {
            state = barch_wait_for_header;
            calls = 0;
            buffers_size = 0;
            replies_size = 0;
            c = 0;
            replies.clear();
            buffer.clear();
            in.clear();
        }
        [[nodiscard]] size_t remaining() const {
            if (in.pos > in.buf.size()) {
                barch::err({"invalid buffer size", in.buf.size()});
                return 0;
            }
            return in.buf.size() - in.pos;
        }
        /**
         *
         * @return true if someting needs to be written
         */
        bool process(vector_stream& out) {
            while (remaining() > 0) {
                switch (state) {
                    case barch_wait_for_header:
                        if (remaining() >= header_size) {
                            readp(in,calls);
                            if (1 != calls) {
                                return false; // nothing to do - wait for more data
                            }
                            c = 0;
                            buffers_size = 0;
                            state = barch_wait_for_buffer_size;
                        }
                        break;
                    case barch_wait_for_buffer_size:
                        if (c < calls) {
                            if (remaining() < sizeof(buffers_size)) {
                                return false; // nothing to do - wait for more data
                            }
                            readp(in,buffers_size);
                            if (buffers_size == 0) {
                                barch::err({"invalid buffer size", buffers_size});
                                clear();
                                return false;
                            }
                            if (buffer.size() < buffers_size) {
                                buffer.resize(buffers_size);
                            }
                            state = barch_wait_for_buffer;
                        }else {
                            state = barch_wait_for_header;
                            if (remaining()  >= in.buf.size())
                                return false;
                        }
                        break;
                    case barch_wait_for_buffer:{
                        // wait for input buffer to reach a target
                        if (remaining() < buffers_size) {
                            return false; // nothing to do - wait for more data
                        }
                        readp(in, buffer.data(), buffers_size);
                        int32_t r = 0;
                        if (buffers_size > rpc_max_param_buffer_size) {
                            r = -1;
                            replies.clear();
                            push_value(replies, error{"parameter buffer too large"});
                        }else {
                            // TODO: max buffer size check
                            auto bf = barch_functions; // take a snapshot
                            std::vector<std::string_view> params;
                            for (size_t i = 0; i < buffers_size;) {
                                auto vp = get_value(i, buffer);
                                params.emplace_back(vp.first.chars(), vp.first.size);
                                i = vp.second;
                            }
                            std::string cn = std::string{params[0]};
                            auto ic = bf->find(cn);
                            if (ic == bf->end()) {
                                /*
                                 * Answered like any other call, with a result and an
                                 * error - TODO 503. It wrote a length and nothing
                                 * else, so the caller read that as the result, then
                                 * waited for bytes that never came, and the stream
                                 * behind it was out of step for good.
                                 */
                                barch::err({"invalid call", cn});
                                r = -1;
                                replies.clear();
                                push_value(replies, Variable{error{"unknown command " + cn}});
                            } else {
                                auto f = ic->second.call;
                                note_command_call(ic->second);
                                barch::measurement::scope memory(ic->second.memory);
                                ++statistics::repl::barch_requests;
                                r = caller.call(params,f);
                                replies.clear();
                                // the barch protocol carries a flat list of values, so an
                                // array reply is unwrapped here rather than sent nested
                                for (size_t i = 0, n = caller.flat_size(); i < n; ++i) {
                                    push_value(replies,caller.flat_at(i));
                                }
                                // as errors, type byte and text. A bare string had no
                                // type byte, so the caller's get_variable read its first
                                // length byte as one and gave up - TODO 502
                                for (auto &v: caller.errors) {
                                    push_value(replies, Variable{error{v}});
                                }
                            }
                        }

                        replies_size = replies.size();
                        writep(out, r);
                        writep(out, replies_size);
                        writep(out, replies.data(), replies_size);
                        ++c;
                        if (c < calls) {
                            state = barch_wait_for_buffer;
                        }else {
                            state = barch_wait_for_header;
                            buffers_size = 0;
                        }

                        if (remaining() <= 0) {
                            in.clear();
                            return true;
                        }

                    }
                        break;
                    default:
                        barch::err({"invalid state", state});
                        break;
                }
            }
            return false; // consumed all data but no action could be taken
        }
        void add_data(const uint8_t *data, size_t length) {
            in.buf.insert(in.buf.end(),data,data+length);
        }
    };

}
#endif //BARCH_BARCH_PARSER_H
