// Fuzz target for the bytes a Raft group's port gets, before anything has shown it
// holds the cluster's secret, and for what a peer answers (NuRaft's asio_service.cxx
// under src/cluster/raft_group.cpp and raft_auth.cpp). A real group listens on
// loopback. The first byte picks the raw bytes, or a request or an answer with the
// header's fixed parts, size and checksum right.
//
// Nothing the fuzzer sends is signed, so none of it may reach the group: its term,
// its log and its leader stay as they were, and no answer is taken for a real one.
// TODO 1153.
#include "cluster/raft_auth.h"
#include "cluster/raft_group.h"

#include "crc32.hxx"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <future>
#include <memory>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

using barch::cluster::raft_group;
using namespace nuraft;

namespace {
const std::string secret = "the fuzzer doesn't know this";
constexpr size_t request_header = 1 + 1 + 4 * 2 + 8 * 4 + 4 + 8;    // RPC_REQ_HEADER_SIZE
constexpr size_t response_header = 1 + 1 + 4 * 2 + 8 * 2 + 1 + 4 + 8;

void need(bool ok, const char* what) {
    if (ok) return;
    std::fprintf(stderr, "fuzz_raft_message: %s\n", what);
    std::abort();
}

class no_machine : public state_machine {
public:
    ptr<buffer> commit(const ulong, buffer&) override { return nullptr; }
    ulong last_commit_index() override { return 0; }
    ptr<snapshot> last_snapshot() override { return nullptr; }
    void create_snapshot(snapshot&, async_result<bool>::handler_type& done) override {
        ptr<std::exception> none;
        bool ok = false;
        done(ok, none);
    }
    bool apply_snapshot(snapshot&) override { return false; }
};

sockaddr_in loopback(int port) {
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t) port);
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    return a;
}

/** a listening socket on a port the kernel picks */
int listener(int& port) {
    const int s = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    auto a = loopback(0);
    socklen_t n = sizeof a;
    need(s >= 0 && ::bind(s, (sockaddr*) &a, n) == 0 && ::listen(s, 16) == 0
         && ::getsockname(s, (sockaddr*) &a, &n) == 0, "no port to listen on");
    port = ntohs(a.sin_port);
    return s;
}

int connect_to(int port) {
    const auto a = loopback(port);
    for (;;) {
        const int s = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (s >= 0 && ::connect(s, (const sockaddr*) &a, sizeof a) == 0) return s;
        // libFuzzer's timer, or every local port still closing, which a fast run gets
        // to. Anything else is the group's doing
        const int why = errno;
        if (s >= 0) ::close(s);
        if (why == EINTR) continue;
        if (why == EADDRNOTAVAIL) {
            ::usleep(100000);
            continue;
        }
        std::fprintf(stderr, "fuzz_raft_message: the group's port is gone: %s\n", std::strerror(why));
        std::abort();
    }
}

void send_all(int s, const std::string& bytes) {
    for (size_t at = 0; at < bytes.size();) {
        const ssize_t n = ::send(s, bytes.data() + at, bytes.size() - at, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return;         // it hung up on us, as it may
        at += (size_t) n;
    }
}

/** how much came before the other side closed */
size_t drain(int s) {
    char buf[4096];
    size_t got = 0;
    for (;;) {
        const ssize_t n = ::recv(s, buf, sizeof buf, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return got;
        got += (size_t) n;
    }
}

/** a closed socket leaves its port at once, or a long run uses them all up */
void hang_up(int s) {
    const linger now{1, 0};
    ::setsockopt(s, SOL_SOCKET, SO_LINGER, &now, sizeof now);
    ::close(s);
}

bool recv_all(int s, std::string& into) {
    for (size_t at = 0; at < into.size();) {
        const ssize_t n = ::recv(s, into.data() + at, into.size() - at, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        at += (size_t) n;
    }
    return true;
}

struct target {
    std::string dir;
    int port{0};
    std::unique_ptr<raft_group> group;
    int answers{-1}, answer_port{0};
    ptr<asio_service> service;

    target() {
        char name[] = "/tmp/barch-fuzz-raft-XXXXXX";
        need(::mkdtemp(name) != nullptr, "no directory");
        dir = name;
        ::close(listener(port));
        raft_group::options o;
        o.dir = dir;
        o.base_port = port;
        o.server_id = 1;
        o.secret = secret;
        // two members that aren't there, and no election: what changes came in a message
        o.initial_members = {{1, "127.0.0.1:" + std::to_string(port)}, {2, "127.0.0.1:1"}, {3, "127.0.0.1:2"}};
        o.election_min_ms = 1000000000;
        o.election_max_ms = 1000000001;
        group = std::make_unique<raft_group>(o, cs_new<no_machine>());
        std::string err;
        need(group->start(err), "the group didn't start");

        // the other side: a client that checks answers as the group's own do
        answers = listener(answer_port);
        asio_service::options c;
        c.thread_pool_size_ = 1;
        c.write_req_meta_ = [](const asio_service_meta_cb_params& p) {
            return barch::cluster::sign_request(secret, *p.req_, 0);
        };
        c.read_resp_meta_ = [](const asio_service_meta_cb_params& p, const std::string& got) {
            return p.req_ && p.resp_
                   && barch::cluster::same_signature(got, barch::cluster::sign_response(secret, *p.req_, *p.resp_, 0));
        };
        c.invoke_resp_cb_on_empty_meta_ = true;
        service = cs_new<asio_service>(c);
    }

    ~target() {
        group.reset();
        service->stop();
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

target& the() {
    static target t;
    return t;
}

void little_endian(std::string& s, size_t at, uint64_t v, int bytes) {
    for (int i = 0; i < bytes; ++i) s[at + (size_t) i] = (char) ((v >> (8 * i)) & 0xff);
}

/** a header from the input, zeros where it's short, then the rest of it as the body */
std::string framed(const std::string& in, size_t header, char marker) {
    std::string out = in.substr(0, header);
    out.resize(header);
    const std::string body = in.size() > header ? in.substr(header) : "";
    out[0] = marker;
    little_endian(out, header - 12, body.size(), 4);
    const uint32_t flags = (uint8_t) out[header - 4];
    // over the header, or the whole message when a flag says so
    uint32_t crc = crc32_8(out.data(), header - 8, 0);
    if ((flags & 0x8) && !body.empty()) crc = crc32_8(body.data(), body.size(), crc);
    little_endian(out, header - 8, crc, 4);
    little_endian(out, header - 4, flags, 4);
    return out + body;
}

void request(const std::string& bytes) {
    auto& t = the();
    const auto term = t.group->term(), last = t.group->last_index();
    const int s = connect_to(t.port);
    send_all(s, bytes);
    ::shutdown(s, SHUT_WR);
    need(drain(s) == 0, "a request with no signature was answered");
    hang_up(s);
    need(t.group->term() == term && t.group->last_index() == last, "a request with no signature changed the group");
}

void answer(const std::string& bytes) {
    auto& t = the();
    auto cli = t.service->create_client("127.0.0.1:" + std::to_string(t.answer_port));
    auto done = std::make_shared<std::promise<bool>>();
    auto told = std::make_shared<std::atomic<bool>>(false);
    rpc_handler h = [done, told](ptr<resp_msg>& resp, ptr<rpc_exception>& e) {
        need(!told->exchange(true), "one request was answered twice");
        done->set_value(resp && !e);
    };
    auto req = cs_new<req_msg>(1, msg_type::append_entries_request, 2, 1, 0, 0, 0);
    cli->send(req, h, 0);
    int s;
    do {
        s = ::accept(t.answers, nullptr, nullptr);
    } while (s < 0 && errno == EINTR);
    need(s >= 0, "the client didn't connect");
    // its header says how much of the request there is
    std::string head(request_header, '\0');
    need(recv_all(s, head), "no request came");
    uint32_t size = 0;
    for (size_t i = 4; i-- > 0;) size = size << 8 | (uint8_t) head[request_header - 12 + i];
    std::string body(size, '\0');
    need(recv_all(s, body), "half a request came");
    send_all(s, bytes);
    ::shutdown(s, SHUT_WR);
    need(!done->get_future().get(), "an answer with no signature was taken");
    hang_up(s);
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size < 1 || size > 65536) return 0;
    const std::string rest((const char*) data + 1, size - 1);
    switch (data[0] % 4) {
        case 0: request(rest); break;
        case 1: request(framed(rest, request_header, 0)); break;
        case 2: answer(rest); break;
        default: answer(framed(rest, response_header, 1)); break;
    }
    return 0;
}
