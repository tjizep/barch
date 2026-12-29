//
// An io_uring stack for RESP sessions, beside asio - TODO 1024.
//

#include "uring_io.h"

#ifdef BARCH_URING

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <cerrno>
#include <cstdlib>
#include <cstring>

namespace barch::uring {
    namespace {
        // read buffers the kernel picks from. Shared by every socket on the ring
        constexpr unsigned buffer_count = 256;
        constexpr unsigned buffer_size = 16 * 1024;
        // registered file slots. A socket past these uses its plain fd
        constexpr unsigned file_slots = 4096;
        // bytes a socket may hold unread before its receive is stopped
        constexpr size_t pending_cap = 1024 * 1024;

        std::error_code sys_error(int e) {
            return {e, asio::error::get_system_category()};
        }
        std::error_code aborted() {
            return asio::error::make_error_code(asio::error::operation_aborted);
        }
        std::error_code eof() {
            return asio::error::make_error_code(asio::error::eof);
        }

        unsigned ring_flags() {
            return IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_CQSIZE;
        }

        int make_ring(io_uring& ring, unsigned entries) {
            io_uring_params p{};
            p.flags = ring_flags();
            p.cq_entries = entries * 4;
            int r = io_uring_queue_init_params(entries, &ring, &p);
            if (r == 0) return 0;
            // an older kernel: no flags
            io_uring_params q{};
            return io_uring_queue_init_params(entries, &ring, &q);
        }

        /** point an sqe at the socket: its registered slot, or its fd */
        void set_target(io_uring_sqe* sqe, const sock_state& s) {
            if (s.slot >= 0) {
                sqe->fd = s.slot;
                sqe->flags |= IOSQE_FIXED_FILE;
            } else {
                sqe->fd = s.fd.load(std::memory_order_relaxed);
            }
        }
    }

    bool available(std::string& why) {
        io_uring ring{};
        int r = make_ring(ring, 8);
        if (r < 0) {
            why = std::string("io_uring_queue_init: ") + strerror(-r);
            return false;
        }
        int br = 0;
        auto* b = io_uring_setup_buf_ring(&ring, 8, 0, 0, &br);
        if (!b) {
            io_uring_queue_exit(&ring);
            why = std::string("io_uring_setup_buf_ring: ") + strerror(-br);
            return false;
        }
        io_uring_free_buf_ring(&ring, b, 8, 0);
        io_uring_queue_exit(&ring);
        return true;
    }

    // ---- ops ----

    struct recv_op : op {
        std::shared_ptr<sock_state> s;
        explicit recv_op(std::shared_ptr<sock_state> s) : s(std::move(s)) {}

        bool complete(context& ctx, int res, uint32_t flags) override {
            const bool more = (flags & IORING_CQE_F_MORE) != 0;
            auto keep = s; // a handler can drop the socket
            auto& st = *s;
            io_handler ready_h{};
            size_t ready_take = 0;
            if (flags & IORING_CQE_F_BUFFER) {
                const auto bid = (uint16_t) (flags >> IORING_CQE_BUFFER_SHIFT);
                if (res > 0 && !st.closed) {
                    const char* data = ctx.buffer(bid);
                    const size_t n = (size_t) res;
                    if (st.rh && st.pending_size() == 0) {
                        ready_take = std::min(n, st.rlen);
                        memcpy(st.rbuf, data, ready_take);
                        st.pending.insert(st.pending.end(), data + ready_take, data + n);
                        ready_h = std::move(st.rh);
                        st.rh = nullptr;
                    } else {
                        st.pending.insert(st.pending.end(), data, data + n);
                    }
                }
                // return the ring buffer before invoking the handler so a throw cannot leak it
                ctx.give_back(bid);
            } else if (res == 0) {
                if (!st.read_error) st.read_error = eof();
            } else if (res < 0 && res != -ENOBUFS && res != -ECANCELED) {
                if (!st.read_error) st.read_error = sys_error(-res);
            }
            if (ready_h)
                ready_h({}, ready_take);
            if (!more) {
                st.recv = nullptr;
                const bool stopped = st.recv_cancelling;
                st.recv_cancelling = false;
                // ended by the kernel (out of buffers, or it just does that), or by
                // us with the session since caught up: start it again. Otherwise
                // async_read_some does, once the session has read enough
                const size_t room = stopped ? pending_cap / 2 : pending_cap;
                if (!st.closed && !st.read_error && st.pending_size() < room)
                    ctx.arm_recv(st.shared_from_this());
            } else if (!st.recv_cancelling && st.pending_size() >= pending_cap) {
                // the session isn't keeping up. Stop taking its bytes until it reads
                auto* sqe = ctx.get_sqe();
                io_uring_prep_cancel(sqe, this, 0);
                io_uring_sqe_set_data(sqe, nullptr);
                st.recv_cancelling = true;
            }
            if (st.read_error && st.rh && st.pending_size() == 0) {
                auto h = std::move(st.rh);
                st.rh = nullptr;
                h(st.read_error, 0);
            }
            return !more;
        }
    };

    struct send_op : op {
        std::shared_ptr<sock_state> s;
        const char* data;
        size_t n;
        size_t done{0};
        bool all;
        io_handler h;
        send_op(std::shared_ptr<sock_state> s, const char* data, size_t n, bool all, io_handler h)
            : s(std::move(s)), data(data), n(n), all(all), h(std::move(h)) {}

        void submit(context& ctx) {
            auto* sqe = ctx.get_sqe();
            io_uring_prep_send(sqe, 0, data + done, n - done, MSG_NOSIGNAL);
            set_target(sqe, *s);
            io_uring_sqe_set_data(sqe, this);
        }

        bool complete(context& ctx, int res, uint32_t) override {
            std::error_code ec;
            if (res < 0) {
                if ((res == -EINTR || res == -EAGAIN) && !s->closed) {
                    submit(ctx);
                    return false;
                }
                ec = sys_error(-res);
            } else if (res == 0 && n > done) {
                ec = sys_error(EPIPE);
            } else {
                done += (size_t) res;
                if (all && done < n && !s->closed) {
                    submit(ctx);
                    return false;
                }
            }
            if (!ec && s->closed && done < n)
                ec = aborted();
            auto f = std::move(h);
            f(ec, done);
            return true;
        }
    };

    bool context::wake_op::complete(context& ctx, int res, uint32_t) {
        if (!ctx.stopping_.load(std::memory_order_acquire) && ctx.wake_fd_ >= 0
            && (res >= 0 || res == -EINTR || res == -EAGAIN))
            ctx.arm_wake();
        return false;
    }

    // ---- context ----

    context::context(unsigned entries) : entries_(entries) {
        wake_fd_ = eventfd(0, EFD_CLOEXEC);
        if (wake_fd_ < 0)
            wake_err_ = errno;
    }

    context::~context() {
        dying_.store(true, std::memory_order_release);
        if (ring_ok_)
            teardown();
        if (wake_fd_ >= 0)
            ::close(wake_fd_);
    }

    void context::setup() {
        if (wake_fd_ < 0)
            throw std::system_error(sys_error(wake_err_ ? wake_err_ : EMFILE), "eventfd");
        int r = make_ring(ring_, entries_);
        if (r < 0)
            throw std::system_error(sys_error(-r), "io_uring_queue_init");
        ring_ok_ = true;
        int br = 0;
        buf_count_ = buffer_count;
        buf_size_ = buffer_size;
        group_ = 0;
        buf_ring_ = io_uring_setup_buf_ring(&ring_, buf_count_, group_, 0, &br);
        if (!buf_ring_)
            throw std::system_error(sys_error(-br), "io_uring_setup_buf_ring");
        bufs_ = static_cast<char*>(std::aligned_alloc(4096, (size_t) buf_count_ * buf_size_));
        if (!bufs_)
            throw std::bad_alloc();
        const int mask = io_uring_buf_ring_mask(buf_count_);
        for (unsigned i = 0; i < buf_count_; ++i)
            io_uring_buf_ring_add(buf_ring_, bufs_ + (size_t) i * buf_size_, buf_size_, (uint16_t) i, mask, (int) i);
        io_uring_buf_ring_advance(buf_ring_, (int) buf_count_);

        files_ok_ = io_uring_register_files_sparse(&ring_, file_slots) == 0;
        if (files_ok_) {
            free_slots_.reserve(file_slots);
            for (int i = (int) file_slots - 1; i >= 0; --i)
                free_slots_.push_back(i);
        }
        arm_wake();
    }

    void context::teardown() {
        dying_.store(true, std::memory_order_release);
        // what's left holds sessions, whose sockets post here. Those are dropped now
        std::vector<task> drop;
        {
            barch::lock_guard lk(remote_mutex_);
            drop.swap(remote_);
            remote_count_.store(0);
        }
        drop.clear();
        local_.clear();
        auto timers = std::move(timers_);
        timers_.clear();
        for (auto& [_, t] : timers) {
            t->armed = false;
            t->h = nullptr;
        }
        timers.clear();
        // an op still out holds its socket and handler. The ring goes, so do they
        while (live_) {
            op* o = live_;
            untrack(o);
            delete o;
        }
        if (buf_ring_) {
            io_uring_free_buf_ring(&ring_, buf_ring_, buf_count_, group_);
            buf_ring_ = nullptr;
        }
        io_uring_queue_exit(&ring_);
        ring_ok_ = false;
        std::free(bufs_);
        bufs_ = nullptr;
    }

    void context::arm_wake() {
        auto* sqe = get_sqe();
        io_uring_prep_read(sqe, wake_fd_, &wake_.value, sizeof(wake_.value), 0);
        io_uring_sqe_set_data(sqe, &wake_);
    }

    io_uring_sqe* context::get_sqe() {
        auto* sqe = io_uring_get_sqe(&ring_);
        if (sqe) return sqe;
        for (int tries = 0; tries < 4; ++tries) {
            int r = io_uring_submit(&ring_);
            if (r == -EINTR) continue;
            sqe = io_uring_get_sqe(&ring_);
            if (sqe) return sqe;
            if (r == -EBUSY || r == -EAGAIN || r == 0) {
                reap();
                sqe = io_uring_get_sqe(&ring_);
                if (sqe) return sqe;
            } else if (r < 0) {
                throw std::system_error(sys_error(-r), "io_uring_submit");
            }
        }
        throw std::runtime_error("io_uring submission queue full");
    }

    void context::track(op* o) {
        o->prev = nullptr;
        o->next = live_;
        if (live_) live_->prev = o;
        live_ = o;
    }

    void context::untrack(op* o) {
        if (o->prev) o->prev->next = o->next;
        else live_ = o->next;
        if (o->next) o->next->prev = o->prev;
        o->prev = o->next = nullptr;
    }

    void context::give_back(uint16_t bid) {
        io_uring_buf_ring_add(buf_ring_, bufs_ + (size_t) bid * buf_size_, buf_size_, bid,
                              io_uring_buf_ring_mask(buf_count_), (int) returned_);
        ++returned_;
    }

    void context::post(task t) {
        if (dying()) return;
        if (running_in_this_thread()) {
            local_.push_back(std::move(t));
            return;
        }
        {
            barch::lock_guard lk(remote_mutex_);
            remote_.push_back(std::move(t));
            remote_count_.fetch_add(1, std::memory_order_seq_cst);
        }
        // the loop says it's going to sleep before it looks at the count, and this
        // counts before it looks at sleeping: one of the two sees the other
        if (sleeping_.load(std::memory_order_seq_cst) && wake_fd_ >= 0) {
            uint64_t one = 1;
            [[maybe_unused]] auto w = ::write(wake_fd_, &one, sizeof(one));
        }
    }

    void context::stop() {
        stopping_.store(true, std::memory_order_seq_cst);
        if (wake_fd_ >= 0) {
            uint64_t one = 1;
            [[maybe_unused]] auto w = ::write(wake_fd_, &one, sizeof(one));
        }
    }

    void context::adopt(const std::shared_ptr<sock_state>& s) {
        if (s->registered || s->closed) return;
        s->registered = true;
        if (files_ok_ && !free_slots_.empty()) {
            const int slot = free_slots_.back();
            int fd = s->fd.load(std::memory_order_relaxed);
            if (io_uring_register_files_update(&ring_, (unsigned) slot, &fd, 1) == 1) {
                free_slots_.pop_back();
                s->slot = slot;
            }
        }
    }

    void context::close_now(const std::shared_ptr<sock_state>& s) {
        if (s->closed) return;
        s->closed = true;
        if (s->recv) {
            auto* sqe = get_sqe();
            io_uring_prep_cancel(sqe, s->recv, 0);
            io_uring_sqe_set_data(sqe, nullptr);
            s->recv_cancelling = true;
        }
        // the cancel goes in before the fd goes. Ops already in the kernel hold
        // their own reference to the file
        io_uring_submit(&ring_);
        if (s->slot >= 0) {
            int none = -1;
            io_uring_register_files_update(&ring_, (unsigned) s->slot, &none, 1);
            free_slots_.push_back(s->slot);
            s->slot = -1;
        }
        int fd = s->fd.exchange(-1);
        if (fd >= 0)
            ::close(fd);
        s->rh = nullptr;
    }

    void context::arm_recv(const std::shared_ptr<sock_state>& s) {
        if (s->recv || s->closed) return;
        auto* sqe = get_sqe();
        io_uring_prep_recv_multishot(sqe, 0, nullptr, 0, 0);
        set_target(sqe, *s);
        sqe->flags |= IOSQE_BUFFER_SELECT;
        sqe->buf_group = group_;
        auto* o = new recv_op(s);
        track(o);
        io_uring_sqe_set_data(sqe, o);
        s->recv = o;
    }

    void context::add_timer(const std::shared_ptr<timer_state>& t) {
        if (t->armed) remove_timer(*t);
        t->at = timers_.emplace(t->when, t);
        t->armed = true;
    }

    void context::remove_timer(timer_state& t) {
        if (!t.armed) return;
        timers_.erase(t.at);
        t.armed = false;
    }

    void context::run_tasks() {
        if (remote_count_.load(std::memory_order_acquire)) {
            std::vector<task> got;
            {
                barch::lock_guard lk(remote_mutex_);
                got.swap(remote_);
                remote_count_.store(0, std::memory_order_relaxed);
            }
            // remote work before what this thread queued since: it was asked first
            got.insert(got.end(), std::make_move_iterator(local_.begin()), std::make_move_iterator(local_.end()));
            local_.clear();
            local_.swap(got);
        }
        if (local_.empty()) return;
        std::vector<task> now;
        now.swap(local_);
        for (auto& t : now) {
            if (stopping_.load(std::memory_order_relaxed)) break;
            t();
        }
    }

    void context::fire_timers() {
        if (timers_.empty()) return;
        const auto now = std::chrono::steady_clock::now();
        while (!timers_.empty() && timers_.begin()->first <= now) {
            auto t = timers_.begin()->second;
            timers_.erase(timers_.begin());
            t->armed = false;
            auto h = std::move(t->h);
            t->h = nullptr;
            if (h) h({});
        }
    }

    void context::reap() {
        struct done_t { void* ud; int res; uint32_t flags; };
        io_uring_cqe* cqes[256];
        done_t done[256];
        struct flush_returned {
            context& ctx;
            ~flush_returned() {
                if (ctx.returned_) {
                    io_uring_buf_ring_advance(ctx.buf_ring_, (int) ctx.returned_);
                    ctx.returned_ = 0;
                }
            }
        };
        for (;;) {
            const unsigned n = io_uring_peek_batch_cqe(&ring_, cqes, 256);
            if (n == 0) break;
            for (unsigned i = 0; i < n; ++i)
                done[i] = {io_uring_cqe_get_data(cqes[i]), cqes[i]->res, cqes[i]->flags};
            io_uring_cq_advance(&ring_, n);
            {
                flush_returned flush{*this};
                for (unsigned i = 0; i < n; ++i) {
                    auto* o = static_cast<op*>(done[i].ud);
                    if (!o) continue;
                    if (o->complete(*this, done[i].res, done[i].flags) && o != &wake_) {
                        untrack(o);
                        delete o;
                    }
                }
            }
            if (n < 256) break;
        }
    }

    void context::run() {
        owner_.store(std::this_thread::get_id(), std::memory_order_release);
        setup();
        while (!stopping_.load(std::memory_order_acquire)) {
            run_tasks();
            fire_timers();
            if (stopping_.load(std::memory_order_acquire)) break;
            if (!local_.empty() || remote_count_.load(std::memory_order_acquire)) {
                io_uring_submit_and_get_events(&ring_);
                reap();
                continue;
            }
            sleeping_.store(true, std::memory_order_seq_cst);
            if (remote_count_.load(std::memory_order_seq_cst) || stopping_.load()) {
                sleeping_.store(false, std::memory_order_relaxed);
                continue;
            }
            io_uring_cqe* cqe = nullptr;
            if (timers_.empty()) {
                io_uring_submit_and_wait(&ring_, 1);
            } else {
                auto wait = timers_.begin()->first - std::chrono::steady_clock::now();
                if (wait < std::chrono::nanoseconds(0)) wait = std::chrono::nanoseconds(0);
                const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(wait).count();
                __kernel_timespec ts{};
                ts.tv_sec = ns / 1000000000;
                ts.tv_nsec = ns % 1000000000;
                io_uring_submit_and_wait_timeout(&ring_, &cqe, 1, &ts, nullptr);
            }
            sleeping_.store(false, std::memory_order_relaxed);
            reap();
        }
        teardown();
        owner_.store(std::thread::id{}, std::memory_order_release);
    }

    // ---- sock_state, socket ----

    sock_state::~sock_state() {
        int f = fd.exchange(-1);
        if (f >= 0)
            ::close(f);
    }

    socket::socket(context& c, int fd, int family) : st_(std::make_shared<sock_state>(c, fd, family)), ctx_(&c) {
        auto s = st_;
        c.post([s] { s->ctx.adopt(s); });
    }

    socket::~socket() {
        if (!st_) return;
        auto s = std::move(st_);
        if (s->ctx.running_in_this_thread()) {
            s->ctx.close_now(s);
            return;
        }
        // posted, so the ring and the file table are only touched by their thread.
        // If the context is gone, ~sock_state closes the fd
        s->ctx.post([s] { s->ctx.close_now(s); });
    }

    void socket::shutdown(asio::socket_base::shutdown_type how, std::error_code& ec) {
        ec.clear();
        const int fd = native_handle();
        if (fd < 0) {
            ec = asio::error::make_error_code(asio::error::bad_descriptor);
            return;
        }
        if (::shutdown(fd, (int) how) != 0)
            ec = sys_error(errno);
    }

    void socket::cancel(std::error_code& ec) {
        ec.clear();
        auto s = st_;
        if (!s) return;
        s->ctx.post([s] {
            if (!s->rh) return;
            auto h = std::move(s->rh);
            s->rh = nullptr;
            h(aborted(), 0);
        });
    }

    void socket::async_read_some(const asio::mutable_buffer& b, io_handler h) {
        auto s = st_;
        auto start = [s, buf = (char*) b.data(), len = b.size(), h = std::move(h)]() mutable {
            auto& ctx = s->ctx;
            if (s->closed) {
                ctx.post([h = std::move(h)] { h(aborted(), 0); });
                return;
            }
            if (s->pending_size() > 0) {
                // what came in earlier. Handed over from the loop, never from here
                size_t take = std::min(len, s->pending_size());
                memcpy(buf, s->pending.data() + s->pending_at, take);
                s->pending_at += take;
                if (s->pending_at == s->pending.size()) {
                    s->pending.clear();
                    s->pending_at = 0;
                } else if (s->pending_at > s->pending.size() / 2) {
                    s->pending.erase(s->pending.begin(), s->pending.begin() + (long) s->pending_at);
                    s->pending_at = 0;
                }
                if (!s->recv && !s->read_error && s->pending_size() < pending_cap / 2)
                    ctx.arm_recv(s);
                ctx.post([h = std::move(h), take] { h({}, take); });
                return;
            }
            if (s->read_error) {
                ctx.post([h = std::move(h), e = s->read_error] { h(e, 0); });
                return;
            }
            s->rbuf = buf;
            s->rlen = len;
            s->rh = std::move(h);
            if (!s->recv)
                ctx.arm_recv(s);
        };
        // a read is never finished inside its own call: start() posts what it
        // finishes, so it can run here on the home thread
        if (s->ctx.running_in_this_thread()) start();
        else s->ctx.post(std::move(start));
    }

    void socket::async_write_some(const asio::const_buffer& b, io_handler h) {
        auto s = st_;
        auto start = [s, data = (const char*) b.data(), n = b.size(), h = std::move(h)]() mutable {
            if (s->closed) {
                s->ctx.post([h = std::move(h)] { h(aborted(), 0); });
                return;
            }
            auto* o = new send_op(s, data, n, false, std::move(h));
            s->ctx.track(o);
            o->submit(s->ctx);
        };
        if (s->ctx.running_in_this_thread()) start();
        else s->ctx.post(std::move(start));
    }

    void socket::async_write(const void* data, size_t n, io_handler h) {
        auto s = st_;
        auto start = [s, data = (const char*) data, n, h = std::move(h)]() mutable {
            if (s->closed) {
                s->ctx.post([h = std::move(h)] { h(aborted(), 0); });
                return;
            }
            auto* o = new send_op(s, data, n, true, std::move(h));
            s->ctx.track(o);
            o->submit(s->ctx);
        };
        if (s->ctx.running_in_this_thread()) {
            // the send is only started here. Its handler runs from the loop
            start();
            return;
        }
        s->ctx.post(std::move(start));
    }

    // ---- timer ----

    timer::~timer() {
        cancel();
    }

    void timer::expires_after(std::chrono::steady_clock::duration d) {
        auto t = t_;
        const auto when = std::chrono::steady_clock::now() + d;
        auto f = [t, when] {
            auto& ctx = t->ctx;
            ctx.remove_timer(*t);
            t->when = when;
            if (t->h) {
                auto h = std::move(t->h);
                t->h = nullptr;
                ctx.post([h = std::move(h)] { h(aborted()); });
            }
        };
        if (t->ctx.running_in_this_thread()) f();
        else t->ctx.post(std::move(f));
    }

    void timer::async_wait(wait_handler h) {
        auto t = t_;
        auto f = [t, h = std::move(h)]() mutable {
            if (t->h) {
                auto old = std::move(t->h);
                t->h = nullptr;
                t->ctx.post([old = std::move(old)] { old(aborted()); });
            }
            t->h = std::move(h);
            t->ctx.add_timer(t);
        };
        if (t->ctx.running_in_this_thread()) f();
        else t->ctx.post(std::move(f));
    }

    void timer::cancel() {
        auto t = t_;
        auto f = [t] {
            auto& ctx = t->ctx;
            ctx.remove_timer(*t);
            if (t->h) {
                auto h = std::move(t->h);
                t->h = nullptr;
                ctx.post([h = std::move(h)] { h(aborted()); });
            }
        };
        if (t->ctx.running_in_this_thread()) f();
        else t->ctx.post(std::move(f));
    }
}

namespace {
    std::string addr_text(const sockaddr_storage& ss, socklen_t len) {
        char buf[INET6_ADDRSTRLEN] = {};
        if (ss.ss_family == AF_INET) {
            auto* a = reinterpret_cast<const sockaddr_in*>(&ss);
            inet_ntop(AF_INET, &a->sin_addr, buf, sizeof(buf));
            return std::string(buf) + ":" + std::to_string(ntohs(a->sin_port));
        }
        if (ss.ss_family == AF_INET6) {
            auto* a = reinterpret_cast<const sockaddr_in6*>(&ss);
            inet_ntop(AF_INET6, &a->sin6_addr, buf, sizeof(buf));
            return std::string(buf) + ":" + std::to_string(ntohs(a->sin6_port));
        }
        if (ss.ss_family == AF_UNIX) {
            auto* a = reinterpret_cast<const sockaddr_un*>(&ss);
            const size_t max = len > offsetof(sockaddr_un, sun_path) ? len - offsetof(sockaddr_un, sun_path) : 0;
            return {a->sun_path, strnlen(a->sun_path, max)};
        }
        return {};
    }
}

std::string remote_address_off(const barch::uring::socket& sock) {
    sockaddr_storage ss{};
    socklen_t len = sizeof(ss);
    const int fd = sock.native_handle();
    if (fd < 0 || getpeername(fd, reinterpret_cast<sockaddr*>(&ss), &len) != 0)
        throw std::system_error(errno, std::system_category(), "getpeername");
    return addr_text(ss, len);
}

std::string local_address_off(const barch::uring::socket& sock) {
    sockaddr_storage ss{};
    socklen_t len = sizeof(ss);
    const int fd = sock.native_handle();
    // asio's unix socket version gives the peer's path here too
    const int r = sock.family() == AF_UNIX
                      ? getpeername(fd, reinterpret_cast<sockaddr*>(&ss), &len)
                      : getsockname(fd, reinterpret_cast<sockaddr*>(&ss), &len);
    if (fd < 0 || r != 0)
        throw std::system_error(errno, std::system_category(), "getsockname");
    return addr_text(ss, len);
}

#endif
