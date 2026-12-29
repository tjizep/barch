//
// An io_uring stack for RESP sessions, beside asio - TODO 1024.
//

#ifndef BARCH_URING_IO_H
#define BARCH_URING_IO_H

// liburing's headers are on the include path when the build fetched it
#if defined(__linux__) && defined(__has_include)
#if __has_include(<liburing.h>)
#define BARCH_URING 1
#endif
#endif

#ifdef BARCH_URING

// asio first: its moodycamel queue has a BLOCK_SIZE the kernel headers define
#include "../thread_safety.h"
#include "asio_includes.h"
#include <liburing.h>
// linux/fs.h defines it, and it is a member name in moodycamel and others
#ifdef BLOCK_SIZE
#undef BLOCK_SIZE
#endif
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

/*
 * One context is one ring and one thread. A session's socket and timer belong to
 * one context, and every handler they complete runs on its thread, as with an asio
 * io_context run by one thread.
 *
 * The ring is set up for one thread: SINGLE_ISSUER and DEFER_TASKRUN. Completions
 * are only made when the thread asks for them, so the kernel never interrupts it.
 * Reads are one multishot receive per socket into a ring of provided buffers, so a
 * socket that is read costs no submission after the first. Sockets sit in a table
 * of registered files, so no operation looks the fd up.
 *
 * Other threads hand work over with post(). It goes on a locked queue, and an
 * eventfd wakes the ring only when its thread is asleep or about to be.
 *
 * Handlers are never called from the call that starts the operation. They run from
 * the loop, as asio's do.
 */
namespace barch::uring {
    class context;
    struct sock_state;
    struct timer_state;

    using task = std::function<void()>;
    using io_handler = std::function<void(std::error_code, size_t)>;
    using wait_handler = std::function<void(std::error_code)>;

    /** one submission's user_data. Deleted on its last completion */
    struct op {
        op* prev{nullptr};
        op* next{nullptr};
        virtual ~op() = default;
        /** true when this was the last completion for it */
        virtual bool complete(context& ctx, int res, uint32_t flags) = 0;
    };

    /** can this process make a ring at all? io_uring can be off by sysctl or seccomp */
    bool available(std::string& why);

    class context {
    public:
        explicit context(unsigned entries = 1024);
        ~context();
        context(const context&) = delete;
        context& operator=(const context&) = delete;

        /** run the loop on this thread until stop(). The ring is made here */
        void run();
        /** any thread */
        void stop();
        /** run `t` on this context's thread, later. Any thread */
        void post(task t);
        [[nodiscard]] bool running_in_this_thread() const {
            return owner_.load(std::memory_order_acquire) == std::this_thread::get_id();
        }

        // ---- for socket and timer, on this context's thread only ----
        io_uring_sqe* get_sqe();
        void track(op* o);
        void untrack(op* o);
        void adopt(const std::shared_ptr<sock_state>& s);
        void close_now(const std::shared_ptr<sock_state>& s);
        void arm_recv(const std::shared_ptr<sock_state>& s);
        void add_timer(const std::shared_ptr<timer_state>& t);
        void remove_timer(timer_state& t);
        void give_back(uint16_t bid);
        [[nodiscard]] const char* buffer(uint16_t bid) const {
            return bufs_ + (size_t) bid * buf_size_;
        }
        [[nodiscard]] bool dying() const { return dying_.load(std::memory_order_acquire); }
        [[nodiscard]] uint16_t group() const { return group_; }

    private:
        struct wake_op : op {
            uint64_t value{0};
            bool complete(context& ctx, int res, uint32_t flags) override;
        };
        friend struct wake_op;
        void setup();
        void arm_wake();
        void run_tasks();
        void fire_timers();
        void reap();
        void teardown();
        [[nodiscard]] bool has_local() const { return !local_.empty(); }

        unsigned entries_;
        io_uring ring_{};
        bool ring_ok_{false};
        std::atomic<std::thread::id> owner_{};
        std::atomic<bool> stopping_{false};
        std::atomic<bool> sleeping_{false};
        std::atomic<bool> dying_{false};
        int wake_fd_{-1};
        int wake_err_{0};
        wake_op wake_{};

        barch::mutex remote_mutex_{};
        std::vector<task> remote_ BARCH_GUARDED_BY(remote_mutex_){};
        std::atomic<size_t> remote_count_{0};
        std::vector<task> local_{};

        std::multimap<std::chrono::steady_clock::time_point, std::shared_ptr<timer_state>> timers_{};

        io_uring_buf_ring* buf_ring_{nullptr};
        char* bufs_{nullptr};
        unsigned buf_count_{0};
        unsigned buf_size_{0};
        unsigned returned_{0};
        uint16_t group_{0};

        bool files_ok_{false};
        std::vector<int> free_slots_{};

        op* live_{nullptr};
    };

    /** a connected stream socket, owned. The fd is closed on its context's thread */
    struct sock_state : std::enable_shared_from_this<sock_state> {
        sock_state(context& c, int fd, int family) : ctx(c), fd(fd), family(family) {}
        ~sock_state();
        context& ctx;
        std::atomic<int> fd;
        int family;
        int slot{-1};
        bool closed{false};
        bool registered{false};
        // the read side - this context's thread only
        std::vector<char> pending{};
        size_t pending_at{0};
        std::error_code read_error{};
        op* recv{nullptr};
        bool recv_cancelling{false};
        char* rbuf{nullptr};
        size_t rlen{0};
        io_handler rh{};
        [[nodiscard]] size_t pending_size() const { return pending.size() - pending_at; }
    };

    class socket {
    public:
        socket(context& c, int fd, int family);
        socket(socket&& other) noexcept : st_(std::move(other.st_)), ctx_(other.ctx_) {}
        socket& operator=(socket&&) = delete;
        socket(const socket&) = delete;
        ~socket();

        /** the context, so a timer can be made from it as an asio timer is from an executor */
        [[nodiscard]] context& get_executor() const { return *ctx_; }
        socket& lowest_layer() { return *this; }
        [[nodiscard]] const socket& lowest_layer() const { return *this; }
        [[nodiscard]] int native_handle() const { return st_ ? st_->fd.load(std::memory_order_relaxed) : -1; }
        [[nodiscard]] bool is_open() const { return native_handle() >= 0; }
        [[nodiscard]] int family() const { return st_ ? st_->family : 0; }
        void shutdown(asio::socket_base::shutdown_type how, std::error_code& ec);
        void cancel(std::error_code& ec);

        void async_read_some(const asio::mutable_buffer& b, io_handler h);
        void async_write_some(const asio::const_buffer& b, io_handler h);
        /** the whole buffer, or an error: asio::async_write's terms */
        void async_write(const void* data, size_t n, io_handler h);

    private:
        std::shared_ptr<sock_state> st_;
        context* ctx_;
    };

    struct timer_state : std::enable_shared_from_this<timer_state> {
        explicit timer_state(context& c) : ctx(c) {}
        context& ctx;
        std::chrono::steady_clock::time_point when{};
        wait_handler h{};
        bool armed{false};
        std::multimap<std::chrono::steady_clock::time_point, std::shared_ptr<timer_state>>::iterator at{};
    };

    /** the part of asio::steady_timer a session uses */
    class timer {
    public:
        explicit timer(context& c) : t_(std::make_shared<timer_state>(c)) {}
        ~timer();
        timer(const timer&) = delete;
        timer& operator=(const timer&) = delete;
        void expires_after(std::chrono::steady_clock::duration d);
        void async_wait(wait_handler h);
        void cancel();
    private:
        std::shared_ptr<timer_state> t_;
    };
}

std::string remote_address_off(const barch::uring::socket& sock);
std::string local_address_off(const barch::uring::socket& sock);

#endif
#endif //BARCH_URING_IO_H
