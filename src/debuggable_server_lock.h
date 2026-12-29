//
// Created by test on 8/20/26.
//

#ifndef BARCH_DEBUGGABLE_SERVER_LOCK_H
#define BARCH_DEBUGGABLE_SERVER_LOCK_H
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "test_jitter.h"

#ifdef BARCH_LOCK_DEBUG
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
#ifdef __linux__
#include <unistd.h>
#include <sys/syscall.h>
#ifdef __GLIBC__
#include <execinfo.h>
#endif
#endif
#if __has_include(<stacktrace>) && __cplusplus >= 202302L
#include <stacktrace>
#define HAS_NATIVE_STACKTRACE 1
#endif
#endif

struct alignas(64) CoreReaderSlot {
    std::atomic<int32_t> reader_count{0};
#ifdef BARCH_LOCK_DEBUG
    std::atomic<uint32_t> last_tid{0};
#endif
};

#ifdef BARCH_LOCK_DEBUG
// Write-path diagnostics only. Not over-aligned: shards are malloc'd.
struct LockDiagnostics {
    std::atomic<std::thread::id> active_writer_id{};
    std::atomic<std::thread::id> active_upgrader_id{};
    std::atomic<uint32_t> writer_tid{0};
    std::atomic<int64_t> writer_since_ns{0};
    static constexpr int max_frames = 24;
    void* writer_frames[max_frames]{};
    std::atomic<int> writer_nframes{0};
};
#endif

/**
 * Reader/writer lock with per-thread reader slots. Upgradable holds are
 * readers plus the exclusive right to become unique later, so compress
 * can run without blocking other readers and without letting a writer
 * replace the value. Timeout dumps, labels, and writer backtraces are
 * compiled in when BARCH_LOCK_DEBUG is defined.
 */
/*
 * Teaching TSan about this latch - TODO 225.
 *
 * Writer against writer is excluded by upgrade_write_mtx, a std::timed_mutex,
 * and every acquire of it goes through try_lock_until - which libstdc++ turns
 * into pthread_mutex_clocklock, the one call in that family TSan has no
 * interceptor for (it does intercept timedlock, which this comment used to
 * blame - see TODO 334). It saw the unlock and never the lock, so it built no
 * happens-before between two
 * writers and reports every pair of write-locked critical sections touching the
 * same memory as a data race. That is where TODO 225 came from: both sides held
 * this shard's write lock, and the report was still real from TSan's point of
 * view because it could not see either acquire.
 *
 * So every acquire releases and acquires on `this`: a release before the latch
 * is given up, an acquire once it is held. That is the edge TSan was missing.
 * Two readers end up ordered against each other as well, which costs nothing -
 * a pair of readers cannot race by definition - and writer against writer and
 * writer against reader, which are the pairs that matter, come out right.
 *
 * The __tsan_mutex_* family models a reader-writer lock properly and was tried
 * first. It does not survive this lock: pre_unlock/post_unlock have to bracket
 * the release with no other synchronisation between them, and unlock() takes
 * cv_mtx and notifies inside that window, which trips
 * `CHECK failed: "((thr->ignore_sync)) > ((0))"` in the TSan runtime. DONE 211
 * dismissed __tsan_acquire/__tsan_release as "a binary synch, not a
 * reader-writer lock" - true, and it does not matter here.
 *
 * ci/tsan.supp still hides the inner pthread mutex's unbalanced unlock, since
 * that half of it is unchanged.
 */
#if defined(__has_feature)
#  if __has_feature(thread_sanitizer)
#    define BARCH_TSAN_BUILD 1
#  endif
#endif
#if defined(__SANITIZE_THREAD__)
#  define BARCH_TSAN_BUILD 1
#endif
#ifdef BARCH_TSAN_BUILD
#include <sanitizer/tsan_interface.h>
#define BARCH_TSAN_ACQUIRE(p) __tsan_acquire((void*)(p))
#define BARCH_TSAN_RELEASE(p) __tsan_release((void*)(p))
/*
 * Tell TSan about a timed acquire of upgrade_write_mtx - TODO 334.
 *
 * libstdc++ implements try_lock_for/try_lock_until with pthread_mutex_clocklock
 * (steady_clock, and _GLIBCXX_USE_PTHREAD_MUTEX_CLOCKLOCK is on here), and the
 * TSan runtime has no interceptor for it: `nm -D libtsan.so.2` has
 * pthread_mutex_lock, trylock, timedlock and unlock, and no clocklock. So the
 * acquire is invisible and every later unlock of that mutex is reported as
 * "unlock of an unlocked mutex". These two say what the missing interceptor
 * would have said.
 *
 * Both are needed, in this order, on every path: pre_lock opens an ignore-sync
 * region that post_lock closes, so a post_lock on its own kills the process on
 * a CHECK in ThreadIgnoreSyncEnd. A failed acquire still has to be posted, with
 * the try_lock_failed flag, or the region stays open.
 *
 * The legacy AnnotateRWLock* annotations were tried first and do nothing for
 * this: they describe a lock at the address given, and the unbalanced unlock is
 * on the pthread mutex inside upgrade_write_mtx, which is a different object.
 * Measured in a toy either way - see TODO 334 for the numbers.
 */
#define BARCH_TSAN_MUTEX_PRE_TRY(m) \
    __tsan_mutex_pre_lock((void*)&(m), __tsan_mutex_try_lock)
#define BARCH_TSAN_MUTEX_POST_TRY(m, ok) \
    __tsan_mutex_post_lock((void*)&(m), \
        (ok) ? __tsan_mutex_try_lock \
             : (__tsan_mutex_try_lock | __tsan_mutex_try_lock_failed), 1)
#else
#define BARCH_TSAN_ACQUIRE(p) ((void)0)
#define BARCH_TSAN_RELEASE(p) ((void)0)
#define BARCH_TSAN_MUTEX_PRE_TRY(m) ((void)0)
#define BARCH_TSAN_MUTEX_POST_TRY(m, ok) ((void)0)
#endif

class debuggable_server_lock {
public:
    // DEPENDS takes every shard of two spaces, then storage_release
    // nested-shared-locks the source again. 16 hid most of the list.
    static constexpr int max_held = 2048;
#ifdef BARCH_LOCK_DEBUG
    static constexpr int label_cap = 80;
    static constexpr auto dump_every = std::chrono::seconds(15);
#endif

    struct hold_rec {
        const debuggable_server_lock* lk;
        char mode;
        int rec;
    };

private:
    std::vector<CoreReaderSlot> core_slots;
    std::timed_mutex upgrade_write_mtx;
    std::atomic<bool> write_intent{false};

    std::mutex cv_mtx;
    std::condition_variable cv;
    /*
     * Readers waiting on cv for write_intent to clear, counted under cv_mtx.
     * unlock() takes cv_mtx and notifies only when this isn't 0. A fill has
     * no such reader, and the mutex and broadcast were 5% of it - TODO 865.
     *
     * Both sides are seq_cst, so either the reader's predicate sees
     * write_intent false or the writer sees the count and notifies under the
     * mutex the reader holds until it waits.
     */
    std::atomic<uint32_t> intent_waiters{0};
    /*
     * One more for each exclusive hold, counted in unlock(), which every one passes
     * through, upgrades included - TODO 969. A reader that saw it under a shared hold
     * and sees it again under a later one knows nothing moved in between.
     */
    std::atomic<uint64_t> epoch_{0};
    struct waiting_on_intent {
        std::atomic<uint32_t>& n;
        explicit waiting_on_intent(std::atomic<uint32_t>& n) : n(n) { n.fetch_add(1, std::memory_order_seq_cst); }
        ~waiting_on_intent() { n.fetch_sub(1, std::memory_order_seq_cst); }
    };
    size_t num_slots{1};
    mutable std::atomic<size_t> slot_ticket{0};
    /*
     * How far readers_drained() has to look: one past the highest slot any
     * thread has ever claimed, never lowered.
     *
     * num_slots is hardware_concurrency() * 4 - 64 on a 16 core box - and every
     * slot is its own cache line, so scanning all of them on each write lock
     * costs 64 cache misses whether or not a reader exists. The threads that
     * actually take this lock are the service threads, so in practice a handful
     * of slots are ever in use. See TODO 192.
     */
    mutable std::atomic<size_t> slots_used{0};

#ifdef BARCH_LOCK_DEBUG
    char label_[label_cap]{"(unnamed)"};
    LockDiagnostics diags;
    static inline std::atomic<uint32_t> dump_seq{0};
#endif

    /*
     * The per thread state, behind getters - TODO 337.
     *
     * These were `static inline thread_local` data members. A block scope
     * `thread_local` inside a function is initialised on first use in each
     * thread, with a guard the compiler manages; a class scope one relies on the
     * module's TLS image being in place for every thread that touches it, which
     * is a weaker thing to depend on in a library that python dlopens and that
     * threads may already exist before.
     *
     * `held` and `held_n` are worth more care than the slot index, because they
     * are not bookkeeping: `our_hold()` and `holds_this_shared()` read them to
     * decide whether this thread already holds this lock, and the acquire and
     * release paths branch on the answer. A thread that read them wrongly could
     * skip an acquire and then release - which is an unbalanced unlock, and an
     * unbalanced unlock is what CI reported. That is a mechanism rather than a
     * proof: these are POD with constant initialisers, so the standard already
     * promises the values, and the report has never reproduced locally. The
     * getters cost nothing measurable and remove the question.
     */
    static int& tls_slot() noexcept {
        thread_local int slot = -1;
        return slot;
    }
    static hold_rec* held() noexcept {
        thread_local hold_rec recs[max_held]{};
        return recs;
    }
    static int& held_n() noexcept {
        thread_local int n = 0;
        return n;
    }

    size_t slot() const noexcept {
        int s = tls_slot();
        if (s < 0) {
            s = static_cast<int>(slot_ticket.fetch_add(1, std::memory_order_relaxed) % num_slots);
            tls_slot() = s;
        }
        /*
         * Every call, not only the first: tls_slot is one index per thread for
         * all locks, so a thread that took slot 40 from another lock arrives
         * here with it already set and this lock has never heard of slot 40.
         * Publishing only on the claim left that reader outside the range its
         * writers scan, and they took the lock on top of it.
         *
         * seq_cst, and ahead of the caller's reader_count increment, which is
         * what makes the shorter scan safe: a reader that gets past its
         * write_intent check ordered this store before the writer's
         * write_intent store, so the writer's load sees a bound covering that
         * reader's slot. A reader that does not get past it backs off instead.
         * Only ever raised. See TODO 192.
         */
        const size_t want = static_cast<size_t>(s) % num_slots + 1;
        size_t seen = slots_used.load(std::memory_order_seq_cst);
        while (seen < want &&
               !slots_used.compare_exchange_weak(seen, want, std::memory_order_seq_cst,
                                                 std::memory_order_seq_cst)) {
        }
        return static_cast<size_t>(s) % num_slots;
    }

    bool holds_this_shared() const noexcept {
        for (int i = held_n() - 1; i >= 0; --i) {
            if (held()[i].lk == this && (held()[i].mode == 'R' || held()[i].mode == 'U'))
                return true;
        }
        return false;
    }

    char our_hold() const noexcept {
        for (int i = held_n() - 1; i >= 0; --i) {
            if (held()[i].lk == this)
                return held()[i].mode;
        }
        return 0;
    }

    void strip_our_holds() noexcept {
        int w = 0;
        for (int i = 0; i < held_n(); ++i) {
            if (held()[i].lk != this) {
                held()[w++] = held()[i];
            } else {
                // dropped, so released - and `set_our_hold` strips before it
                // pushes, which is what makes an upgrade come out as
                // released-as-reader followed by acquired-as-writer
            }
        }
        held_n() = w;
    }

    void set_our_hold(char mode) noexcept {
        strip_our_holds();
        push_hold(mode);
    }

    void bump_reader_hold() noexcept {
        for (int i = held_n() - 1; i >= 0; --i) {
            if (held()[i].lk == this && (held()[i].mode == 'R' || held()[i].mode == 'U')) {
                ++held()[i].rec;
                return;
            }
        }
        push_hold('R');
    }

    void take_upgradable_reader() noexcept {
        const size_t s = slot();
        core_slots[s].reader_count.fetch_add(1, std::memory_order_seq_cst);
#ifdef BARCH_LOCK_DEBUG
        mark_reader(s);
#endif
        set_our_hold('U');
        BARCH_TSAN_ACQUIRE(this);
    }

    void push_hold(char mode) noexcept {
        for (int i = held_n() - 1; i >= 0; --i) {
            if (held()[i].lk == this && held()[i].mode == mode) {
                ++held()[i].rec;
                return;
            }
        }
        if (held_n() >= max_held)
            return;
        held()[held_n()].lk = this;
        held()[held_n()].mode = mode;
        held()[held_n()].rec = 1;
        ++held_n();
        // a fresh hold, so an acquire. 'U' is a reader as far as exclusion goes
    }

    // true when the outer hold is gone and the slot count should drop
    bool pop_hold() noexcept {
        for (int i = held_n() - 1; i >= 0; --i) {
            if (held()[i].lk != this)
                continue;
            if (--held()[i].rec > 0)
                return false;
            for (int j = i; j < held_n() - 1; ++j)
                held()[j] = held()[j + 1];
            --held_n();
            return true;
        }
        return true;
    }

    bool readers_drained() const noexcept {
        const size_t used = slots_used.load(std::memory_order_seq_cst);
        for (size_t i = 0; i < used; ++i) {
            if (core_slots[i].reader_count.load(std::memory_order_seq_cst) != 0)
                return false;
        }
        return true;
    }

    void backoff_reader(size_t s) noexcept {
        int32_t remaining = core_slots[s].reader_count.fetch_sub(1, std::memory_order_seq_cst) - 1;
        if (remaining == 0 && write_intent.load(std::memory_order_seq_cst)) {
            std::lock_guard<std::mutex> lock(cv_mtx);
            cv.notify_all();
        }
    }

#ifdef BARCH_LOCK_DEBUG
    static uint32_t native_tid() noexcept {
        static thread_local uint32_t cached = 0;
        if (cached)
            return cached;
#ifdef __linux__
        cached = static_cast<uint32_t>(syscall(SYS_gettid));
#else
        cached = static_cast<uint32_t>(std::hash<std::thread::id>{}(std::this_thread::get_id()));
#endif
        return cached;
    }

    static int64_t now_ns() noexcept {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
    }

    static void fmt_ns(std::ostream& os, int64_t ns) {
        if (ns <= 0) {
            os << "n/a";
            return;
        }
        os << (ns / 1000000) << " ms";
    }

    void capture_writer_stack() noexcept {
        diags.writer_nframes.store(0, std::memory_order_relaxed);
#if defined(__linux__) && defined(__GLIBC__)
        int n = backtrace(diags.writer_frames, LockDiagnostics::max_frames);
        diags.writer_nframes.store(n, std::memory_order_relaxed);
#endif
    }

    void note_writer() noexcept {
        diags.active_writer_id.store(std::this_thread::get_id(), std::memory_order_relaxed);
        diags.writer_tid.store(native_tid(), std::memory_order_relaxed);
        diags.writer_since_ns.store(now_ns(), std::memory_order_relaxed);
        capture_writer_stack();
    }

    void clear_writer() noexcept {
        diags.active_writer_id.store(std::thread::id(), std::memory_order_relaxed);
        diags.writer_tid.store(0, std::memory_order_relaxed);
        diags.writer_since_ns.store(0, std::memory_order_relaxed);
        diags.writer_nframes.store(0, std::memory_order_relaxed);
    }

    void mark_reader(size_t s) noexcept {
        core_slots[s].last_tid.store(native_tid(), std::memory_order_relaxed);
    }

    void append_waiter_stack(std::ostream& os) const {
#ifdef HAS_NATIVE_STACKTRACE
        os << "--- waiter stack (C++23) ---\n" << std::stacktrace::current() << "\n";
#elif defined(__linux__) && defined(__GLIBC__)
        void* frames[LockDiagnostics::max_frames];
        int n = backtrace(frames, LockDiagnostics::max_frames);
        os << "--- waiter stack ---\n";
        if (char** syms = backtrace_symbols(frames, n)) {
            for (int i = 0; i < n; ++i)
                os << "  " << syms[i] << "\n";
            std::free(syms);
        } else {
            os << "  (backtrace_symbols failed, " << n << " frames)\n";
        }
#else
        os << "--- waiter stack unavailable ---\n";
#endif
    }

    void append_writer_stack(std::ostream& os) const {
        int n = diags.writer_nframes.load(std::memory_order_relaxed);
        os << "--- writer stack at acquire ---\n";
        if (n <= 0) {
            os << "  (none captured)\n";
            return;
        }
#if defined(__linux__) && defined(__GLIBC__)
        if (char** syms = backtrace_symbols(const_cast<void**>(diags.writer_frames), n)) {
            for (int i = 0; i < n; ++i)
                os << "  " << syms[i] << "\n";
            std::free(syms);
            return;
        }
#endif
        for (int i = 0; i < n; ++i)
            os << "  " << diags.writer_frames[i] << "\n";
    }

    void emit_dump(const std::string& text) const {
        std::cerr << text << std::flush;
        uint32_t seq = dump_seq.fetch_add(1, std::memory_order_relaxed) + 1;
        char path[160];
        std::snprintf(path, sizeof(path), "barch-lock-timeout-%u-%u-%u.txt",
                      static_cast<unsigned>(
#ifdef __linux__
                          getpid()
#else
                          0
#endif
                              ),
                      native_tid(), seq);
        if (FILE* f = std::fopen(path, "w")) {
            std::fwrite(text.data(), 1, text.size(), f);
            std::fclose(f);
            std::cerr << "[lock timeout dump also written to " << path << "]\n" << std::flush;
        }
    }

    template <typename Rep, typename Period>
    void log_if_slow_timeout(const std::chrono::duration<Rep, Period>& timeout_duration,
                             const char* phase, int64_t wait_start_ns) {
        if (timeout_duration < std::chrono::seconds(1))
            return;
        emit_dump(debug_snapshot(phase, wait_start_ns));
    }
#endif

public:
    /*
     * Whether this thread holds this latch for reading, so a lock_shared here only
     * reuses that hold - TODO 825. A walk that would hand the reads to other threads
     * does them itself then, since theirs could queue behind a writer.
     */
    /** read under a hold, so no writer is changing it - see epoch_ */
    uint64_t epoch() const noexcept {
        return epoch_.load(std::memory_order_relaxed);
    }

    bool held_shared_by_this_thread() const noexcept {
        return holds_this_shared();
    }
    /* whether a writer has said it wants in, so new readers wait - for a test knob */
    bool writer_waiting() const noexcept {
        return write_intent.load(std::memory_order_seq_cst);
    }
    /*
     * The latches this thread holds, up to `cap` of them, and how many it holds
     * in all. For the thread dump on a latch timeout - TODO 741. It only reads
     * this thread's own list and allocates nothing, so a signal handler can call it.
     */
    static int held_by_this_thread(const void** lks, char* modes, int cap) noexcept {
        const int n = held_n();
        for (int i = 0; i < n && i < cap; ++i) {
            lks[i] = held()[i].lk;
            modes[i] = held()[i].mode;
        }
        return n;
    }

    explicit debuggable_server_lock(size_t /*hierarchy_id*/ = 0) {
        // thread-pinned slots, not one per CPU. four readers on a 2-core
        // box otherwise share two atomics and look exclusive.
        // once: it reads sysfs each time, and a transaction's overlay makes a lock for
        // every allocator of every shard it has - TODO 710
        static const size_t cpus = std::thread::hardware_concurrency();
        size_t hw = cpus;
        if (hw == 0)
            hw = 1;
        num_slots = hw * 4;
        if (num_slots < 16)
            num_slots = 16;
        if (num_slots > 256)
            num_slots = 256;
        core_slots = std::vector<CoreReaderSlot>(num_slots);
        // so TSan has a lock to talk about, rather than learning of one at the
        // first annotation - TODO 334
    }

    ~debuggable_server_lock() {
    }

    debuggable_server_lock(const debuggable_server_lock&) = delete;
    debuggable_server_lock& operator=(const debuggable_server_lock&) = delete;

#ifdef BARCH_LOCK_DEBUG
    void set_label(std::string_view s) noexcept {
        size_t n = s.size();
        if (n >= label_cap)
            n = label_cap - 1;
        std::memcpy(label_, s.data(), n);
        label_[n] = 0;
    }

    const char* label() const noexcept { return label_; }

    std::string debug_snapshot(const char* phase = "snapshot", int64_t wait_start_ns = 0) const {
        int64_t now = now_ns();
        std::stringstream ss;
        ss << "\n==================================================\n";
        ss << "[LOCK TIMEOUT CRITICAL] " << phase << "\n";
        ss << "lock: " << label_ << "  this=" << static_cast<const void*>(this) << "\n";
        ss << "waiter tid: " << native_tid() << "  thread::id: " << std::this_thread::get_id() << "\n";
        if (wait_start_ns) {
            ss << "waiter waited: ";
            fmt_ns(ss, now - wait_start_ns);
            ss << "\n";
        }
        ss << "write_intent: " << write_intent.load(std::memory_order_relaxed) << "\n";

        auto wid = diags.active_writer_id.load();
        uint32_t wtid = diags.writer_tid.load(std::memory_order_relaxed);
        int64_t wsince = diags.writer_since_ns.load(std::memory_order_relaxed);
        if (wtid || wid != std::thread::id()) {
            ss << "writer tid: " << wtid << "  thread::id: " << wid << "  held for: ";
            fmt_ns(ss, wsince ? now - wsince : 0);
            ss << "\n";
        } else {
            ss << "writer: none\n";
        }
        auto uid = diags.active_upgrader_id.load();
        if (uid != std::thread::id())
            ss << "upgrader thread::id: " << uid << "\n";

        ss << "this thread already holds:\n";
        if (held_n() == 0)
            ss << "  (nothing)\n";
        for (int i = 0; i < held_n(); ++i) {
            const auto* h = held()[i].lk;
            ss << "  " << held()[i].mode << "  " << (h ? h->label() : "?")
               << "  " << static_cast<const void*>(h);
            if (held()[i].rec > 1)
                ss << "  rec=" << held()[i].rec;
            ss << "\n";
        }
        if (held_n() >= max_held)
            ss << "  (held list full, further locks were not recorded)\n";

        ss << "reader slots (count, last tid):\n";
        bool any = false;
        for (size_t i = 0; i < num_slots; ++i) {
            int32_t c = core_slots[i].reader_count.load(std::memory_order_relaxed);
            uint32_t tid = core_slots[i].last_tid.load(std::memory_order_relaxed);
            if (c == 0 && tid == 0)
                continue;
            any = true;
            ss << "  slot " << i << ": count=" << c << " last_tid=" << tid << "\n";
        }
        if (!any)
            ss << "  (all zero)\n";

        append_writer_stack(ss);
        append_waiter_stack(ss);
        ss << "==================================================\n";
        return ss.str();
    }
#else
    void set_label(std::string_view) noexcept {}
    const char* label() const noexcept { return ""; }
    std::string debug_snapshot(const char* = "snapshot", int64_t = 0) const { return {}; }
#endif

    // --- READ PATH ---
    // the test knob's spins go around the whole acquire - TODO 805
    template <typename Rep, typename Period>
    bool try_lock_shared_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        barch::test::lock_wait();
        const bool ok = take_shared_for(timeout_duration);
        if (ok)
            barch::test::lock_hold();
        return ok;
    }

    template <typename Rep, typename Period>
    bool take_shared_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        // nested shared on a lock this thread already holds must not wait
        // on write_intent: that is the DEPENDS / storage_release self-deadlock.
        if (holds_this_shared()) {
            bump_reader_hold();
            return true;
        }

        const size_t s = slot();
        core_slots[s].reader_count.fetch_add(1, std::memory_order_seq_cst);
#ifdef BARCH_LOCK_DEBUG
        mark_reader(s);
#endif
        if (!write_intent.load(std::memory_order_seq_cst)) {
            push_hold('R');
            BARCH_TSAN_ACQUIRE(this);
            return true;
        }
        backoff_reader(s);

        auto deadline = std::chrono::steady_clock::now() + timeout_duration;
#ifdef BARCH_LOCK_DEBUG
        int64_t started = now_ns();
#endif

        while (true) {
            core_slots[s].reader_count.fetch_add(1, std::memory_order_seq_cst);
#ifdef BARCH_LOCK_DEBUG
            mark_reader(s);
#endif

            if (!write_intent.load(std::memory_order_seq_cst)) {
                push_hold('R');
                BARCH_TSAN_ACQUIRE(this);
                return true;
            }

            backoff_reader(s);

            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
#ifdef BARCH_LOCK_DEBUG
                log_if_slow_timeout(timeout_duration, "Shared Read Acquisition", started);
#endif
                return false;
            }
#ifdef BARCH_LOCK_DEBUG
            auto slice = now + dump_every;
            if (slice > deadline)
                slice = deadline;
#else
            auto slice = deadline;
#endif

            std::unique_lock<std::mutex> lock(cv_mtx);
            waiting_on_intent waiting(intent_waiters);
            if (!cv.wait_until(lock, slice, [this] {
                    return !write_intent.load(std::memory_order_seq_cst);
                })) {
                if (std::chrono::steady_clock::now() >= deadline) {
#ifdef BARCH_LOCK_DEBUG
                    log_if_slow_timeout(timeout_duration, "Shared Read Acquisition", started);
#endif
                    return false;
                }
#ifdef BARCH_LOCK_DEBUG
                log_if_slow_timeout(dump_every, "Shared Read Acquisition", started);
#endif
            }
        }
    }

    template <class Clock, class Duration>
    bool try_lock_shared_until(const std::chrono::time_point<Clock, Duration>& abs) {
        auto now = Clock::now();
        if (abs <= now)
            return try_lock_shared();
        return try_lock_shared_for(abs - now);
    }

    bool try_lock_shared() {
        barch::test::lock_wait(); // TODO 805
        const bool ok = take_shared_now();
        if (ok)
            barch::test::lock_hold();
        return ok;
    }

    bool take_shared_now() {
        if (holds_this_shared()) {
            bump_reader_hold();
            return true;
        }
        const size_t s = slot();
        core_slots[s].reader_count.fetch_add(1, std::memory_order_seq_cst);
#ifdef BARCH_LOCK_DEBUG
        mark_reader(s);
#endif
        if (!write_intent.load(std::memory_order_seq_cst)) {
            push_hold('R');
            BARCH_TSAN_ACQUIRE(this);
            return true;
        }
        backoff_reader(s);
        return false;
    }

    void lock_shared() {
        if (holds_this_shared()) {
            bump_reader_hold();
            return;
        }
        barch::test::lock_wait(); // TODO 805
        const size_t s = slot();
        while (true) {
            core_slots[s].reader_count.fetch_add(1, std::memory_order_seq_cst);
#ifdef BARCH_LOCK_DEBUG
            mark_reader(s);
#endif
            if (!write_intent.load(std::memory_order_seq_cst)) {
                push_hold('R');
                BARCH_TSAN_ACQUIRE(this);
                barch::test::lock_hold();
                return;
            }
            backoff_reader(s);
            std::unique_lock<std::mutex> lock(cv_mtx);
            waiting_on_intent waiting(intent_waiters);
#ifdef BARCH_LOCK_DEBUG
            int64_t started = now_ns();
            if (!cv.wait_for(lock, dump_every, [this] {
                    return !write_intent.load(std::memory_order_seq_cst);
                })) {
                log_if_slow_timeout(dump_every, "Blocking Shared Read", started);
            }
#else
            cv.wait(lock, [this] { return !write_intent.load(std::memory_order_seq_cst); });
#endif
        }
    }

    void unlock_shared() noexcept {
        // only the outermost release is annotated: a nested shared acquire on a
        // lock this thread already holds takes no atomic and gets no post_lock
        if (pop_hold()) {
            BARCH_TSAN_RELEASE(this);
            backoff_reader(slot());
        }
    }

    /*
     * A timed acquire of upgrade_write_mtx with the annotation pair around it.
     * Every timed acquire in this class goes through one of these two, so the
     * explanation above lives in one place instead of at five call sites.
     */
    template <class Clock, class Duration>
    bool annotated_try_lock_until(std::unique_lock<std::timed_mutex>& lock,
                                  const std::chrono::time_point<Clock, Duration>& until) {
        BARCH_TSAN_MUTEX_PRE_TRY(upgrade_write_mtx);
        const bool ok = lock.try_lock_until(until);
        BARCH_TSAN_MUTEX_POST_TRY(upgrade_write_mtx, ok);
        return ok;
    }

    template <typename Rep, typename Period>
    bool annotated_try_lock_for(std::unique_lock<std::timed_mutex>& lock,
                                const std::chrono::duration<Rep, Period>& how_long) {
        BARCH_TSAN_MUTEX_PRE_TRY(upgrade_write_mtx);
        const bool ok = lock.try_lock_for(how_long);
        BARCH_TSAN_MUTEX_POST_TRY(upgrade_write_mtx, ok);
        return ok;
    }

    static void cpu_pause() noexcept {
#if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
#elif defined(__aarch64__)
        __asm__ __volatile__("yield");
#endif
    }

    /*
     * A few tries at upgrade_write_mtx before sleeping on it - TODO 896.
     *
     * A write holds a shard for well under a microsecond. A writer that met
     * another one there slept in the kernel and had to be woken, which cost
     * both of them far more than the wait: a 10M key fill made 130k such
     * sleeps, and the lock and unlock were a fifth of its CPU. The spin is
     * bounded at a few microseconds, so a long hold (a save) costs that once
     * and then sleeps as before. Only a caller that would wait spins.
     */
    bool spin_for_write_mtx(std::unique_lock<std::timed_mutex>& lock) noexcept {
        enum { spins = 96 };
        for (int i = 0; i < spins; ++i) {
            cpu_pause();
            if (lock.try_lock())
                return true;
        }
        return false;
    }

    // --- WRITE PATH ---
    // the test knob's spins go around the whole acquire - TODO 805
    template <typename Rep, typename Period>
    bool try_lock_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        barch::test::lock_wait();
        const bool ok = take_unique_for(timeout_duration);
        if (ok)
            barch::test::lock_hold();
        return ok;
    }

    template <typename Rep, typename Period>
    bool take_unique_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        // set only once there is something to wait for - TODO 867
        decltype(std::chrono::steady_clock::now() + timeout_duration) deadline{};
#ifdef BARCH_LOCK_DEBUG
        int64_t started = now_ns();
#endif

        std::unique_lock<std::timed_mutex> lock(upgrade_write_mtx, std::defer_lock);
        /*
         * Most writes find the mutex free. A plain try_lock takes it without the clock
         * read and pthread_mutex_clocklock the timed path costs, which were 2% of a hash
         * fill - TODO 867. TSan intercepts trylock, so this one needs none of the
         * annotations the timed acquires carry.
         */
        // a try_lock (no time to wait) fails at once, as it did
        if (!lock.try_lock()
            && !(timeout_duration > timeout_duration.zero() && spin_for_write_mtx(lock))) {
            deadline = std::chrono::steady_clock::now() + timeout_duration;
            while (true) {
#ifdef BARCH_LOCK_DEBUG
                // only the debug build slices the wait up to log progress; without it
                // there is one slice, so reading the clock here has nothing to answer
                auto now = std::chrono::steady_clock::now();
                auto slice = now + dump_every;
                if (slice > deadline)
                    slice = deadline;
#else
                auto slice = deadline;
#endif
                // try at least once, including a zero timeout (try_lock_until(now)
                // is try_lock). checking the deadline first made try_lock() always fail.
                if (annotated_try_lock_until(lock, slice))
                    break;
                if (std::chrono::steady_clock::now() >= deadline) {
#ifdef BARCH_LOCK_DEBUG
                    log_if_slow_timeout(timeout_duration, "Write Mutex Contention", started);
#endif
                    return false;
                }
#ifdef BARCH_LOCK_DEBUG
                log_if_slow_timeout(dump_every, "Write Mutex Contention", started);
#endif
            }
        }

        write_intent.store(true, std::memory_order_seq_cst);

        /*
         * Almost always there is no reader at all, and taking cv_mtx to find
         * that out is a second mutex on every write. Test first and only take
         * it when there is someone to wait for. The wait below still re-tests
         * the predicate under the mutex, and a finishing reader takes the same
         * mutex before it notifies, so nothing is missed by looking early.
         * See TODO 192.
         */
        if (!readers_drained()) {
            if (deadline == decltype(deadline){})
                deadline = std::chrono::steady_clock::now() + timeout_duration;
            std::unique_lock<std::mutex> cv_lock(cv_mtx);
            while (!readers_drained()) {
                auto now = std::chrono::steady_clock::now();
                if (now >= deadline) {
                    write_intent.store(false, std::memory_order_seq_cst);
                    cv.notify_all();
#ifdef BARCH_LOCK_DEBUG
                    log_if_slow_timeout(timeout_duration, "Draining Readers During Write", started);
#endif
                    return false;
                }
#ifdef BARCH_LOCK_DEBUG
                auto slice = now + dump_every;
                if (slice > deadline)
                    slice = deadline;
                if (!cv.wait_until(cv_lock, slice, [this] { return readers_drained(); })) {
                    if (std::chrono::steady_clock::now() >= deadline) {
                        write_intent.store(false, std::memory_order_seq_cst);
                        cv.notify_all();
                        log_if_slow_timeout(timeout_duration, "Draining Readers During Write", started);
                        return false;
                    }
                    log_if_slow_timeout(dump_every, "Draining Readers During Write", started);
                }
#else
                if (!cv.wait_until(cv_lock, deadline, [this] { return readers_drained(); })) {
                    write_intent.store(false, std::memory_order_seq_cst);
                    cv.notify_all();
                    return false;
                }
#endif
            }
        }

#ifdef BARCH_LOCK_DEBUG
        note_writer();
#endif
        push_hold('W');
        // the acquire TSan could not see: upgrade_write_mtx went through
        // pthread_mutex_timedlock. See TODO 225.
        BARCH_TSAN_ACQUIRE(this);
        lock.release();
        return true;
    }

    template <class Clock, class Duration>
    bool try_lock_until(const std::chrono::time_point<Clock, Duration>& abs) {
        auto now = Clock::now();
        if (abs <= now)
            return try_lock();
        return try_lock_for(abs - now);
    }

    bool try_lock() {
        return try_lock_for(std::chrono::nanoseconds(0));
    }

    void lock() {
        barch::test::lock_wait(); // TODO 805
#ifdef BARCH_LOCK_DEBUG
        // keep write_intent and the upgrade mutex across dumps. looping
        // try_lock_for() used to drop both every 15s, so readers flooded
        // back in and the writer never drained.
        int64_t started = now_ns();
        std::unique_lock<std::timed_mutex> ul(upgrade_write_mtx, std::defer_lock);
        while (!annotated_try_lock_for(ul, dump_every)) {
            log_if_slow_timeout(dump_every, "Write Mutex Contention", started);
        }

        write_intent.store(true, std::memory_order_seq_cst);

        {
            std::unique_lock<std::mutex> cv_lock(cv_mtx);
            while (!readers_drained()) {
                if (!cv.wait_for(cv_lock, dump_every, [this] { return readers_drained(); })) {
                    log_if_slow_timeout(dump_every, "Draining Readers During Write", started);
                }
            }
        }

        note_writer();
        push_hold('W');
        BARCH_TSAN_ACQUIRE(this);
        ul.release();
#else
        std::unique_lock<std::timed_mutex> ul(upgrade_write_mtx);
        write_intent.store(true, std::memory_order_seq_cst);
        {
            std::unique_lock<std::mutex> cv_lock(cv_mtx);
            cv.wait(cv_lock, [this] { return readers_drained(); });
        }
        push_hold('W');
        BARCH_TSAN_ACQUIRE(this);
        ul.release();
#endif
        barch::test::lock_hold();
    }

    void unlock() noexcept {
        epoch_.store(epoch_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        BARCH_TSAN_RELEASE(this);
        pop_hold();
#ifdef BARCH_LOCK_DEBUG
        clear_writer();
#endif
        write_intent.store(false, std::memory_order_seq_cst);
        // only readers wait for this, and almost never - see intent_waiters
        if (intent_waiters.load(std::memory_order_seq_cst) != 0) {
            std::lock_guard<std::mutex> lock(cv_mtx);
            cv.notify_all();
        }
        upgrade_write_mtx.unlock();
    }

    // Upgradable is a reader plus the exclusive right to become unique later.
    // Other readers continue. Writers wait on the mutex, so the value cannot
    // be replaced during compress. write_intent is not set until upgrade.
    // the test knob's spins go around the whole acquire - TODO 805
    template <typename Rep, typename Period>
    bool try_lock_upgradable_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        barch::test::lock_wait();
        const bool ok = take_upgradable_for(timeout_duration);
        if (ok)
            barch::test::lock_hold();
        return ok;
    }

    template <typename Rep, typename Period>
    bool take_upgradable_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        char have = our_hold();
        if (have == 'U' || have == 'W')
            return true;

#ifdef BARCH_LOCK_DEBUG
        int64_t started = now_ns();
#endif
        std::unique_lock<std::timed_mutex> lock(upgrade_write_mtx, std::defer_lock);
        // already a shared reader: must not block on the mutex. a unique
        // waiter already holds it and is draining us — waiting would deadlock.
        if (have == 'R') {
            if (!lock.try_lock())
                return false;
            set_our_hold('U');
#ifdef BARCH_LOCK_DEBUG
            diags.active_upgrader_id.store(std::this_thread::get_id(), std::memory_order_relaxed);
#endif
            lock.release();
            return true;
        }

        if (!annotated_try_lock_for(lock, timeout_duration)) {
#ifdef BARCH_LOCK_DEBUG
            log_if_slow_timeout(timeout_duration, "Upgrade Mutex Contention", started);
#endif
            return false;
        }
        take_upgradable_reader();
#ifdef BARCH_LOCK_DEBUG
        diags.active_upgrader_id.store(std::this_thread::get_id(), std::memory_order_relaxed);
#endif
        lock.release();
        return true;
    }

    void lock_upgradable() {
        if (our_hold() == 'U' || our_hold() == 'W')
            return;
        // already shared: only try_lock the mutex. a unique waiter may
        // already hold it and be draining us.
        if (our_hold() == 'R') {
            try_lock_upgradable_for(std::chrono::nanoseconds(0));
            return;
        }
        barch::test::lock_wait(); // TODO 805
        std::unique_lock<std::timed_mutex> lock(upgrade_write_mtx);
        take_upgradable_reader();
#ifdef BARCH_LOCK_DEBUG
        diags.active_upgrader_id.store(std::this_thread::get_id(), std::memory_order_relaxed);
#endif
        lock.release();
        barch::test::lock_hold();
    }

    template <typename Rep, typename Period>
    bool try_upgrade_to_write_for(const std::chrono::duration<Rep, Period>& timeout_duration) {
        char have = our_hold();
        if (have == 'W')
            return true;
        if (have != 'U' && have != 'R')
            return false;

        auto deadline = std::chrono::steady_clock::now() + timeout_duration;
#ifdef BARCH_LOCK_DEBUG
        int64_t started = now_ns();
#endif

        // When upgrading from shared 'R', keep upgrade_write_mtx owned by `acquired`
        // until draining succeeds so a timeout unlocks it and leaves our 'R' hold intact.
        // Never block on upgrade_write_mtx while holding a reader slot: a writer holding
        // it is draining us, so waiting would deadlock - TODO 1249.
        std::unique_lock<std::timed_mutex> acquired(upgrade_write_mtx, std::defer_lock);
        if (have == 'R') {
            if (!acquired.try_lock()) {
#ifdef BARCH_LOCK_DEBUG
                log_if_slow_timeout(timeout_duration, "Upgrade Mutex Contention", started);
#endif
                return false;
            }
        }

        write_intent.store(true, std::memory_order_seq_cst);
        backoff_reader(slot());

        auto restore_reader = [&](std::unique_lock<std::mutex>& cv_lock) {
            write_intent.store(false, std::memory_order_seq_cst);
            cv.notify_all();
            cv_lock.unlock();
            // put our reader count back before releasing upgrade_write_mtx (if acquired here)
            const size_t s = slot();
            core_slots[s].reader_count.fetch_add(1, std::memory_order_seq_cst);
#ifdef BARCH_LOCK_DEBUG
            mark_reader(s);
#endif
        };

        std::unique_lock<std::mutex> cv_lock(cv_mtx);
        while (!readers_drained()) {
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                restore_reader(cv_lock);
#ifdef BARCH_LOCK_DEBUG
                log_if_slow_timeout(timeout_duration, "Draining Readers During Upgrade Escalation", started);
#endif
                return false;
            }
#ifdef BARCH_LOCK_DEBUG
            auto slice = now + dump_every;
            if (slice > deadline)
                slice = deadline;
            if (!cv.wait_until(cv_lock, slice, [this] { return readers_drained(); })) {
                if (std::chrono::steady_clock::now() >= deadline) {
                    restore_reader(cv_lock);
                    log_if_slow_timeout(timeout_duration, "Draining Readers During Upgrade Escalation", started);
                    return false;
                }
                log_if_slow_timeout(dump_every, "Draining Readers During Upgrade Escalation", started);
            }
#else
            if (!cv.wait_until(cv_lock, deadline, [this] { return readers_drained(); })) {
                restore_reader(cv_lock);
                return false;
            }
#endif
        }

        if (acquired.owns_lock())
            acquired.release();
#ifdef BARCH_LOCK_DEBUG
        note_writer();
        diags.active_upgrader_id.store(std::thread::id(), std::memory_order_relaxed);
#endif
        set_our_hold('W');
        BARCH_TSAN_ACQUIRE(this);
        return true;
    }

    void upgrade_to_write() {
        if (our_hold() == 'W')
            return;
        if (our_hold() == 'R')
            try_lock_upgradable_for(std::chrono::nanoseconds(0));
        if (our_hold() != 'U')
            throw std::runtime_error("cannot upgrade lock to write without upgradable hold");
#ifdef BARCH_LOCK_DEBUG
        int64_t started = now_ns();
#endif
        write_intent.store(true, std::memory_order_seq_cst);
        backoff_reader(slot());
        {
            std::unique_lock<std::mutex> cv_lock(cv_mtx);
#ifdef BARCH_LOCK_DEBUG
            while (!readers_drained()) {
                if (!cv.wait_for(cv_lock, dump_every, [this] { return readers_drained(); }))
                    log_if_slow_timeout(dump_every, "Draining Readers During Upgrade Escalation", started);
            }
#else
            cv.wait(cv_lock, [this] { return readers_drained(); });
#endif
        }
#ifdef BARCH_LOCK_DEBUG
        note_writer();
        diags.active_upgrader_id.store(std::thread::id(), std::memory_order_relaxed);
#endif
        set_our_hold('W');
        BARCH_TSAN_ACQUIRE(this);
    }

    void unlock_write() noexcept {
        unlock();
    }

    void unlock_upgrade_without_writing() noexcept {
        if (!pop_hold())
            return;
        BARCH_TSAN_RELEASE(this);
        backoff_reader(slot());
#ifdef BARCH_LOCK_DEBUG
        diags.active_upgrader_id.store(std::thread::id(), std::memory_order_relaxed);
#endif
        {
            std::lock_guard<std::mutex> lock(cv_mtx);
            cv.notify_all();
        }
        upgrade_write_mtx.unlock();
    }
};

#endif //BARCH_DEBUGGABLE_SERVER_LOCK_H
