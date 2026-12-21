#pragma once
/*
 * Lock annotations for clang's thread-safety analysis - TODO 1148.
 *
 * Mark a field with the mutex that guards it, and clang's -Wthread-safety warns
 * at compile time about any access made without that mutex held:
 *
 *   barch::mutex groups_lock;
 *   std::map<uint32_t, group_ptr> groups BARCH_GUARDED_BY(groups_lock);
 *
 *   barch::lock_guard l(groups_lock);   // from here, groups may be used
 *
 * Under GCC the macros expand to nothing and the types are thin wrappers over
 * the std ones, so the build is the same. ci/thread_safety.sh runs the check.
 *
 * std::lock_guard and std::unique_lock carry no annotations, so the analysis
 * can't see them take a lock. Use the scoped types here with these mutexes.
 *
 * A std::condition_variable needs a std::unique_lock<std::mutex>. Wait with
 * barch::unique_lock::std_lock():
 *
 *   barch::unique_lock l(tick_lock);
 *   tick_cv.wait_for(l.std_lock(), 250ms);
 *
 * The analysis doesn't know a wait releases the mutex and takes it back. To
 * the analysis, it stays held, which is what the code after the wait sees.
 *
 * See https://clang.llvm.org/docs/ThreadSafetyAnalysis.html for the attributes.
 */
#include <mutex>
#include <shared_mutex>

#if defined(__clang__)
#define BARCH_TSA(x) __attribute__((x))
#else
#define BARCH_TSA(x)
#endif

#define BARCH_CAPABILITY(x) BARCH_TSA(capability(x))
#define BARCH_SCOPED_CAPABILITY BARCH_TSA(scoped_lockable)
#define BARCH_GUARDED_BY(x) BARCH_TSA(guarded_by(x))
#define BARCH_PT_GUARDED_BY(x) BARCH_TSA(pt_guarded_by(x))
#define BARCH_ACQUIRED_BEFORE(...) BARCH_TSA(acquired_before(__VA_ARGS__))
#define BARCH_ACQUIRED_AFTER(...) BARCH_TSA(acquired_after(__VA_ARGS__))
#define BARCH_REQUIRES(...) BARCH_TSA(requires_capability(__VA_ARGS__))
#define BARCH_REQUIRES_SHARED(...) BARCH_TSA(requires_shared_capability(__VA_ARGS__))
#define BARCH_ACQUIRE(...) BARCH_TSA(acquire_capability(__VA_ARGS__))
#define BARCH_ACQUIRE_SHARED(...) BARCH_TSA(acquire_shared_capability(__VA_ARGS__))
#define BARCH_RELEASE(...) BARCH_TSA(release_capability(__VA_ARGS__))
#define BARCH_RELEASE_SHARED(...) BARCH_TSA(release_shared_capability(__VA_ARGS__))
#define BARCH_RELEASE_GENERIC(...) BARCH_TSA(release_generic_capability(__VA_ARGS__))
#define BARCH_TRY_ACQUIRE(...) BARCH_TSA(try_acquire_capability(__VA_ARGS__))
#define BARCH_EXCLUDES(...) BARCH_TSA(locks_excluded(__VA_ARGS__))
#define BARCH_RETURN_CAPABILITY(x) BARCH_TSA(lock_returned(x))
#define BARCH_NO_THREAD_SAFETY_ANALYSIS BARCH_TSA(no_thread_safety_analysis)

namespace barch {
    class BARCH_CAPABILITY("mutex") mutex {
    public:
        void lock() BARCH_ACQUIRE() { m.lock(); }
        void unlock() BARCH_RELEASE() { m.unlock(); }
        bool try_lock() BARCH_TRY_ACQUIRE(true) { return m.try_lock(); }
        /** the std mutex, for a std::unique_lock a condition variable waits on */
        std::mutex& native() BARCH_RETURN_CAPABILITY(this) { return m; }

    private:
        std::mutex m;
    };

    class BARCH_CAPABILITY("mutex") shared_mutex {
    public:
        void lock() BARCH_ACQUIRE() { m.lock(); }
        void unlock() BARCH_RELEASE() { m.unlock(); }
        void lock_shared() BARCH_ACQUIRE_SHARED() { m.lock_shared(); }
        void unlock_shared() BARCH_RELEASE_SHARED() { m.unlock_shared(); }

    private:
        std::shared_mutex m;
    };

    /** std::lock_guard, seen by the analysis. Works with any lockable */
    template <typename M>
    class BARCH_SCOPED_CAPABILITY lock_guard {
    public:
        explicit lock_guard(M& m) BARCH_ACQUIRE(m) : m(m) { m.lock(); }
        ~lock_guard() BARCH_RELEASE() { m.unlock(); }
        lock_guard(const lock_guard&) = delete;
        lock_guard& operator=(const lock_guard&) = delete;

    private:
        M& m;
    };

    /** std::unique_lock over a barch::mutex, seen by the analysis */
    class BARCH_SCOPED_CAPABILITY unique_lock {
    public:
        explicit unique_lock(mutex& m) BARCH_ACQUIRE(m) : l(m.native()) {}
        ~unique_lock() BARCH_RELEASE() {}
        void lock() BARCH_ACQUIRE() { l.lock(); }
        void unlock() BARCH_RELEASE() { l.unlock(); }
        /** for std::condition_variable::wait and wait_for */
        std::unique_lock<std::mutex>& std_lock() { return l; }
        unique_lock(const unique_lock&) = delete;
        unique_lock& operator=(const unique_lock&) = delete;

    private:
        std::unique_lock<std::mutex> l;
    };

    /** std::shared_lock over a barch::shared_mutex, seen by the analysis */
    class BARCH_SCOPED_CAPABILITY shared_lock {
    public:
        explicit shared_lock(shared_mutex& m) BARCH_ACQUIRE_SHARED(m) : m(m) { m.lock_shared(); }
        ~shared_lock() BARCH_RELEASE() { m.unlock_shared(); }
        shared_lock(const shared_lock&) = delete;
        shared_lock& operator=(const shared_lock&) = delete;

    private:
        shared_mutex& m;
    };
}
