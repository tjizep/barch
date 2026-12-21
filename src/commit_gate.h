#pragma once
//
// A space's commit gate - TODO 775. Read commands and BEGINTX hold it shared, a commit
// that touches only some shards holds it in commit mode, and anything that needs the
// space to itself holds it alone.
//
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstddef>
#include <mutex>
#include <vector>
#include "commit_gate_core.h"
#include "thread_safety.h"

namespace barch {
    /**
     * Shared holders go together, and so do commit holders, but never one of each, and
     * an alone holder goes with nobody. Commits in commit mode keep out of each other
     * with their shards' write latches, so two on different shards run at once and two
     * on the same shard take turns there.
     *
     * Shared holders come first, as they did with the std::shared_mutex this replaced
     * (glibc prefers readers). Who may come in and who wakes whom is decided in
     * commit_gate_core.h - TODO 938.
     */
    class commit_gate {
    public:
        commit_gate() = default;
        commit_gate(const commit_gate&) = delete;
        commit_gate& operator=(const commit_gate&) = delete;

        void lock_shared() {
            barch::unique_lock l(m);
            if (!may_enter(c, mode::shared)) {
                ++c.waiting_readers;
                reads_waiting_now().fetch_add(1, std::memory_order_relaxed);
                while (!may_enter(c, mode::shared)) changed.wait(l.std_lock());
                reads_waiting_now().fetch_sub(1, std::memory_order_relaxed);
                --c.waiting_readers;
            }
            ++c.readers;
            ++held_here();
        }
        /**
         * reads waiting at a gate now, in every space: INFO transactions'
         * tx_gate_reads_waiting, so a test sees a read stopped by a commit - TODO 800
         */
        static std::atomic<int64_t>& reads_waiting_now() {
            static std::atomic<int64_t> n{0};
            return n;
        }
        /**
         * gates this thread holds, in any space and any mode. A worker that waits on a
         * client must hold none - TODO 925, see stream_wait
         */
        static int& held_here() {
            thread_local int n = 0;
            return n;
        }
        void unlock_shared() {
            --held_here();
            barch::lock_guard l(m);
            --c.readers;
            if (wakes(c, mode::shared))
                changed.notify_all();
        }
        void lock_commit() {
            barch::unique_lock l(m);
            if (!may_enter(c, mode::commit)) {
                ++c.waiting_committers;
                while (!may_enter(c, mode::commit)) changed.wait(l.std_lock());
                --c.waiting_committers;
            }
            ++c.committers;
            ++held_here();
        }
        void unlock_commit() {
            --held_here();
            barch::lock_guard l(m);
            --c.committers;
            if (wakes(c, mode::commit))
                changed.notify_all();
        }
        void lock() {
            barch::unique_lock l(m);
            if (!may_enter(c, mode::alone)) {
                ++c.waiting_alone;
                while (!may_enter(c, mode::alone)) changed.wait(l.std_lock());
                --c.waiting_alone;
            }
            c.alone = true;
            ++held_here();
        }
        void unlock() {
            --held_here();
            barch::lock_guard l(m);
            c.alone = false;
            if (wakes(c, mode::alone))
                changed.notify_all();
        }

        /** a commit's hold, alone or in commit mode, let go when it goes */
        class hold {
        public:
            explicit hold(commit_gate& gate) : gate(gate) {}
            ~hold() {
                if (taken == how::commit) gate.unlock_commit();
                else if (taken == how::alone) gate.unlock();
            }
            hold(const hold&) = delete;
            hold& operator=(const hold&) = delete;
            void take(bool all) {
                if (all) gate.lock();
                else gate.lock_commit();
                taken = all ? how::alone : how::commit;
            }
            /** let go before it goes */
            void let_go() {
                if (taken == how::commit) gate.unlock_commit();
                else if (taken == how::alone) gate.unlock();
                taken = how::none;
            }
        private:
            enum class how { none, commit, alone };
            commit_gate& gate;
            how taken{how::none};
        };

    private:
        using mode = commit_gate_core::mode;
        barch::mutex m;
        std::condition_variable changed;
        // who holds it and who waits - the rules are in commit_gate_core.h
        commit_gate_core::counts c BARCH_GUARDED_BY(m);
    };

    /**
     * Which shards of a space a commit is using, from taking their latches until it has
     * synced and let them go - TODO 775. A commit claims its shards while holding the
     * gate, and if one is claimed already, lets the gate go and waits for it outside.
     * Waiting at the latch instead would keep the gate through the other commit's sync,
     * and BEGINTX and the reads with it. While a commit waits for every shard, no other
     * claims one, or claims overlapping without a gap could keep it out for good.
     */
    class shard_claims {
    public:
        shard_claims() = default;
        shard_claims(const shard_claims&) = delete;
        shard_claims& operator=(const shard_claims&) = delete;

        /**
         * numbers sorted; every shard if all. True if they're all now claimed. wanting
         * is the caller's, false to start: set while it waits for every shard, and
         * given up by a claim or by give_up
         */
        template<typename Numbers>
        bool try_claim(const Numbers& numbers, bool all, bool& wanting) {
            barch::lock_guard l(m);
            if (wanting) {
                --wanting_whole;
                wanting = false;
            }
            if (!free(numbers, all)) {
                if (all) {
                    ++wanting_whole;
                    wanting = true;
                }
                return false;
            }
            if (all) {
                whole = true;
                return true;
            }
            for (auto n : numbers) {
                if (n >= claimed.size())
                    claimed.resize(n + 1, false);
                claimed[n] = true;
            }
            some += numbers.size();
            return true;
        }
        template<typename Numbers>
        void wait_free(const Numbers& numbers, bool all) {
            barch::unique_lock l(m);
            while (!free(numbers, all))
                changed.wait(l.std_lock());
        }
        /** for a commit that leaves while wanting every shard */
        void give_up(bool& wanting) {
            if (!wanting)
                return;
            {
                barch::lock_guard l(m);
                --wanting_whole;
                wanting = false;
            }
            changed.notify_all();
        }
        template<typename Numbers>
        void release(const Numbers& numbers, bool all) {
            {
                barch::lock_guard l(m);
                if (all) {
                    whole = false;
                } else {
                    for (auto n : numbers)
                        claimed[n] = false;
                    some -= numbers.size();
                }
            }
            changed.notify_all();
        }

    private:
        template<typename Numbers>
        [[nodiscard]] bool free(const Numbers& numbers, bool all) const BARCH_REQUIRES(m) {
            if (whole)
                return false;
            if (all)
                return some == 0;
            if (wanting_whole > 0)
                return false;
            for (auto n : numbers)
                if (n < claimed.size() && claimed[n])
                    return false;
            return true;
        }
        mutable barch::mutex m;
        std::condition_variable changed;
        std::vector<bool> claimed BARCH_GUARDED_BY(m);
        size_t some BARCH_GUARDED_BY(m){0};         // how many are claimed
        bool whole BARCH_GUARDED_BY(m){false};      // every shard, by one commit
        size_t wanting_whole BARCH_GUARDED_BY(m){0}; // commits waiting for every shard
    };
}
