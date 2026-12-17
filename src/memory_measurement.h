#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include "work_memory.h"

namespace barch::measurement {

template<class Counter>
inline void observe(Counter& peak, uint64_t now) noexcept {
    auto old = peak.load(std::memory_order_relaxed);
    while (old < now && !peak.compare_exchange_weak(old, now, std::memory_order_relaxed)) {}
}

struct gauge {
    std::atomic<uint64_t> live{0}, peak{0};

    void resize(uint64_t was, uint64_t now) noexcept {
        if (now > was) {
            const auto delta = now - was;
            observe(peak, live.fetch_add(delta, std::memory_order_relaxed) + delta);
        } else if (was > now) {
            live.fetch_sub(was - now, std::memory_order_relaxed);
        }
    }
};

inline gauge input, output;

// One fixed record per built-in command. The command table copies its entries.
struct command {
    std::atomic<uint64_t> allocated{0}, peak{0}, scratch_written{0};

    command() = default;
    command(const command& other) noexcept { *this = other; }
    command& operator=(const command& other) noexcept {
        allocated.store(other.allocated.load(std::memory_order_relaxed), std::memory_order_relaxed);
        peak.store(other.peak.load(std::memory_order_relaxed), std::memory_order_relaxed);
        scratch_written.store(other.scratch_written.load(std::memory_order_relaxed), std::memory_order_relaxed);
        return *this;
    }
};

// A block can outlive a call. Store a number on it, never a pointer to the stack.
// Only a free in the allocating scope reduces that scope's live bytes.
struct scope {
    static inline thread_local scope* current = nullptr;
    scope* const previous = current;
    command* result;
    work::binding budget;
    work::account* const account = work::current;
    uint64_t reserved = 0;
    static constexpr uint64_t explicit_bit = uint64_t{1} << 63;
    uint64_t id = 0, live = 0, peak = 0, allocated = 0, scratch_written = 0;
    // test only: the heap block number that fails, and blocks so far - TODO 1117
    uint64_t fail_at = 0, blocks = 0;

    explicit scope(command& result)
        : result(&result), budget(work::inherit_current), fail_at(work::take_heap_fail()) { current = this; }

    // True when this block should fail as if memory ran out.
    static bool test_fail() noexcept {
        auto* s = current;
        if (!s || !s->fail_at) [[likely]]
            return false;
        if (++s->blocks != s->fail_at)
            return false;
        work::heap_failures.fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    explicit scope(work::handle owner) noexcept : result(nullptr), budget(std::move(owner)) { enter(); }
    // The caller keeps `owner` alive and unchanged until the scope ends.
    scope(const work::handle& owner, work::borrow_t b) noexcept : result(nullptr), budget(owner, b) { enter(); }
    scope(const scope&) = delete;
    scope& operator=(const scope&) = delete;
    void enter() noexcept {
        // A job may run inline. Keep the enclosing command's statistics then.
        if (!account) current = nullptr;
        else if (!previous || previous->account != account) current = this;
    }
    ~scope() {
        current = previous;
        work::release(account, reserved);
        if (!result) return;
        if (allocated) {
            result->allocated.fetch_add(allocated, std::memory_order_relaxed);
            observe(result->peak, peak);
        }
        if (scratch_written)
            result->scratch_written.fetch_add(scratch_written, std::memory_order_relaxed);
    }

    // A failed malloc or realloc gives back the reservation. On success the
    // block's existing owner tag identifies the scope that will release it.
    struct pending {
        scope* const target = current;
        uint64_t bytes;
        explicit pending(uint64_t size) noexcept : bytes(target && !work::explicit_storage ? size : 0) {
            if (bytes) work::reserve(target->account, bytes);
        }
        pending(const pending&) = delete;
        ~pending() { if (bytes) work::release(target->account, bytes); }
        uint64_t commit(uint64_t size) noexcept {
            if (!target) return 0;
            target->reserved += bytes;
            bytes = 0;
            return target->acquire(size);
        }
    };

    uint64_t acquire(uint64_t bytes) noexcept {
        static std::atomic<uint64_t> next{1};
        if (!id) id = next.fetch_add(1, std::memory_order_relaxed);
        live += bytes;
        allocated += bytes;
        peak = std::max(peak, live);
        return id | (work::explicit_storage ? explicit_bit : 0);
    }

    static void release(uint64_t owner, uint64_t bytes) noexcept {
        if (!owner) return;
        for (auto* s = current; s; s = s->previous) {
            if (s->id == (owner & ~explicit_bit)) {
                s->live -= bytes;
                if (!(owner & explicit_bit)) {
                    s->reserved -= bytes;
                    work::release(s->account, bytes);
                }
                break;
            }
        }
    }
};
}
