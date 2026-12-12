#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>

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
    command& result;
    uint64_t id = 0, live = 0, peak = 0, allocated = 0, scratch_written = 0;

    explicit scope(command& result) noexcept : result(result) { current = this; }
    scope(const scope&) = delete;
    scope& operator=(const scope&) = delete;
    ~scope() {
        current = previous;
        if (allocated) {
            result.allocated.fetch_add(allocated, std::memory_order_relaxed);
            observe(result.peak, peak);
        }
        if (scratch_written)
            result.scratch_written.fetch_add(scratch_written, std::memory_order_relaxed);
    }

    static uint64_t acquire(uint64_t bytes) noexcept {
        if (!current) return 0;
        static std::atomic<uint64_t> next{1};
        if (!current->id) current->id = next.fetch_add(1, std::memory_order_relaxed);
        current->live += bytes;
        current->allocated += bytes;
        current->peak = std::max(current->peak, current->live);
        return current->id;
    }

    static void release(uint64_t owner, uint64_t bytes) noexcept {
        if (!owner) return;
        for (auto* s = current; s; s = s->previous) {
            if (s->id == owner) {
                s->live -= bytes;
                break;
            }
        }
    }
};
}
