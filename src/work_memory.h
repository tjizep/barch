#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace barch::work {

// One counter per cache line. Every io thread adds to `live` on each reply
// batch. The limits and peaks are read just as often but rarely change, so
// they must not share a line with it - TODO 1097.
struct alignas(64) line_counter : std::atomic<uint64_t> {
    using std::atomic<uint64_t>::atomic;
    using std::atomic<uint64_t>::operator=;
};

// These are reporting thresholds. A zero threshold disables that comparison.
inline line_counter request_limit{4u << 20}, shared_limit{32u << 20};
inline line_counter live{0}, peak{0}, request_peak{0};
inline line_counter request_over{0}, shared_over{0};

inline void high_water(std::atomic<uint64_t>& counter, uint64_t value) noexcept {
    auto old = counter.load(std::memory_order_relaxed);
    while (old < value && !counter.compare_exchange_weak(old, value, std::memory_order_relaxed)) {}
}

struct account : std::enable_shared_from_this<account> {
    std::atomic<uint64_t> bytes{0};
};
using handle = std::shared_ptr<account>;

// The account this thread charges, and the handle that keeps it alive. Both
// are plain pointers. A thread_local shared_ptr costs a TLS init call on each
// access and a refcount change on each bind - TODO 1097.
inline thread_local account* current = nullptr;
inline thread_local const handle* current_owner = nullptr;

// A handle to the current account, for storage or a job that outlives the bind.
inline handle shared_current() {
    if (!current) return {};
    if (current_owner && current_owner->get() == current) return *current_owner;
    return current->shared_from_this();
}

inline handle inherit() {
    auto h = shared_current();
    return h ? h : std::make_shared<account>();
}

struct borrow_t { explicit borrow_t() = default; };
inline constexpr borrow_t borrow{};
struct inherit_t { explicit inherit_t() = default; };
inline constexpr inherit_t inherit_current{};

// Bind an account only while a job runs on this thread. The binding may not
// move: current_owner points at its handle.
struct binding {
    account* const previous = current;
    const handle* const previous_owner = current_owner;
    handle owned;
    // Own the handle for the binding's life.
    explicit binding(handle owner) noexcept : owned(std::move(owner)) { set(&owned); }
    // The caller keeps `owner` alive and unchanged until the binding ends.
    binding(const handle& owner, borrow_t) noexcept { set(&owner); }
    // Keep the current account. Make a new one only if there is none.
    explicit binding(inherit_t) {
        if (!current) [[unlikely]] own_new();
    }
    binding(const binding&) = delete;
    binding& operator=(const binding&) = delete;
    ~binding() {
        current = previous;
        current_owner = previous_owner;
    }
private:
    [[gnu::noinline]] void own_new() {
        owned = std::make_shared<account>();
        set(&owned);
    }
    void set(const handle* owner) noexcept {
        current = owner->get();
        current_owner = owner;
    }
};

inline void release(account* owner, uint64_t size) noexcept {
    if (!size) return;
    if (owner) owner->bytes.fetch_sub(size, std::memory_order_relaxed);
    live.fetch_sub(size, std::memory_order_relaxed);
}

// Reserve before allocating. In report mode keep counting past a threshold so
// the high point shows actual demand. A strict probe rolls back both charges.
inline bool reserve(account* owner, uint64_t size, bool report = true) noexcept {
    if (!size) return true;
    const auto local = owner ? owner->bytes.fetch_add(size, std::memory_order_relaxed) + size : 0;
    const auto total = live.fetch_add(size, std::memory_order_relaxed) + size;
    const auto one = request_limit.load(std::memory_order_relaxed);
    const auto all = shared_limit.load(std::memory_order_relaxed);
    const bool over_one = one && local > one;
    const bool over_all = all && total > all;
    if (!report && (over_one || over_all)) {
        release(owner, size);
        return false;
    }
    if (over_one) request_over.fetch_add(1, std::memory_order_relaxed);
    if (over_all) shared_over.fetch_add(1, std::memory_order_relaxed);
    high_water(request_peak, local);
    high_water(peak, total);
    return true;
}

// Storage whose lifetime differs from the command's. A copy owns new storage;
// a move transfers the existing charge. A socket keeps only the shared charge.
class charge {
    handle owner;
    uint64_t bytes = 0;
public:
    charge() = default;
    charge(handle h, uint64_t n) noexcept : owner(std::move(h)), bytes(n) {
        reserve(owner.get(), bytes);
    }
    charge(const charge& other) noexcept : charge(other.owner, other.bytes) {}
    charge(charge&& other) noexcept : owner(std::move(other.owner)), bytes(std::exchange(other.bytes, 0)) {}
    charge& operator=(charge other) noexcept {
        owner.swap(other.owner);
        std::swap(bytes, other.bytes);
        return *this;
    }
    ~charge() { release(owner.get(), bytes); }
    void resize(uint64_t n) noexcept {
        if (n > bytes) reserve(owner.get(), n - bytes);
        else release(owner.get(), bytes - n);
        bytes = n;
    }
    void to_socket() noexcept {
        if (owner) owner->bytes.fetch_sub(bytes, std::memory_order_relaxed);
        owner.reset();
    }
    uint64_t size() const noexcept { return bytes; }
};

// The string object already includes its inline buffer.
inline uint64_t string_bytes(size_t n) noexcept {
    return n > std::string{}.capacity() ? n + 1 : 0;
}

template<class Args>
uint64_t argument_bytes(const Args& args) {
    uint64_t n = args.size() * sizeof(std::string);
    for (const auto& arg : args) {
        if constexpr (requires { arg.size(); }) n += string_bytes(arg.size());
        else n += string_bytes(arg.size);
    }
    return n;
}

// The owning buffer accounts for these allocations through a charge instead.
inline thread_local bool explicit_storage = false;
struct explicit_buffer {
    bool previous = std::exchange(explicit_storage, true);
    ~explicit_buffer() { explicit_storage = previous; }
};
}
