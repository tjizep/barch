#include "memory_measurement.h"
#include "sastam.h"
#include "swig_api.h"
#include <barrier>
#include <cstdio>
#include <thread>

static void check(bool ok, const char* message) {
    if (!ok) {
        std::fprintf(stderr, "FAIL: %s\n", message);
        std::exit(1);
    }
}

static uint64_t reported_peak(Caller& client) {
    const auto reply = client.call("INFO", {"MEMORY"});
    check(reply.size() == 1, "INFO MEMORY reply");
    const auto text = reply.front().s();
    const std::string field = "used_memory_peak:";
    const auto pos = text.find(field);
    check(pos != std::string::npos, "peak field");
    return std::stoull(text.substr(pos + field.size()));
}

static void budgets() {
    namespace work = barch::work;
    using barch::measurement::scope;
    auto a = std::make_shared<work::account>();
    auto b = std::make_shared<work::account>();
    work::request_limit = 100;
    work::shared_limit = 150;
    check(work::live == 0, "no charges before budget tests");
    std::barrier both(2);
    std::atomic<int> accepted{0};
    auto contend = [&](work::handle owner) {
        both.arrive_and_wait();
        const bool ok = work::reserve(owner.get(), 90, false);
        if (ok) ++accepted;
        both.arrive_and_wait();
        check(work::live == 90 && accepted == 1, "one request fits, two do not");
        check(owner->bytes == (ok ? 90 : 0), "shared refusal rolls back request bytes");
        both.arrive_and_wait();
        if (ok) work::release(owner.get(), 90);
    };
    std::thread worker(contend, a);
    contend(b);
    worker.join();
    check(!work::reserve(a.get(), 101, false) && !work::live && !a->bytes,
          "local refusal leaves no charge");

    work::request_over = work::shared_over = 0;
    {
        scope parent(a);
        auto* p = heap::allocate(75);
        std::thread child([owner = work::shared_current()] {
            scope resumed(owner);
            auto* q = heap::allocate(50);
            check(owner->bytes == 125 && work::live == 125, "one allowance across workers");
            heap::free(q, 50);
        });
        child.join();
        check(work::request_over == 1 && !work::shared_over, "only local threshold crossed");
        heap::free(p, 75);
        { scope::pending cancelled(60); }
        check(!a->bytes && !work::live, "cancel before allocation releases both charges");
    }
    vector_stream socket{vector_stream::usage::reply};
    {
        scope parent(a);
        vector_stream reply{vector_stream::usage::reply};
        reply.claim(80);
        check(work::live == 80 && a->bytes == 80, "reply capacity counted once");
        reply.claim(1);
        check(work::shared_over == 1 && work::live == reply.buf.capacity(),
              "old and replacement buffers overlap only during growth");
        reply.capacity.to_socket();
        socket = std::move(reply);
    }
    check(!a->bytes && work::live == socket.buf.capacity(), "queue owns reply after call");
    socket.clear();
    check(!work::live, "drain releases shared reservation");
    {
        // A borrowed bind changes no refcount. A job still gets a handle - TODO 1097.
        check(a.use_count() == 1, "only the test holds the account");
        scope request(a, work::borrow);
        check(work::current == a.get() && a.use_count() == 1, "borrow keeps the count");
        auto held = work::shared_current();
        check(held == a && a.use_count() == 2, "a job shares the borrowed account");
        barch::measurement::command stats;
        scope command(stats);
        check(work::current == a.get(), "a command scope keeps the current account");
    }
    check(!work::current && a.use_count() == 1, "the bind ends with the scope");
    {
        barch::measurement::command stats;
        scope command(stats);
        check(work::current && work::current != a.get(), "a command without a request gets its own account");
    }
    check(!work::current, "that account ends with its command");
}

int main() {
    using barch::measurement::scope;
    using barch::measurement::command;
    Caller client;
    const auto before = reported_peak(client);
    const auto base = heap::allocated.load();
    // Startup can hold temporary mappings. Clear that high point with a known margin.
    const size_t unit = (1u << 20) + (before > base ? (before - base) / 3 : 0);
    std::printf("startup peak=%llu live=%llu unit=%zu\n",
                (unsigned long long)before, (unsigned long long)base, unit);
    check(unit <= 32u << 20, "startup peak fits the test budget");
    command first, second;
    std::barrier both(2);
    auto run = [&](command& stats, size_t bytes) {
        scope request(stats);
        auto* p = heap::allocate(bytes);
        check(p != nullptr, "allocate test buffer");
        both.arrive_and_wait();
        heap::free(p, bytes);
        check(request.live == 0, "request released its own buffer");
    };
    std::thread worker(run, std::ref(first), unit);
    run(second, 2 * unit);
    worker.join();
    check(heap::allocated == base, "live bytes returned to baseline");
    check(first.peak == unit && second.peak == 2 * unit, "independent request peaks");
    check(reported_peak(client) == base + 3 * unit, "INFO saw the overlapping buffers after both frees");

    std::atomic<uint64_t> library{0};
    command resizing;
    {
        scope request(resizing);
        auto* p = heap::counted_alloc(library, 2 * unit);
        check(p != nullptr, "counted allocation");
        p = heap::counted_realloc(library, p, 4 * unit);
        check(p && library == 4 * unit, "grow");
        p = heap::counted_realloc(library, p, unit);
        check(p && request.live == unit, "shrink");
        heap::counted_free(library, p);
    }
    check(library == 0 && resizing.allocated == 7 * unit, "allocation volume includes replacements");
    check(resizing.peak == 4 * unit && heap::peak_bytes() == base + 4 * unit,
          "a resize counts only the new size toward the peak");

    command outer, inner;
    void* saved;
    {
        scope parent(outer);
        auto* p = heap::allocate(40);
        {
            scope child(inner);
            saved = heap::allocate(17);
            heap::free(p, 40);
            check(child.live == 17 && parent.live == 0, "free belongs to the allocating scope");
        }
        heap::free(saved, 17);
        check(parent.live == 0, "a block can outlive its scope");
    }
    check(outer.peak == 40 && inner.peak == 17, "nested calls keep separate peaks");
    budgets();
}
