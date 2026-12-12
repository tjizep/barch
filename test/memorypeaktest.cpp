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
}
