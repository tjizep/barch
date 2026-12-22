//
// The memory WAMR runs on - see wasm_memory.h.
//
#include "wasm_memory.h"

#include "sastam.h"
#include "statistics.h"

namespace barch::foreign {

namespace {
struct wasm_load_held {
    size_t cap{0};      // 0 when there's none
    size_t now{0};
};
thread_local wasm_load_held load_held;

/** whether `more` still fits, in place of `was` */
bool load_fits(size_t was, size_t more) {
    if (!load_held.cap)
        return true;
    // a block from before the budget was never counted
    const size_t rest = load_held.now > was ? load_held.now - was : 0;
    return more <= load_held.cap && rest <= load_held.cap - more;
}

void load_moved(size_t was, size_t now) {
    if (load_held.cap)
        load_held.now = (load_held.now > was ? load_held.now - was : 0) + now;
}
}

void* wasm_alloc(unsigned int size) {
    if (!load_fits(0, size))
        return nullptr;
    void* p = heap::counted_alloc(statistics::wasm_bytes, size);
    if (p)
        load_moved(0, size);
    return p;
}

void* wasm_realloc(void* ptr, unsigned int size) {
    const size_t was = heap::counted_size(ptr);
    if (!load_fits(was, size))
        return nullptr;
    void* p = heap::counted_realloc(statistics::wasm_bytes, ptr, size);
    if (p)
        load_moved(was, size);
    return p;
}

void wasm_free(void* ptr) {
    load_moved(heap::counted_size(ptr), 0);
    heap::counted_free(statistics::wasm_bytes, ptr);
}

wasm_budget::wasm_budget(size_t bytes) {
    load_held = {bytes, 0};
}

wasm_budget::~wasm_budget() {
    load_held = {};
}

}
