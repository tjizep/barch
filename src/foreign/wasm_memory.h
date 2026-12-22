#ifndef BARCH_FOREIGN_WASM_MEMORY_H
#define BARCH_FOREIGN_WASM_MEMORY_H

//
// The memory WAMR runs on, counted, and capped while it reads a module - TODO 820, 1153.
//

#include <cstddef>

namespace barch::foreign {

void* wasm_alloc(unsigned int size);
void* wasm_realloc(void* ptr, unsigned int size);
void wasm_free(void* ptr);

/**
 * While one of these is alive, what this thread has WAMR hold at once stays under
 * `bytes`, and an allocation past that fails - TODO 1153. A module says how many types
 * or locals it has, and WAMR makes room for them, zeroed, before it reads the first.
 * A module of a hundred bytes had it fill gigabytes.
 */
class wasm_budget {
public:
    explicit wasm_budget(size_t bytes);
    ~wasm_budget();
    wasm_budget(const wasm_budget&) = delete;
    wasm_budget& operator=(const wasm_budget&) = delete;
};

/** plenty for reading any module of `size` bytes: a loaded one is a few times its size */
constexpr size_t wasm_load_budget(size_t size) {
    return ((size_t) 16 << 20) + 64 * size;
}

}

#endif
