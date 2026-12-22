// Fuzz target for a stored function's Luau source, compiled, loaded and run the way
// SETF checks one (compile_entry in src/foreign/luau_compiler.cpp). A state has a
// cap on its memory and on how long it runs, as barch gives it.
// TODO 1153.
#include "lua.h"
#include "lualib.h"
#include "luacode.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>

namespace {
struct limits {
    size_t used{0};
    int left{2000};         // interrupts: a loop's turns and calls
};

void* capped(void* ud, void* p, size_t was, size_t want) {
    auto& l = *static_cast<limits*>(ud);
    if (want == 0) {
        std::free(p);
        l.used -= was;
        return nullptr;
    }
    if (want > was && l.used + (want - was) > (32u << 20)) return nullptr;
    void* out = std::realloc(p, want);
    if (out) l.used += want - was;
    return out;
}

void interrupt(lua_State* L, int gc) {
    if (gc >= 0) return;    // inside the collector, where nothing can be raised
    if (--static_cast<limits*>(lua_callbacks(L)->userdata)->left < 0)
        luaL_error(L, "out of time");
}
} // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size > 65536) return 0;
    size_t n = 0;
    char* bytecode = luau_compile((const char*) data, size, nullptr, &n);
    if (!bytecode) return 0;
    limits l;
    if (lua_State* L = lua_newstate(capped, &l)) {
        lua_callbacks(L)->userdata = &l;
        lua_callbacks(L)->interrupt = interrupt;
        // no print: it would fill the fuzzer's output
        for (const luaL_Reg& lib : {luaL_Reg{"", luaopen_base}, {LUA_TABLIBNAME, luaopen_table},
                                    {LUA_STRLIBNAME, luaopen_string}, {LUA_MATHLIBNAME, luaopen_math},
                                    {LUA_BITLIBNAME, luaopen_bit32}, {LUA_BUFFERLIBNAME, luaopen_buffer},
                                    {LUA_UTF8LIBNAME, luaopen_utf8}, {LUA_COLIBNAME, luaopen_coroutine}}) {
            lua_pushcfunction(L, lib.func, nullptr);
            lua_pushstring(L, lib.name);
            lua_call(L, 1, 0);
        }
        lua_pushnil(L);
        lua_setglobal(L, "print");
        if (luau_load(L, "=barch", bytecode, n, 0) == 0)
            lua_pcall(L, 0, 0, 0);
        lua_close(L);
        // it gave back all it took
        if (l.used != 0) std::abort();
    }
    std::free(bytecode);
    return 0;
}
