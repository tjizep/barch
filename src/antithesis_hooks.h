#pragma once
// Antithesis assertions - TODO 1059.
//
// A normal build defines nothing, and each macro is a no-op. The Antithesis
// image builds with -DBARCH_ANTITHESIS and the SDK header on the include path.
// See soak_testing/README.md.
//
// The SDK needs clang 16 or later and C++20. It loads libvoidstar.so itself.
// Outside Antithesis it writes nothing, unless ANTITHESIS_SDK_LOCAL_OUTPUT
// names a file.
//
// Details are an initializer for antithesis::JSON, e.g. {{"group", n}}.
// Without the SDK they aren't evaluated.

#if defined(BARCH_ANTITHESIS)
#include <antithesis_sdk.h>
#define BARCH_ALWAYS(cond, message, ...) ALWAYS(cond, message, __VA_ARGS__)
#define BARCH_SOMETIMES(cond, message, ...) SOMETIMES(cond, message, __VA_ARGS__)
#define BARCH_REACHABLE(message, ...) REACHABLE(message, __VA_ARGS__)
#define BARCH_UNREACHABLE(message, ...) UNREACHABLE(message, __VA_ARGS__)
#else
#define BARCH_ALWAYS(...) ((void) 0)
#define BARCH_SOMETIMES(...) ((void) 0)
#define BARCH_REACHABLE(...) ((void) 0)
#define BARCH_UNREACHABLE(...) ((void) 0)
#endif
