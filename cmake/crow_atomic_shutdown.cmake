# Make Crow's shutting_down_ flag atomic.
#
# HTTP STOP calls Server::stop(), which sets shutting_down_. The acceptor
# thread reads it in do_accept(). The flag is a plain bool, and nothing orders
# the two threads, so TSan reports a data race on every HTTP STOP. See TODO
# 1053.
#
# std::atomic<bool> keeps the same uses: `shutting_down_ = true` and
# `!shutting_down_` still compile, and both are now sequentially consistent.
# http_server.h already includes <atomic>.
#
# Same shape as wamr_budget_hook.cmake: idempotent, and a configure that can't
# find the anchor fails rather than building the race back in.

if (NOT DEFINED CROW_HTTP_SERVER_H)
    message(FATAL_ERROR "crow_atomic_shutdown: CROW_HTTP_SERVER_H is not set")
endif ()
if (NOT EXISTS "${CROW_HTTP_SERVER_H}")
    message(FATAL_ERROR "crow_atomic_shutdown: no such file ${CROW_HTTP_SERVER_H}")
endif ()

file(READ "${CROW_HTTP_SERVER_H}" _crow_src)

if (_crow_src MATCHES "barch_atomic_shutdown")
    return()                                    # already patched
endif ()

set(_anchor "        bool shutting_down_ = false;")
set(_patched "        // barch_atomic_shutdown: stop() writes this while the acceptor
        // thread reads it. See TODO 1053.
        std::atomic<bool> shutting_down_{false};")

string(FIND "${_crow_src}" "${_anchor}" _at)
if (_at EQUAL -1)
    message(FATAL_ERROR
        "crow_atomic_shutdown: shutting_down_ in ${CROW_HTTP_SERVER_H} is not the "
        "shape this patch expects. Crow has changed - check whether stop() and "
        "do_accept() still share a plain bool, and if so, update the anchor. "
        "See TODO 1053.")
endif ()

string(REPLACE "${_anchor}" "${_patched}" _crow_src "${_crow_src}")
file(WRITE "${CROW_HTTP_SERVER_H}" "${_crow_src}")
message(STATUS "Patched Crow's shutting_down_ to std::atomic<bool> (TODO 1053)")
