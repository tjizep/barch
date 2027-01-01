cmake_minimum_required(VERSION 3.22)
project(barch VERSION 0.5.8 LANGUAGES C CXX)
enable_testing()
set(TARGETS barch lbarch)
# Get the current git commit hash for versioning purposes
execute_process(
        COMMAND git rev-parse HEAD
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        OUTPUT_VARIABLE GIT_COMMIT_HASH
        OUTPUT_STRIP_TRAILING_WHITESPACE
        ERROR_QUIET
)

# Fallback if git is not available
if(NOT GIT_COMMIT_HASH)
    set(GIT_COMMIT_HASH "unknown")
endif()

# Generate the barch version header file
configure_file(
        ${CMAKE_CURRENT_SOURCE_DIR}/src/version.h.in
        ${CMAKE_CURRENT_BINARY_DIR}/generated/version.h
)

include_directories(${CMAKE_CURRENT_BINARY_DIR}/generated)

message("barch version: ${PROJECT_VERSION} (commit: ${GIT_COMMIT_HASH})")

if (NOT ADD_ZSTD_COMPRESSION)
    set(ADD_ZSTD_COMPRESSION ON)
endif ()
if (NOT ADD_FAST_FLOAT)
    set(ADD_FAST_FLOAT ON)
endif ()
if (NOT USE_ASIO)
    set(USE_ASIO ON)
endif ()
if (NOT ADD_SWIG)
    set(ADD_SWIG ON)
endif ()

if (NOT ADD_FMT)
    set(ADD_FMT ON)
endif ()

if (NOT TEST_OD)
    set(TEST_OD ON)
endif ()
if (NOT USE_LIBURING)
    set(USE_LIBURING ON)
endif ()
if (NOT USE_OPENSSL)
    set(USE_OPENSSL ON)
endif ()

# These were `if (NOT X) set(X ON) endif()`, which reads like "default to on"
# and is not: an explicit -DGEN_JNI=OFF is precisely the case that sets it back
# on, so the switch could not be switched. option() defaults the same way and
# leaves a -D alone. See TODO 211.
# Both bindings are off by default. They need a jdk or an openresty luajit that
# most machines building barch do not have, and until now the build looked for
# them on every configure and quietly produced nothing - the CI has been
# printing "Did not find Java and Jni libraries" on every run for as long as
# there has been a CI. Ask for them:
#
#   cmake -B build -DGEN_JNI=ON      # barchjni, barchj.jar, the mvn install
#   cmake -B build -DGEN_LUA=ON      # barchlua for luajit
#
# ADD_LUAU is a different thing and stays on: that is the embedded interpreter
# the stored functions run in, not an optional binding.
option(GEN_LUA "Generate the luajit binding (needs openresty luajit)" OFF)
option(GEN_JNI "Generate the java/jni binding and jar (needs a jdk)" OFF)
option(ADD_LUAU "Build the embedded luau interpreter" ON)
# Stored functions written as WebAssembly modules, run by WAMR - TODO 820 and
# WASM-PLAN.md. Off until it's past phase 1. Needs ADD_LUAU, because the call path
# both share lives in the Luau driver.
option(BUILD_OPENSSL "Build a static OpenSSL instead of using the system's" OFF)
option(ADD_WASM "Build WAMR and allow stored functions written in WebAssembly" OFF)
option(COVERAGE "Enable code coverage reporting" OFF)
# NuRaft and libgossip, for the clustering work in docs/CLUSTERING.md. Off until
# there's more than a spike to build - TODO 609
option(BARCH_CLUSTER "Fetch NuRaft and libgossip and build the cluster spike test" OFF)
# Coverage-guided fuzz targets under test/fuzz/ - TODO 1075, TEST-PLAN.md Phase 2
option(FUZZ "Build fuzz targets under test/fuzz/" OFF)

set(CMAKE_CPP_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(USE_AVX_INSTRUCTIONS ON)

# The -march value. native suits a local build. A binary that ships, such as a
# release tarball, runs on whatever CPU the user has, so the release workflows set
# x86-64-v3 (AVX2, Haswell and later). x86-64-v2 suits older CPUs. win32/ has
# the same option - TODO 1032.
set(BARCH_MARCH "native" CACHE STRING "-march for the build")

#remove -Werror because fmtlib -fanalyzer
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++20 -march=${BARCH_MARCH} -Wanalyzer-malloc-leak -Wanalyzer-double-free -Wall -Wextra -Wsign-compare -Wundef -Wno-format-zero-length -Wpointer-arith -Wno-missing-braces -Wno-missing-field-initializers -Wno-missing-attributes")

# A sanitized build, for running the short test set against - see TODO 206 and
# ci/README.md. -DSANITIZE=thread is the one that has earned its keep: it found
# DONE 186, 188, 190 and 192. -DSANITIZE=address is wired the same way but has
# not been run to a clean pass yet.
#
# Use RelWithDebInfo with it. Release turns on -flto, and a sanitizer wants
# frame pointers and readable stacks more than it wants the last of the inlining.
set(SANITIZE "" CACHE STRING "Build with a sanitizer: thread, address, undefined, address,undefined, or empty")
set_property(CACHE SANITIZE PROPERTY STRINGS "" thread address undefined "address,undefined")
if (SANITIZE)
    if (NOT SANITIZE STREQUAL "thread"
            AND NOT SANITIZE STREQUAL "address"
            AND NOT SANITIZE STREQUAL "undefined"
            AND NOT SANITIZE STREQUAL "address,undefined")
        message(FATAL_ERROR "SANITIZE must be 'thread', 'address', 'undefined', or 'address,undefined', got '${SANITIZE}'")
    endif ()
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=${SANITIZE} -fno-omit-frame-pointer -g")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=${SANITIZE} -fno-omit-frame-pointer -g")
    set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} -fsanitize=${SANITIZE}")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=${SANITIZE}")
    message("Building with the ${SANITIZE} sanitizer")
endif ()

if (COVERAGE)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} --coverage -fprofile-arcs -ftest-coverage -fprofile-update=atomic")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} --coverage")
    set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} --coverage")
    message("Code coverage enabled")
endif ()

if (CMAKE_BUILD_TYPE STREQUAL "Debug")
    #set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=address")
    #set(CMAKE_SHARED_LINKER_FLAGS "${CMAKE_SHARED_LINKER_FLAGS} -fsanitize=address")
endif ()

if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

set(CMAKE_CXX_FLAGS_DEBUG
        "-g3 -fno-omit-frame-pointer -mno-avx512f")
set(CMAKE_CXX_FLAGS_RELWITHDEBINFO
        "-O2 -g -fno-omit-frame-pointer")
# Release dropped -flto when the unity build went in, on the grounds that the
# unity build already gets most of the cross translation unit inlining. Measured
# rather than assumed, all with UNITY_BUILD on:
#
#              clean barchd   binary     SET / GET rps, -c 32 -P 8, best of 3
#   -flto        103.0s       16.08 MB   867k / 856k
#   no -flto      42.6s       17.30 MB   866k / 858k
#
# So LTO was costing 60s of build time for a difference in throughput that three
# alternating runs could not separate from noise, and buying back 1.2 MB of
# binary. Worth knowing what that benchmark does and does not cover: it is
# pipelined SET and GET through the resp path, so it exercises the hot path well
# and says nothing about the colder code LTO might also have been inlining.
set(CMAKE_CXX_FLAGS_RELEASE
        "-O3 -funroll-all-loops -frename-registers")

if (CMAKE_BUILD_TYPE STREQUAL "RelWithDebInfo")
    message("Using debuggable optimizations")
endif ()

# timeout dumps and writer backtraces on the shard latch. the backtrace
# on every unique acquire is the expensive part, so Release leaves it
# off. Debug / RelWithDebInfo keep it. -DBARCH_LOCK_DEBUG=ON for a
# Release build that still dumps (slow CI).
if (CMAKE_BUILD_TYPE STREQUAL "Release")
    option(BARCH_LOCK_DEBUG "Latch timeout dumps and writer backtraces" OFF)
else ()
    option(BARCH_LOCK_DEBUG "Latch timeout dumps and writer backtraces" OFF)
endif ()
if (BARCH_LOCK_DEBUG)
    add_compile_definitions(BARCH_LOCK_DEBUG)
    message("Latch timeout dumps enabled")
endif ()
# maybe one day we may want boost
#find_package(Boost REQUIRED)
# include boost for all targets
#include_directories(${Boost_INCLUDE_DIRS})

set(PYTHON3_EXEC ${CMAKE_BINARY_DIR}/venv/bin/python3)
# what every test command that runs a built program goes through: nothing in a
# normal build, the sanitizer's setarch, preload and options in one - TODO 513
set(SANITIZER_RUN "")
if (SANITIZE)
    # _barch.so is dlopened by python, so the sanitizer runtime is not in the
    # process when it starts and its interceptors never install - it has to be
    # preloaded. And the runtimes lay out their own shadow memory, which ASLR
    # can land on top of: without setarch -R, TSan dies with "unexpected memory
    # mapping" before the first test runs. See ci/README.md.
    # 66 means a sanitizer finding fails the test that produced it. That started at
    # 0, because the tail of known races would have failed every test in the set and
    # taught everyone to ignore it; the tail is empty now - the short set runs clean
    # under TSan - so a new report is a regression and should fail. Set
    # -DSANITIZE_EXITCODE=0 to go back to reporting without failing, which is what
    # ASan still needs.
    set(SANITIZE_EXITCODE 66 CACHE STRING "Exit code a sanitizer finding produces: 0 reports, 66 fails")
    set(_san_env "")
    set(_san_preload_list "")

    macro(_barch_find_san_lib _out_var)
        set(${_out_var} "")
        foreach (_lib ${ARGN})
            execute_process(COMMAND ${CMAKE_CXX_COMPILER} -print-file-name=${_lib}
                    OUTPUT_VARIABLE _found OUTPUT_STRIP_TRAILING_WHITESPACE)
            if (EXISTS "${_found}")
                set(${_out_var} "${_found}")
                break()
            endif ()
        endforeach ()
    endmacro()

    if (SANITIZE STREQUAL "thread")
        if (NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            _barch_find_san_lib(_tsan_rt libtsan.so.2 libtsan.so.0 libtsan.so)
            if (NOT _tsan_rt)
                message(FATAL_ERROR "no thread sanitizer runtime found to preload")
            endif ()
            list(APPEND _san_preload_list "${_tsan_rt}")
        endif ()
        list(APPEND _san_env "TSAN_OPTIONS=halt_on_error=0 exitcode=${SANITIZE_EXITCODE} history_size=4 suppressions=${CMAKE_SOURCE_DIR}/ci/tsan.supp")
    endif ()

    if (SANITIZE STREQUAL "address" OR SANITIZE STREQUAL "address,undefined")
        if (NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            _barch_find_san_lib(_asan_rt libasan.so.8 libasan.so.6 libasan.so)
            if (NOT _asan_rt)
                message(FATAL_ERROR "no address sanitizer runtime found to preload")
            endif ()
            list(APPEND _san_preload_list "${_asan_rt}")
        endif ()
        # python allocates plenty it never frees by design; leak checking here
        # reports the interpreter, not barch
        list(APPEND _san_env "ASAN_OPTIONS=halt_on_error=0 exitcode=${SANITIZE_EXITCODE} detect_leaks=0")
    endif ()

    if (SANITIZE STREQUAL "undefined" OR SANITIZE STREQUAL "address,undefined")
        if (NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            _barch_find_san_lib(_ubsan_rt libubsan.so.1 libubsan.so)
            if (NOT _ubsan_rt)
                message(FATAL_ERROR "no undefined sanitizer runtime found to preload")
            endif ()
            list(APPEND _san_preload_list "${_ubsan_rt}")
        endif ()
        # Unlike ASan and TSan, GCC's libubsan exits 0 when halt_on_error=0 even
        # with exitcode set, so halt_on_error must follow SANITIZE_EXITCODE.
        if (SANITIZE_EXITCODE EQUAL 0)
            list(APPEND _san_env "UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=0")
        else ()
            list(APPEND _san_env "UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1:exitcode=${SANITIZE_EXITCODE}")
        endif ()
    endif ()

    # ASan also needs libstdc++ preloaded, ahead of when python dlopens
    # _barch.so - TODO 332.
    #
    # ASan resolves the real function behind each of its interceptors at its own
    # init, from whatever is loaded then. libstdc++ is not: it arrives later,
    # pulled in by _barch.so, so `real___cxa_throw` stays null - and the first
    # exception thrown on any thread aborts the process with
    #
    #   AddressSanitizer: CHECK failed: asan_interceptors.cpp:458
    #     "((__interception::real___cxa_throw)) != (0)" (0x0, 0x0)
    #
    # which looked like three broken tests (TestFunctions, TestFunctionSync,
    # TestFetchLuau - the ones whose Luau paths throw) and is neither barch's
    # fault nor a real finding. Naming libstdc++ in the preload puts it in the
    # process before ASan initialises, and the interceptor resolves.
    #
    # TSan is left alone: it does not CHECK-fail here and its set is clean, so
    # there is nothing to fix and a change would only risk a working setup.
    if ((SANITIZE STREQUAL "address" OR SANITIZE STREQUAL "address,undefined")
            AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        execute_process(COMMAND ${CMAKE_CXX_COMPILER} -print-file-name=libstdc++.so.6
                OUTPUT_VARIABLE _stdcpp OUTPUT_STRIP_TRAILING_WHITESPACE)
        if (EXISTS "${_stdcpp}")
            list(APPEND _san_preload_list "${_stdcpp}")
            message("Also preloading: ${_stdcpp}")
        else ()
            message(WARNING "no libstdc++.so.6 to preload - expect __cxa_throw CHECK failures")
        endif ()
    endif ()
    string(JOIN ":" SANITIZER_PRELOAD ${_san_preload_list})
    if (SANITIZER_PRELOAD)
        message("Sanitizer preload: ${SANITIZER_PRELOAD}")
        set(SANITIZER_RUN setarch -R env "LD_PRELOAD=${SANITIZER_PRELOAD}" ${_san_env})
    else ()
        set(SANITIZER_RUN setarch -R env ${_san_env})
    endif ()
    set(PYTHON3_EXEC ${SANITIZER_RUN} ${CMAKE_BINARY_DIR}/venv/bin/python3)
endif ()

set(TEST_BUILD_DIR build)

if (CMAKE_BUILD_TYPE STREQUAL "Release")

else ()
    set(TEST_BUILD_DIR ${CMAKE_BUILD_TYPE})

endif ()

message("The TEST_BUILD_DIR is ${TEST_BUILD_DIR}")

include(FetchContent)
include(ExternalProject)

if (USE_OPENSSL)
    message("Using OpenSSL")
    if (BUILD_OPENSSL)
        FetchContent_Declare(
            openssl
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
            #SOURCE_SUBDIR build/cmake
            URL "https://github.com/openssl/openssl/releases/download/openssl-3.6.0/openssl-3.6.0.tar.gz"
        )

        FetchContent_MakeAvailable(openssl)

        # For distributions with no static OpenSSL, such as Arch and Fedora -
        # TODO 837. The libraries are built once, at configure time, and only
        # the libraries: build_libs skips the apps, the tests and the docs.
        # Shared stays on in Configure, because then the objects in the .a
        # files are position independent, and they end up in shared modules.
        if (NOT EXISTS ${openssl_SOURCE_DIR}/libcrypto.a)
            cmake_host_system_information(RESULT _openssl_jobs QUERY NUMBER_OF_PHYSICAL_CORES)
            execute_process(COMMAND ./Configure
                WORKING_DIRECTORY ${openssl_SOURCE_DIR}
                RESULT_VARIABLE _openssl_result)
            if (NOT _openssl_result EQUAL 0)
                message(FATAL_ERROR "OpenSSL Configure failed: ${_openssl_result}")
            endif ()
            execute_process(COMMAND make -j${_openssl_jobs} build_libs
                WORKING_DIRECTORY ${openssl_SOURCE_DIR}
                RESULT_VARIABLE _openssl_result)
            if (NOT _openssl_result EQUAL 0)
                message(FATAL_ERROR "OpenSSL build failed: ${_openssl_result}")
            endif ()
        endif ()
        # Cache entries, so curl's own find_package(OpenSSL) takes this
        # build too, not the system's shared one. FindOpenSSL also asks
        # pkg-config what a static OpenSSL links against. The system's
        # openssl.pc gives the system's answer, and on Arch that is zlib,
        # which this build doesn't use. The build writes .pc files that
        # describe itself, so they go first.
        set(ENV{PKG_CONFIG_PATH} "${openssl_SOURCE_DIR}:$ENV{PKG_CONFIG_PATH}")
        set(OPENSSL_INCLUDE_DIR ${openssl_SOURCE_DIR}/include CACHE PATH "" FORCE)
        set(OPENSSL_CRYPTO_LIBRARY ${openssl_SOURCE_DIR}/libcrypto.a CACHE FILEPATH "" FORCE)
        set(OPENSSL_SSL_LIBRARY ${openssl_SOURCE_DIR}/libssl.a CACHE FILEPATH "" FORCE)
        set(OPENSSL_USE_STATIC_LIBS on)
        find_package(OpenSSL REQUIRED COMPONENTS Crypto SSL)
        include_directories(${OPENSSL_INCLUDE_DIR})
        set(OPENSSL_LIB_PATH ${OPENSSL_SSL_LIBRARY} ${OPENSSL_CRYPTO_LIBRARY})
        message("OpenSSL static Linking against ${OPENSSL_LIB_PATH}")
    else()
        set(OPENSSL_USE_STATIC_LIBS on)
        find_package(OpenSSL COMPONENTS Crypto SSL)
        # Avoid a rare circumstance of not finding all components but the end-user did their
        # own call for OpenSSL, which might trick us into thinking we'd otherwise have what we wanted
        if(OPENSSL_FOUND)
            include_directories(${OPENSSL_INCLUDE_DIR})
            message(STATUS "OpenSSL libs: " ${OPENSSL_LIBRARIES})
            set(OPENSSL_LIB_PATH ${OPENSSL_LIBRARIES})
            message("OpenSSL static Linking against ${OPENSSL_LIB_PATH}")
        else()
            message(STATUS "Did not find OpenSSL libs use -DBUILD_OPENSSL to build it")
        endif()


    endif ()

endif ()

if (USE_LIBURING)
    message("Using liburing")
    FetchContent_Declare(
            liburing
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
            #SOURCE_SUBDIR build/cmake
            URL "https://github.com/axboe/liburing/archive/refs/tags/liburing-2.11.tar.gz"
    )
    FetchContent_MakeAvailable(liburing)
    execute_process(COMMAND ./configure --cc=gcc --cxx=g++
            WORKING_DIRECTORY ${liburing_SOURCE_DIR})
    execute_process(COMMAND make -j4
            WORKING_DIRECTORY ${liburing_SOURCE_DIR})
    include_directories(SYSTEM ${liburing_SOURCE_DIR}/src/include)
    set(LIBURING_LIB_PATH ${liburing_SOURCE_DIR}/src/liburing.a)
else ()
    message("Liburing not used")
endif()

if (USE_ASIO)
    message("Using std alone ASIO")
    FetchContent_Declare(
            asio
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
            #SOURCE_SUBDIR build/cmake
            URL "https://github.com/chriskohlhoff/asio/archive/refs/tags/asio-1-36-0.tar.gz"
    )
    FetchContent_MakeAvailable(asio)
    include_directories(SYSTEM ${asio_SOURCE_DIR}/asio/include)
else ()
    message("asio not used use -USE_ASIO=ON")
endif()

# Phase 0 of docs/CLUSTERING.md - TODO 609. Both libraries are built here from
# their sources, against the asio above, rather than through their own
# CMakeLists: NuRaft's looks for its own asio and builds examples, and
# libgossip's wants git submodules a release tarball doesn't have. SOURCE_SUBDIR
# names a directory that isn't there, so MakeAvailable only downloads.
if (BARCH_CLUSTER)
    if (NOT USE_ASIO)
        message(FATAL_ERROR "BARCH_CLUSTER needs USE_ASIO")
    endif ()
    message("Fetching NuRaft and libgossip for the cluster spike")
    FetchContent_Declare(
            nuraft
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
            SOURCE_SUBDIR fetch-only
            # the barch branch of the fork: v3.0.0 plus barch's fixes, one
            # commit each (TODO 615, 623, 675, 1020, 1143, 1153, 1156) - TODO 1054
            URL "https://github.com/tjizep/NuRaft/archive/cbe207a01522a0caf2ff2ae32aa1a4635f78c4b6.tar.gz"
            URL_HASH SHA256=351f68c40fb0f19722bd0367d9d22d101669edf1324a3cc08d3cf8db2a789db5
    )
    FetchContent_Declare(
            libgossip
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
            SOURCE_SUBDIR fetch-only
            URL "https://github.com/caomengxuan666/libgossip/archive/refs/tags/v1.4.2.tar.gz"
            URL_HASH SHA256=9ebda62923dc25bd056c4c6fbdc0f79098d6a51730910f8d32b59fd6760a37b3
    )
    # libgossip's json serializer; a submodule there, so not in its tarball. The
    # release asset server has refused it (HTTP 618), so the same file from the
    # repository is tried next; the hash holds for both - TODO 1017
    FetchContent_Declare(
            nlohmann_json
            DOWNLOAD_NO_EXTRACT TRUE
            URL "https://github.com/nlohmann/json/releases/download/v3.12.0/json.hpp"
                "https://raw.githubusercontent.com/nlohmann/json/v3.12.0/single_include/nlohmann/json.hpp"
            URL_HASH SHA256=aaf127c04cb31c406e5b04a63f1ae89369fccde6d8fa7cdda1ed4f32dfc5de63
    )
    FetchContent_MakeAvailable(nuraft libgossip nlohmann_json)

    # what libgossip's CMakeLists would generate, and json.hpp where it includes it from
    set(_cluster_gen ${CMAKE_BINARY_DIR}/cluster_gen)
    file(WRITE ${_cluster_gen}/core/version.hpp
            "#pragma once\n"
            "#define LIBGOSSIP_VERSION_MAJOR 1\n"
            "#define LIBGOSSIP_VERSION_MINOR 4\n"
            "#define LIBGOSSIP_VERSION_PATCH 2\n"
            "#define LIBGOSSIP_VERSION \"1.4.2\"\n"
            "#define LIBGOSSIP_NAME \"libgossip\"\n")
    configure_file(${nlohmann_json_SOURCE_DIR}/json.hpp ${_cluster_gen}/nlohmann/json.hpp COPYONLY)

    # the same list as RAFT_CORE in NuRaft's CMakeLists, plus the asio rpc
    set(_nuraft_src
            buffer buffer_serializer cluster_config crc32 error_code global_mgr
            handle_append_entries handle_client_request handle_custom_notification
            handle_commit handle_join_leave handle_priority handle_snapshot_sync
            handle_timeout handle_user_cmd handle_vote launcher log_entry peer
            raft_server snapshot snapshot_sync_ctx snapshot_sync_req srv_config
            stat_mgr asio_service)
    list(TRANSFORM _nuraft_src PREPEND ${nuraft_SOURCE_DIR}/src/)
    list(TRANSFORM _nuraft_src APPEND .cxx)
    add_library(barch_nuraft STATIC ${_nuraft_src})
    # linked into lbarch and the python module, which are shared
    set_target_properties(barch_nuraft PROPERTIES POSITION_INDEPENDENT_CODE ON)
    # SYSTEM, so their headers' warnings don't land in barch's build output
    target_include_directories(barch_nuraft SYSTEM PUBLIC
            ${asio_SOURCE_DIR}/asio/include
            ${nuraft_SOURCE_DIR}/include
            ${nuraft_SOURCE_DIR}/include/libnuraft
            ${nuraft_SOURCE_DIR}/src)
    target_compile_definitions(barch_nuraft PUBLIC ASIO_STANDALONE)
    target_compile_options(barch_nuraft PRIVATE -w)
    # NuRaft ships as a release build, asserts off. One of them is wrong:
    # check_leadership_validity counts the peers that stopped answering, lists them a
    # moment later and asserts the two agree, and after a pause a peer can cross
    # the threshold in between. That aborted a leader resumed from SIGSTOP - TODO 613
    target_compile_definitions(barch_nuraft PRIVATE NDEBUG)
    if (MINGW)
        # tracer.hxx uses MSVC's SAL annotation whenever _WIN32 is set
        target_compile_definitions(barch_nuraft PRIVATE "_Printf_format_string_=")
    endif ()
    if (USE_OPENSSL)
        target_link_libraries(barch_nuraft PUBLIC ${OPENSSL_LIB_PATH})
    else ()
        target_compile_definitions(barch_nuraft PUBLIC SSL_LIBRARY_NOT_FOUND=1)
    endif ()
    find_package(Threads REQUIRED)
    target_link_libraries(barch_nuraft PUBLIC Threads::Threads)

    # the C bindings (gossip_c, gossip_net_c) are left out
    add_library(barch_gossip STATIC
            ${libgossip_SOURCE_DIR}/src/core/gossip_core.cpp
            ${libgossip_SOURCE_DIR}/src/core/gossip_manager.cpp
            ${libgossip_SOURCE_DIR}/src/core/node_id_utils.cpp
            ${libgossip_SOURCE_DIR}/src/net/json_serializer.cpp
            ${libgossip_SOURCE_DIR}/src/net/serializer_factory.cpp
            ${libgossip_SOURCE_DIR}/src/net/tcp_transport.cpp
            ${libgossip_SOURCE_DIR}/src/net/transport_factory.cpp
            ${libgossip_SOURCE_DIR}/src/net/udp_transport.cpp)
    target_include_directories(barch_gossip SYSTEM PUBLIC
            ${asio_SOURCE_DIR}/asio/include
            ${libgossip_SOURCE_DIR}/include
            ${libgossip_SOURCE_DIR}/third_party
            ${_cluster_gen})
    # a static library: without this, Windows builds mark every class dllimport
    target_compile_definitions(barch_gossip PUBLIC ASIO_STANDALONE LIBGOSSIP_STATIC_DEFINE)
    target_compile_options(barch_gossip PRIVATE -w)
    target_link_libraries(barch_gossip PUBLIC Threads::Threads)
endif ()
if (ADD_ZSTD_COMPRESSION)
    message("Using ZSTD compression")
    set(ZSTD_BUILD_STATIC ON)
    set(ZSTD_BUILD_SHARED OFF)

    FetchContent_Declare(
            zstd
            DOWNLOAD_EXTRACT_TIMESTAMP TRUE
            SOURCE_SUBDIR build/cmake
            URL "https://github.com/facebook/zstd/releases/download/v1.5.7/zstd-1.5.7.tar.gz"
    )
else ()
    message("ZSTD compression not used use -DADD_ZSTD_COMPRESSION=ON")
endif()
if (ADD_FAST_FLOAT)
    # Pinned to v8.4.0 - TODO 39. It was `main`, so each configure fetched and
    # could move it. win32/CMakeLists.txt pins the same one; move them together.
    FetchContent_Declare(
            fast_float
            GIT_REPOSITORY https://github.com/fastfloat/fast_float.git
            GIT_TAG 517e6b8e008341fc4ebf80cc709d8b51610a888e # v8.4.0
    )
    FetchContent_MakeAvailable(fast_float)
    include_directories(SYSTEM ${fast_float_SOURCE_DIR}/include)
endif ()
if (ADD_FMT)

    FetchContent_Declare(
            fmt
            GIT_REPOSITORY https://github.com/fmtlib/fmt
            GIT_TAG        123913715afeb8a437e6388b4473fcc4753e1c9a) # 11.4
    SET(BUILD_SHARED_LIBS FALSE)
    SET(CMAKE_POSITION_INDEPENDENT_CODE TRUE)
    FetchContent_MakeAvailable(fmt)
    include_directories(SYSTEM ${fmt_SOURCE_DIR}/include)
endif ()

if (ADD_ZSTD_COMPRESSION)
    FetchContent_MakeAvailable(zstd)
    include_directories(SYSTEM ${zstd_SOURCE_DIR}/lib)
    if (TARGET libzstd_static)
        target_compile_options(libzstd_static PRIVATE -w)
    endif ()
endif ()

if (ADD_LUAU)
    message("Using Luau for foreign miss scripts")
    set(LUAU_BUILD_CLI OFF CACHE BOOL "" FORCE)
    set(LUAU_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(LUAU_BUILD_WEB OFF CACHE BOOL "" FORCE)
    set(LUAU_WERROR OFF CACHE BOOL "" FORCE)
    set(CMAKE_POSITION_INDEPENDENT_CODE TRUE)
    # our -Wextra / -Werror must not leak into Luau. Compiler and Bytecode
    # never get Luau's own -Wno-unused, so unused parameters there have
    # failed CI.
    set(_barch_cxx_flags_saved "${CMAKE_CXX_FLAGS}")
    set(CMAKE_CXX_FLAGS "")
    FetchContent_Declare(
            luau
            GIT_REPOSITORY https://github.com/luau-lang/luau.git
            GIT_TAG 0.734
            GIT_SHALLOW TRUE
    )
    FetchContent_MakeAvailable(luau)
    set(CMAKE_CXX_FLAGS "${_barch_cxx_flags_saved}")
    unset(_barch_cxx_flags_saved)
    foreach (_luau_tgt IN ITEMS
            Luau.Common Luau.Ast Luau.Bytecode Luau.Compiler Luau.VM Luau.CodeGen
            Luau.Config Luau.Analysis Luau.Inliner
            Luau.Require Luau.CLI.lib isocline)
        if (TARGET ${_luau_tgt})
            target_compile_options(${_luau_tgt} PRIVATE -w)
        endif ()
    endforeach ()
    set(BARCH_HAS_LUAU ON)

    # NumKong: header-only C++ types and nk::vector. Scalar kernels stay for
    # a later cut; this is f64/f32/f16/bf16 and their vectors in Luau.
    # Populate the source and add our own INTERFACE target. Their CMake
    # defaults GIT to `master` (the repo is `main`), runs ISA probes at
    # configure time, and puts Clang `-fmodules` on the INTERFACE target.
    #
    # Pinned to v7.8.5 - TODO 600. It was `main`, so the build moved whenever
    # NumKong did: v7.8.5 changed how its dispatch functions are declared on
    # Windows and broke that link overnight (DONE 562). Not shallow, for the reason
    # simdjson isn't: a shallow clone can't reliably fetch an arbitrary commit.
    # win32/CMakeLists.txt pins the same one; move them together.
    FetchContent_Declare(
            numkong
            GIT_REPOSITORY https://github.com/ashvardanian/NumKong.git
            GIT_TAG 337c1cb6e6fbea8c08b3b7b385e392ed95ccab46 # v7.8.5
    )
    # CMake 3.30+ wants MakeAvailable; that would run NumKong's CMake.
    if (POLICY CMP0169)
        cmake_policy(SET CMP0169 OLD)
    endif ()
    FetchContent_GetProperties(numkong)
    if (NOT numkong_POPULATED)
        FetchContent_Populate(numkong)
    endif ()
    if (NOT TARGET numkong)
        add_library(numkong INTERFACE)
        target_include_directories(numkong SYSTEM INTERFACE ${numkong_SOURCE_DIR}/include)
        # NumKong picks the native `__bf16` when the compiler is gcc or clang and
        # the target has bf16, which it tests with `__AVX512BF16__`. gcc only grew
        # the `__bf16` scalar type in 13; 11 and 12 define `__AVX512BF16__` for the
        # intrinsics but have no such type, so `-march=native` on a host that has
        # AVX512-BF16 gives 600 errors starting at `typedef __bf16 nk_bf16_t`.
        # Both halves are needed to see it, which is why it only shows up on the
        # 22.04 job and only on the runners with a new enough CPU.
        # 0 falls back to their `unsigned short`, same two bytes, same layout.
        if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 13)
            target_compile_definitions(numkong INTERFACE NK_NATIVE_BF16=0)
        endif ()
        # NumKong turns its AMX kernels on from the AMX macros alone -
        # NK_TARGET_SAPPHIREAMX gates on __AMX_TILE__ && __AMX_BF16__ &&
        # __AMX_INT8__ - but the headers behind that gate carry
        # `#pragma GCC target(... "avx512fp16" ...)`. gcc grew the amx switches in
        # 11 and avx512fp16 only in 12, so on 11 `-march=native` over a Sapphire
        # Rapids host turns the gate on and then cc1 refuses the pragma with
        # "attribute 'avx512fp16' argument 'target' is unknown". The sibling
        # NK_TARGET_SAPPHIRE escapes it by needing __AVX512FP16__, which gcc 11
        # never defines. Off below 12, which drops the AMX kernels from a build
        # that could not have compiled them anyway. See TODO 404.
        if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 12)
            target_compile_definitions(numkong INTERFACE NK_TARGET_SAPPHIREAMX=0)
        endif ()
    endif ()
    # The SIMD half of NumKong: the C dispatch library behind dots_pack /
    # dots_packed (the packed GEMM nk.matrix matmul runs on). Upstream builds
    # this as nk_shared with its own CMake; here it is a plain static library
    # of the same sources - c/numkong.c plus every c/dispatch_*.c, runtime
    # dispatch on (NK_DYNAMIC_DISPATCH=1) so the kernels probe the CPU they
    # run on rather than the one that built them. Their per-function
    # `#pragma GCC target` attributes carry the ISA flags. Which kernels get
    # compiled at all is set below - TODO 1034. Kept separate from the
    # INTERFACE target because only C files go in it; consumers link both.
    # See TODO 390.
    if (NOT TARGET numkong_dispatch)
        file(GLOB _numkong_dispatch_srcs "${numkong_SOURCE_DIR}/c/numkong.c"
                "${numkong_SOURCE_DIR}/c/dispatch_*.c")
        add_library(numkong_dispatch STATIC ${_numkong_dispatch_srcs})
        target_include_directories(numkong_dispatch SYSTEM PUBLIC ${numkong_SOURCE_DIR}/include)
        target_compile_definitions(numkong_dispatch PUBLIC NK_DYNAMIC_DISPATCH=1)
        # The kernels gate on -march, so x86-64-v3 would drop every AVX-512
        # one. barch_numkong_probes turns on each one the compiler can emit;
        # the dispatcher checks the CPU at run time - TODO 1034.
        target_compile_options(numkong_dispatch PRIVATE -march=${BARCH_MARCH})
        include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/numkong_probes.cmake)
        barch_numkong_probes(numkong_dispatch ${numkong_SOURCE_DIR})
        set_target_properties(numkong_dispatch PROPERTIES POSITION_INDEPENDENT_CODE ON)
        if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 13)
            target_compile_definitions(numkong_dispatch PUBLIC NK_NATIVE_BF16=0)
        endif ()
        # the same avx512fp16 pragma behind the AMX gate - TODO 404. This is the
        # target the 22.04 job died on, at c/dispatch_bf16.c, which reaches three
        # of those headers.
        if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 12)
            target_compile_definitions(numkong_dispatch PUBLIC NK_TARGET_SAPPHIREAMX=0)
        endif ()
    endif ()
    set(BARCH_HAS_NUMKONG ON)
    # Their vector::try_zeros memsets the wrapper structs. Harmless, noisy.
    set_source_files_properties(src/foreign/nk_luau.cpp PROPERTIES
            COMPILE_OPTIONS "-Wno-class-memaccess")
    message("Using NumKong for Luau nk.f32 / nkf32vector")

    # simdjson amalgamated single header. Their CMake is not run.
    #
    # Pinned to a commit, not to `master` - see TODO 336. Every other dependency
    # here is pinned and this one was not, with three consequences that all
    # showed up on one machine: four build directories ended up on four
    # different simdjson commits, so the sanitizer jobs and the ordinary build
    # were not testing the same library; a reconfigure of an existing directory
    # tries to move it to whatever master is now and can fail outright, which is
    # how this was found -
    #
    #   CMake Error at .../simdjson-populate-gitupdate.cmake:216 (message):
    #     error: could not apply 4ac1747... Add SIMDJSON_SAFE_ZERO_CHECK for
    #
    # - and a CI run was not reproducible from the tree.
    #
    # f9c973a is what the ordinary build has been on all along, so it is the one
    # with the most testing behind it rather than the newest. `GIT_SHALLOW` goes
    # with it: a shallow clone cannot reliably fetch an arbitrary commit, only a
    # branch or tag tip, so pinning a SHA and asking for a shallow clone is a
    # combination that works until the commit ages out of the tip's history.
    FetchContent_Declare(
            simdjson
            GIT_REPOSITORY https://github.com/simdjson/simdjson.git
            GIT_TAG f9c973a359ea7de2a4ae02ffec95bae85f68a6d7
    )
    if (POLICY CMP0169)
        cmake_policy(SET CMP0169 OLD)
    endif ()
    FetchContent_GetProperties(simdjson)
    if (NOT simdjson_POPULATED)
        FetchContent_Populate(simdjson)
    endif ()
    add_library(simdjson_amalg OBJECT ${simdjson_SOURCE_DIR}/singleheader/simdjson.cpp)
    set_target_properties(simdjson_amalg PROPERTIES POSITION_INDEPENDENT_CODE ON)
    target_include_directories(simdjson_amalg SYSTEM PUBLIC ${simdjson_SOURCE_DIR}/singleheader)
    target_compile_options(simdjson_amalg PRIVATE -w)
    set(BARCH_HAS_SIMDJSON ON)
    message("Using simdjson for Luau simdjson.parse")

    # Crow is header-only. Their CMake wants find_package(asio); we already have it.
    if (USE_ASIO)
        FetchContent_Declare(
                crow
                # the barch branch of the fork: v1.2.1.2 plus TCP_NODELAY on accept
                # (TODO 234), a deferred end() that keeps its connection (TODO 911)
                # no SO_REUSEADDR on Windows (TODO 599) and a default request
                # with its flags set (TODO 1101) - TODO 1054
                GIT_REPOSITORY https://github.com/tjizep/Crow.git
                GIT_TAG b78461a3af85b5793c9be080be03256b080cc134
        )
        if (POLICY CMP0169)
            cmake_policy(SET CMP0169 OLD)
        endif ()
        FetchContent_GetProperties(crow)
        if (NOT crow_POPULATED)
            FetchContent_Populate(crow)
        endif ()
        # HTTP STOP writes shutting_down_ while the acceptor thread reads it - TODO 1053
        execute_process(
                COMMAND ${CMAKE_COMMAND}
                        -DCROW_HTTP_SERVER_H=${crow_SOURCE_DIR}/include/crow/http_server.h
                        -P ${CMAKE_SOURCE_DIR}/cmake/crow_atomic_shutdown.cmake
                RESULT_VARIABLE _crow_patch_rc
                OUTPUT_VARIABLE _crow_patch_out
                ERROR_VARIABLE _crow_patch_err)
        if (NOT _crow_patch_rc EQUAL 0)
            message(FATAL_ERROR "could not patch Crow: ${_crow_patch_err}")
        endif ()
        if (_crow_patch_out)
            message(STATUS "${_crow_patch_out}")
        endif ()
        set(BARCH_HAS_CROW ON)
        set_property(SOURCE src/http_api.cpp src/foreign/crow_luau.cpp
                APPEND PROPERTY COMPILE_OPTIONS -Wno-undef -Wno-unused-parameter)
        message("Using Crow for Luau HTTP transport()")

        # cofetch is an asio-native async HTTP client, header-only over libcurl,
        # and it is what `http.request(url):get()` inside a stored function runs
        # on. Ubuntu ships no libcurl.a, so static means building curl here.
        #
        # Kept as small as it can usefully be: HTTP, HTTPS, SMTP and SMTPS, no
        # ldap, psl, ssh or brotli, no exe and no tests. TLS reuses the OpenSSL
        # this build already links. That leaves HTTP/1.1 - HTTP/2 would want
        # nghttp2, which is another source build for something no stored function
        # has asked for.
        #
        # SMTP is for `mail.send` (TODO 368). curl's HTTP_ONLY switches it off
        # along with everything else, so the protocols are listed one by one
        # instead: this is HTTP_ONLY's own list minus SMTP.
        set(BUILD_CURL_EXE OFF CACHE BOOL "" FORCE)
        set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
        set(BUILD_STATIC_LIBS ON CACHE BOOL "" FORCE)
        set(BUILD_LIBCURL_DOCS OFF CACHE BOOL "" FORCE)
        set(BUILD_MISC_DOCS OFF CACHE BOOL "" FORCE)
        set(CURL_ENABLE_EXPORT_TARGET OFF CACHE BOOL "" FORCE)
        set(HTTP_ONLY OFF CACHE BOOL "" FORCE)
        foreach (_curl_proto DICT FILE FTP GOPHER IMAP IPFS MQTT POP3 RTSP SMB TELNET TFTP WEBSOCKETS)
            set(CURL_DISABLE_${_curl_proto} ON CACHE BOOL "" FORCE)
        endforeach ()
        set(CURL_DISABLE_SMTP OFF CACHE BOOL "" FORCE)
        set(CURL_USE_OPENSSL ON CACHE BOOL "" FORCE)
        set(CURL_USE_LIBPSL OFF CACHE BOOL "" FORCE)
        set(CURL_USE_LIBSSH2 OFF CACHE BOOL "" FORCE)
        set(CURL_DISABLE_LDAP ON CACHE BOOL "" FORCE)
        set(CURL_DISABLE_LDAPS ON CACHE BOOL "" FORCE)
        set(CURL_BROTLI OFF CACHE BOOL "" FORCE)
        set(CURL_ZSTD OFF CACHE BOOL "" FORCE)
        # curl's CMake reads this to decide shared vs static; it is restored below
        # so nothing else in the build inherits it
        set(BARCH_SAVED_BUILD_SHARED_LIBS ${BUILD_SHARED_LIBS})
        set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
        FetchContent_Declare(
                curl
                DOWNLOAD_EXTRACT_TIMESTAMP TRUE
                URL "https://github.com/curl/curl/releases/download/curl-8_19_0/curl-8.19.0.tar.gz"
        )
        FetchContent_MakeAvailable(curl)
        set(BUILD_SHARED_LIBS ${BARCH_SAVED_BUILD_SHARED_LIBS} CACHE BOOL "" FORCE)
        # everything barch builds ends up in a shared module, so curl's objects
        # have to be position independent even though the library itself is static
        set_property(TARGET libcurl_static PROPERTY POSITION_INDEPENDENT_CODE ON)

        # cofetch is vendored at external/include/cofetch.h rather than fetched,
        # and the copy differs from upstream by one line - TODO 406. It set
        # CURLOPT_PIPEWAIT to 1, which waits for an in-progress connection to a
        # host in the hope of multiplexing over it. There is no HTTP/2 in this
        # build (no nghttp2, see the protocol list above), so nothing can ever
        # multiplex and the wait only queues concurrent requests to one host
        # behind each other - four 1s fetches took 4s instead of 1s, which is
        # what TestFetchLuau caught.
        #
        # A copy rather than a PATCH_COMMAND on the fetch, the way Crow is
        # handled above, for two reasons: it is one 820 line header, the same
        # shape as the six already in external/include, so the change is visible
        # in review rather than living in a patch step that can stop applying;
        # and it was declared `GIT_TAG main`, so the build moved on its own -
        # which is exactly how 404 arrived. Updating it is now a deliberate act.
        if (NOT TARGET cofetch)
            add_library(cofetch INTERFACE)
            # external/include is already on the include path globally, but the
            # target carries it too so anything linking cofetch alone still works
            target_include_directories(cofetch SYSTEM INTERFACE ${CMAKE_SOURCE_DIR}/external/include)
            # consumers of a static curl must say so, or the headers declare the
            # entry points dllimport-style and the link fails on some platforms
            target_compile_definitions(cofetch INTERFACE CURL_STATICLIB)
            target_link_libraries(cofetch INTERFACE libcurl_static)
        endif ()
        set(BARCH_HAS_COFETCH ON)
        set_property(SOURCE src/foreign/fetch_luau.cpp src/foreign/mail_luau.cpp
                APPEND PROPERTY COMPILE_OPTIONS -Wno-undef -Wno-unused-parameter)
        message("Using cofetch for Luau http.request()")
    else ()
        set(BARCH_HAS_CROW OFF)
        set(BARCH_HAS_COFETCH OFF)
    endif ()
else ()
    message("Luau not used; foreign=luau spaces stay off")
    set(BARCH_HAS_LUAU OFF)
    set(BARCH_HAS_NUMKONG OFF)
    set(BARCH_HAS_SIMDJSON OFF)
    set(BARCH_HAS_CROW OFF)
endif ()

set(BARCH_HAS_WASM OFF)
if (ADD_WASM)
    if (NOT BARCH_HAS_LUAU)
        message(FATAL_ERROR "ADD_WASM needs ADD_LUAU: WASM functions are called through the Luau driver")
    endif ()
    # Pinned to the 2.4.5 release commit. Not shallow, for the same reason NumKong
    # isn't: a shallow clone can't reliably fetch an arbitrary commit. Populated
    # rather than made available, because WAMR's top-level CMake builds iwasm and
    # its libraries the way WAMR wants them, not the way barch does. The build is
    # in cmake/wamr, see the comment there.
    FetchContent_Declare(
            wamr
            GIT_REPOSITORY https://github.com/bytecodealliance/wasm-micro-runtime.git
            GIT_TAG 25bd7eb63e828e4bd242cc9b38d260b4b31c6605 # WAMR-2.4.5
    )
    if (POLICY CMP0169)
        cmake_policy(SET CMP0169 OLD)
    endif ()
    FetchContent_GetProperties(wamr)
    if (NOT wamr_POPULATED)
        FetchContent_Populate(wamr)
    endif ()
    # The interpreter calls back into barch when a call's instruction count runs
    # out, so a long call can be sliced and timed out like a Luau one. Patched on
    # every configure for the same reason Crow is, see the script. TODO 821. The
    # same script adds the table lookup store_locked calls the guest back with - TODO 823
    execute_process(
            COMMAND ${CMAKE_COMMAND}
                    -DWAMR_INTERP_FAST_C=${wamr_SOURCE_DIR}/core/iwasm/interpreter/wasm_interp_fast.c
                    -P ${CMAKE_SOURCE_DIR}/cmake/wamr_budget_hook.cmake
            RESULT_VARIABLE _wamr_patch_rc
            OUTPUT_VARIABLE _wamr_patch_out
            ERROR_VARIABLE _wamr_patch_err)
    if (NOT _wamr_patch_rc EQUAL 0)
        message(FATAL_ERROR "could not patch WAMR: ${_wamr_patch_err}")
    endif ()
    if (_wamr_patch_out)
        message(STATUS "${_wamr_patch_out}")
    endif ()
    set(WAMR_ROOT_DIR ${wamr_SOURCE_DIR})
    add_subdirectory(cmake/wamr ${CMAKE_BINARY_DIR}/barch_wamr)
    set(BARCH_HAS_WASM ON)
    message("Using WAMR for WASM functions")
endif ()

set(CMAKE_MODULE_PATH "${CMAKE_MODULE_PATH};${PROJECT_SOURCE_DIR}/cmake")
#-Weffc++ is removed else fmtlib does not compile - because it's a little ...s

if (NOT DEFINED ADD_MYSQL)
    set(ADD_MYSQL ON)
endif ()
if (NOT DEFINED ADD_POSTGRES)
    set(ADD_POSTGRES ON)
endif ()

if (ADD_MYSQL)
    find_package(MySQL)
    if (MySQL_FOUND)
        message("Using MySQL client for foreign=mysql")
        set(BARCH_HAS_MYSQL ON)
    else ()
        message("MySQL client not found; foreign=mysql spaces stay off")
        set(BARCH_HAS_MYSQL OFF)
    endif ()
else ()
    message("MySQL client not used; foreign=mysql spaces stay off")
    set(BARCH_HAS_MYSQL OFF)
endif ()

if (ADD_POSTGRES)
    find_package(PostgreSQL)
    if (PostgreSQL_FOUND)
        message("Using PostgreSQL client for foreign=postgres")
        set(BARCH_HAS_POSTGRES ON)
    else ()
        message("PostgreSQL client not found; foreign=postgres spaces stay off")
        set(BARCH_HAS_POSTGRES OFF)
    endif ()
else ()
    message("PostgreSQL client not used; foreign=postgres spaces stay off")
    set(BARCH_HAS_POSTGRES OFF)
endif ()


include_directories(src)
include_directories(SYSTEM external/include)

if (NOT TEST_OD)
    message("Testing not enabled Use -DTEST_OD=ON")
else()
    set(EXTRA_TEST_ARGS "")
    if (COVERAGE)
        set(EXTRA_TEST_ARGS "-DCOVERAGE=ON")
    endif ()
    ## CMake sub project executables only works if you pretend they are not subprojects
    # Not deleted first - TODO 39. Trees of one build type share this directory,
    # so a delete took valkey-cli from under another tree's suite.
    set(_test_build ${CMAKE_SOURCE_DIR}/test/${TEST_BUILD_DIR})
    file(MAKE_DIRECTORY ${_test_build})
    # One configure at a time in here. Two at once make FetchContent clone again,
    # and a clone starts by deleting the checkout.
    file(LOCK ${_test_build} DIRECTORY GUARD FILE)
    execute_process(COMMAND cmake -DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE} ".."  RESULT_VARIABLE result
            WORKING_DIRECTORY ${_test_build})
    if (NOT result EQUAL 0)
        message(FATAL_ERROR "could not configure the test build in ${_test_build}: ${result}. "
                "The cause is above. If it is a cache from another path, delete that directory.")
    endif ()
    execute_process(COMMAND make RESULT_VARIABLE result
            WORKING_DIRECTORY ${_test_build})
    if (NOT result EQUAL 0)
        message(FATAL_ERROR "could not build TestStarter in ${_test_build}: ${result}")
    endif ()
    file(LOCK ${_test_build} DIRECTORY RELEASE)

endif ()

# What has to opt out of `-fanalyzer` if it is ever switched back on. Inert while
# the flag is absent, which is how the flags currently stand. Measured, not
# guessed - see DONE 314:
#
#   src/http_api.cpp        more than 19.2 GB, and still climbing when a 20 GB
#                           ceiling stopped it. Unbuildable on a 30 GB machine
#   src/function_api.cpp    7.3 GB
#   barchPYTHON_wrap.cxx    7.4 GB, and generated glue nobody is going to fix
#
# All three are enormous header-heavy units - crow, the whole Luau surface, and a
# SWIG wrapper over everything - and the analyzer's state explosion is superlinear
# in that. Without this the build takes the machine out rather than failing.
#
# The wrapper is handled where the SWIG target is defined, not here: its path is
# generated, and setting the property on a guessed path silently does nothing.
# `grep -c fno-analyzer build.ninja` is how to tell whether any of this took.
if (CMAKE_CXX_FLAGS MATCHES "-fanalyzer")
    set_source_files_properties(src/http_api.cpp src/function_api.cpp
            PROPERTIES COMPILE_OPTIONS "-fno-analyzer")
endif ()

file(GLOB SOURCES
    "src/*.c" "src/*.cpp" "src/*.cxx" "src/rpc/*.cpp" "src/art/*.cpp" "src/io/*.cpp" "src/keys/*.cpp" "src/shard/*.cpp" "src/parsers/*.cpp" "src/foreign/*.cpp"
)
# the cluster, in everything built from SOURCES, when it's asked for - TODO 610.
# Without it src/cluster_hooks.cpp stands in and nothing is replicated with Raft
# barch.vec compiles its kernels three times under #pragma GCC target, which
# a unity batch would spread to the files after it
set_source_files_properties(src/foreign/vec_luau.cpp PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)
# making a buffer with no collector step takes Luau's own headers. They have common
# names (lgc.h, lstate.h), so one file gets them and stands alone - TODO 960
if (BARCH_HAS_LUAU)
    set_source_files_properties(src/foreign/luau_gc_hold.cpp PROPERTIES
            SKIP_UNITY_BUILD_INCLUSION ON SKIP_PRECOMPILE_HEADERS ON
            INCLUDE_DIRECTORIES "${luau_SOURCE_DIR}/VM/src")
endif ()
if (BARCH_CLUSTER)
    file(GLOB CLUSTER_SOURCES "src/cluster/*.cpp")
    # their file-local helpers have common names (now_ms, put_u32, wait_for), so
    # they stay out of barchd's unity batches - see UNITY_BUILD below
    set_source_files_properties(${CLUSTER_SOURCES} PROPERTIES SKIP_UNITY_BUILD_INCLUSION ON)
    list(APPEND SOURCES ${CLUSTER_SOURCES})
    link_libraries(barch_nuraft)
endif ()
if (ADD_SWIG)
    find_package (Python3 COMPONENTS Interpreter Development)
    find_package (SWIG)
    include (UseSWIG)
    # rerun SWIG when a header barch.i includes changes (swig_api.h and co),
    # not just barch.i itself. Covers the lua, java and python targets. TODO 495
    set(SWIG_USE_SWIG_DEPENDENCIES TRUE)
    set_property(SOURCE src/barch.i PROPERTY CPLUSPLUS ON)
    if (${GEN_LUA})
        find_package(LuaJIT)
        # for luajit, lua and openresty
        if (${LuaJIT_FOUND})
            message("Found LuaJIT - generating a binding")
            message("LuaJIT barchlua - will be installed to ${CMAKE_INSTALL_PREFIX}/lib/lua/5.1")
            include_directories(${LUAJIT_INCLUDE_DIR})
            # luau_driver.cpp includes Luau's lua.h. The SWIG wrap includes
            # LuaJIT's. They cannot share an include path, so the driver is
            # compiled as an object library below and linked in.
            set(BARCHLUA_SOURCES ${SOURCES})
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "luau_driver\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "luau_bindings\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "luau_compiler\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "luau_scheduler\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "nk_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "simdjson_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "crow_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "fetch_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "mail_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "resp_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "vec_luau\\.cpp$")
            list(FILTER BARCHLUA_SOURCES EXCLUDE REGEX "luau_gc_hold\\.cpp$")
            swig_add_library(barchlua LANGUAGE lua SOURCES src/barch.i ${BARCHLUA_SOURCES})
            target_link_libraries(barchlua PRIVATE ${LUAJIT_LIBRARIES})
            if (USE_LIBURING)
                target_link_libraries(barchlua PRIVATE ${LIBURING_LIB_PATH})
            endif ()
            if (USE_OPENSSL)
                target_link_libraries(barchlua PRIVATE ${OPENSSL_LIB_PATH})
            endif ()
            target_link_libraries(barchlua PRIVATE fmt::fmt)
            target_link_libraries(barchlua PRIVATE libzstd_static)
            set_target_properties(barchlua PROPERTIES
                    OUTPUT_NAME "barch"
            )
            install(TARGETS barchlua DESTINATION ${CMAKE_INSTALL_PREFIX}/lib/lua/5.1 COMPONENT barchlua)

        else()
            message("The Lua language was not found - perhaps install Lua?")
        endif ()
    endif ()
    if (${GEN_JNI})
        find_package(Java)
        find_package(JNI)

        include(UseJava)
        set_property(SOURCE src/barch.i PROPERTY CPLUSPLUS ON)
        if (${JNI_FOUND})
            message("Found Java - generating a binding")
            message("Java includes:${JNI_INCLUDE_DIRS}")
            message("Java libraries:${JNI_LIBRARIES} '${Java_LIBRARIES}'")
            include_directories(${JNI_INCLUDE_DIRS})
            swig_add_library(barchjni LANGUAGE java OUTPUT_DIR org/barch SOURCES src/barch.i ${SOURCES})
            set_property(TARGET barchjni PROPERTY SWIG_COMPILE_OPTIONS -package org.barch)
            target_link_libraries(barchjni PRIVATE ${Java_LIBRARIES})
            set(BARCHJNI_TEST ON)
            if (USE_LIBURING)
                target_link_libraries(barchjni PRIVATE ${LIBURING_LIB_PATH})
            endif ()
            if (USE_OPENSSL)
                target_link_libraries(barchjni PRIVATE ${OPENSSL_LIB_PATH})
            endif ()
            target_link_libraries(barchjni PRIVATE fmt::fmt)
            target_link_libraries(barchjni PRIVATE libzstd_static)
            # after the installation we should run below if maven is available
            #
            find_program(MAVEN_EXE NAMES mvn)
            if (MAVEN_EXE)
                add_jar(barchj
                        SOURCES
                        ${CMAKE_BINARY_DIR}/org/barch/barchJNI.java
                        ${CMAKE_BINARY_DIR}/org/barch/barch.java
                )

                add_custom_command(
                        TARGET barchjni POST_BUILD
                        COMMAND ${CMAKE_COMMAND} --build . --target barchj
                        COMMENT "Triggering JAR build after JNI generation"
                )

                add_custom_command(
                        TARGET barchjni
                        POST_BUILD
                        COMMAND mvn install:install-file -Dfile=barchj.jar -DgroupId=org.barch -DartifactId=barch -Dversion=${PROJECT_VERSION} -Dpackaging=jar
                        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}"
                        COMMENT "installing barchj.jar using mvn at org.barch:barch:${PROJECT_VERSION}"
                        VERBATIM
                )

            endif ()
        else ()
            message("Did not find Java and Jni libraries - please set the JAVA_HOME environment variable ")
        endif ()
    else ()
        message("Java JNI off")
    endif ()
    if (${Python3_FOUND})
        message("Found Python - generating a binding")
        message("Python includes:${Python3_INCLUDE_DIRS}")
        message("Python libraries:${Python3_LIBRARIES} '${PYTHON_LIBRARIES}'")

        include_directories(${Python3_INCLUDE_DIRS})
        #add_library(barch SHARED ${SOURCES})
        swig_add_library(barch LANGUAGE python SOURCES src/barch.i ${SOURCES})
        # the generated wrapper opts out of -fanalyzer, read from the target's own
        # source list because the path is generated too. See the note beside the
        # other two, above the source glob
        if (CMAKE_CXX_FLAGS MATCHES "-fanalyzer")
            get_property(_barch_srcs TARGET barch PROPERTY SOURCES)
            foreach (_s IN LISTS _barch_srcs)
                if (_s MATCHES "PYTHON_wrap\\.cxx$")
                    set_source_files_properties(${_s} PROPERTIES COMPILE_OPTIONS "-fno-analyzer")
                endif ()
            endforeach ()
        endif ()
        target_link_libraries(barch PRIVATE ${Python3_LIBRARIES})
        set(PYTHON_INSTALL_FILES
                /home/barch/setup/${PROJECT_NAME}.py
                /home/barch/setup/_${PROJECT_NAME}.so)

        set(SETUP_PY_IN ${CMAKE_CURRENT_SOURCE_DIR}/src/python/setup.py.in)
        set(SETUP_PY_OUT ${CMAKE_BINARY_DIR}/setup.py)
        configure_file(${SETUP_PY_IN} ${SETUP_PY_OUT})

        add_custom_command(TARGET barch POST_BUILD
            COMMAND mkdir -p ${CMAKE_BINARY_DIR}/b
            BYPRODUCTS ${CMAKE_BINARY_DIR}/b
        )
        set(PYBARCH_TEST ON)
    else ()
        message("SWIG python interface generation skipped - python not found")
        message("building non SWIG library")
    endif ()
else ()
    message("SWIG local interface not used use -DADD_SWIG=ON")
    message("building non SWIG library")

endif ()

add_library(lbarch SHARED ${SOURCES}
        src/rpc/restarter.h
        external/include/a5hash.h
        src/shared_mutex.cpp
        src/shared_mutex.h)

# barch as a program: the RESP listener with no python and no valkey in the process.
# src/main is deliberately outside the SOURCES glob above - a main() linked into the
# python extension and the valkey module would be wrong in both. See TODO 237.
add_executable(barchd src/main/barchd.cpp ${SOURCES})

# Precompiled headers - TODO 360. Third party first, because that is where the
# time actually goes. Measured on this tree, cost to compile a file that
# includes nothing else:
#
#   nothing            0.00s      value_type.h   0.86s
#   fmt/format.h       0.29s      variable.h     1.17s
#   simdjson.h         1.36s      art/nodes.h    1.34s
#   asio.hpp           1.37s      caller.h       2.80s
#   crow.h             2.74s      rpc_caller.h   3.46s
#
# crow is the bill. `caller.h` costs 2.80s and crow is 2.74s of it, reached
# through foreign/driver.h, and caller.h is included by every api header - which
# is why they all measure about the same and why picking barch's own headers by
# how expensive they look is picking the same crow over and over.
#
# And then the third party headers were measured in place and bought nothing:
# 142.60s against 144.83s and 141.49s for the two barch headers alone, when the
# spread between two identical runs is about 3s. So the arithmetic above does not
# turn into build time - few enough objects reach crow that precompiling it does
# not pay, while every object pays to load a larger pch. They are left out.
#
# What the whole exercise measured, same 71 objects at -j3 each time:
#
#   no pch                                    152.63s
#   value_type.h + variable.h        144.83s, 141.49s
#   those plus crow/asio/simdjson/fmt         142.60s
#
# So a pch is worth about 6% here and its contents barely matter. Only one
# baseline sample was taken, and 6% is only twice the run to run spread, so
# treat it as "probably helps a little" rather than as a number.
#
# `rpc_caller.h` and `swig_api.h` are the dearest headers in the tree and among
# the most edited - 57 and 55 commits - so they stay out whatever the cost
# arithmetic says: a pch invalidates whole, and those would rebuild all 71
# objects every time somebody touches the rpc layer. That is the one thing the
# change frequency data settled.
target_precompile_headers(barchd PRIVATE src/value_type.h src/variable.h)

# Unity build - TODO 360. Eight translation units glued into one, which trades
# per-file parsing for fewer invocations. A clean `barchd` went from 78.2s to
# 47.3s here, so roughly a 40% cut, and object count from 351 to 294.
#
# The cost is that eight files' `static` helpers and anonymous namespaces now
# share one scope, so a name used twice in the tree stops compiling. Five had
# to be renamed to get the first build through:
#
#   logger.cpp        get_lock()   clashed with art.h's extern get_lock()
#   configuration.cpp config()     clashed with swig_api.h's config()
#   hash_api.cpp      query        clashed with ordered_api.cpp's struct query
#   list_api.cpp      query        same
#   function_sync.cpp read_file, is_dir, is_reg, list_dir - a second copy of
#                                  the same four helpers fs_api.cpp has
#
# That is the ongoing tax: a new file-local helper with a common name may break
# the build of a file it has nothing to do with. Turn this off and the error
# goes away, which is the quick way to tell a real bug from a batch collision.
set_target_properties(barchd PROPERTIES UNITY_BUILD ON UNITY_BUILD_BATCH_SIZE 8)

set(TEST_SOURCE_PATH ${CMAKE_SOURCE_DIR}/test)
set(TEST_BUILD_PATH ${TEST_SOURCE_PATH}/${TEST_BUILD_DIR})

if (COVERAGE)
    add_custom_target(coverage_report
            COMMAND lcov --capture --directory . --output-file coverage.info
            COMMAND lcov --remove coverage.info '${CMAKE_BINARY_DIR}/_deps/*' '/usr/*' 'external/*' '*/CMakeFiles/*' --output-file coverage.info
            COMMAND genhtml coverage.info --output-directory coverage_html
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
            COMMENT "Generating HTML coverage report"
    )
    set(LCOV_REPORT "${CMAKE_BINARY_DIR}/coverage.info")
    set(BADGE_OUTPUT "${CMAKE_SOURCE_DIR}/coverage.svg")

    add_custom_target(coverage_badge
            DEPENDS coverage_report
            COMMAND bash "${CMAKE_SOURCE_DIR}/generate_badge.sh" "${LCOV_REPORT}" "${BADGE_OUTPUT}"
            COMMENT "Generating coverage badge from ${LCOV_REPORT} into ${BADGE_OUTPUT}"
            VERBATIM
    )
endif ()

# barch, the SWIG Python module, is made only when Python is found, so a
# barchd-only build without Python or SWIG still configures - TODO 983
if (USE_OPENSSL)
    message("OpenSSL static Linking against ${OPENSSL_LIB_PATH}")
endif ()
foreach (tgt barch lbarch barchd)
    if (TARGET ${tgt})
        if (ADD_ZSTD_COMPRESSION)
            target_link_libraries(${tgt} PRIVATE libzstd_static)
        endif ()
        if (USE_LIBURING)
            target_link_libraries(${tgt} PRIVATE ${LIBURING_LIB_PATH})
        endif ()
        if (USE_OPENSSL)
            target_link_libraries(${tgt} PRIVATE ${OPENSSL_LIB_PATH})
        endif ()
        if (ADD_FMT)
            target_link_libraries(${tgt} PRIVATE fmt::fmt)
        endif ()
    endif ()
endforeach ()

if (BARCH_HAS_LUAU)
    foreach (tgt barch lbarch barchjni barchd)
        if (TARGET ${tgt})
            target_compile_definitions(${tgt} PRIVATE BARCH_HAS_LUAU)
            target_include_directories(${tgt} BEFORE PRIVATE
                ${luau_SOURCE_DIR}/VM/include
                ${luau_SOURCE_DIR}/Compiler/include
                ${luau_SOURCE_DIR}/CodeGen/include)
            target_link_libraries(${tgt} PRIVATE Luau.Compiler Luau.VM Luau.CodeGen)
            if (BARCH_HAS_NUMKONG)
                target_link_libraries(${tgt} PRIVATE numkong numkong_dispatch)
            endif ()
            if (BARCH_HAS_SIMDJSON)
                # the definition as well as the link: http_api.cpp parses the file
                # store's metadata with simdjson and has to know it is there. Until
                # TODO 235 nothing outside the luau driver asked, and the driver
                # includes simdjson under its own guard - so this variable gated the
                # link and meant nothing to the preprocessor. See DONE 228.
                target_compile_definitions(${tgt} PRIVATE BARCH_HAS_SIMDJSON)
                target_link_libraries(${tgt} PRIVATE simdjson_amalg)
            endif ()
            if (BARCH_HAS_CROW)
                # CROW_DISABLE_STATIC_DIR: without it Crow adds a route of its own
                # at run() - /static/<path>, serving files out of `static/` next
                # to the process cwd, which for barch is wherever the shards are
                # written. Nothing here asked for that, it is not in HTTP STATUS
                # beside the routes a transport() declared, and it takes the
                # /static/* prefix away from anyone who wants it. See TODO 222.
                target_compile_definitions(${tgt} PRIVATE BARCH_HAS_CROW ASIO_STANDALONE
                        CROW_DISABLE_STATIC_DIR)
                target_include_directories(${tgt} SYSTEM PRIVATE ${crow_SOURCE_DIR}/include)
                if (USE_OPENSSL)
                    target_compile_definitions(${tgt} PRIVATE CROW_ENABLE_SSL)
                endif ()
            endif ()
            if (BARCH_HAS_COFETCH)
                target_compile_definitions(${tgt} PRIVATE BARCH_HAS_COFETCH)
                target_link_libraries(${tgt} PRIVATE cofetch)
            endif ()
        endif ()
    endforeach ()
    if (TARGET barchlua)
        target_compile_definitions(barchlua PRIVATE BARCH_HAS_LUAU)
        target_link_libraries(barchlua PRIVATE Luau.Compiler Luau.VM Luau.CodeGen)
        if (BARCH_HAS_NUMKONG)
            target_link_libraries(barchlua PRIVATE numkong numkong_dispatch)
        endif ()
        if (BARCH_HAS_SIMDJSON)
            target_compile_definitions(barchlua PRIVATE BARCH_HAS_SIMDJSON)
            target_link_libraries(barchlua PRIVATE simdjson_amalg)
        endif ()
        if (BARCH_HAS_CROW)
            target_compile_definitions(barchlua PRIVATE BARCH_HAS_CROW ASIO_STANDALONE CROW_DISABLE_STATIC_DIR)
            target_include_directories(barchlua SYSTEM PRIVATE ${crow_SOURCE_DIR}/include)
            if (USE_OPENSSL)
                target_compile_definitions(barchlua PRIVATE CROW_ENABLE_SSL)
            endif ()
        endif ()
        if (BARCH_HAS_COFETCH)
            target_compile_definitions(barchlua PRIVATE BARCH_HAS_COFETCH)
            target_link_libraries(barchlua PRIVATE cofetch)
        endif ()
    endif ()
endif ()

if (TARGET barchlua)
    add_library(barch_luau_driver OBJECT src/foreign/luau_driver.cpp src/foreign/luau_bindings.cpp src/foreign/luau_compiler.cpp src/foreign/luau_scheduler.cpp src/foreign/nk_luau.cpp src/foreign/simdjson_luau.cpp src/foreign/crow_luau.cpp src/foreign/fetch_luau.cpp src/foreign/mail_luau.cpp src/foreign/resp_luau.cpp src/foreign/vec_luau.cpp src/foreign/luau_gc_hold.cpp)
    set_target_properties(barch_luau_driver PROPERTIES POSITION_INDEPENDENT_CODE ON)
    if (BARCH_HAS_LUAU)
        target_compile_definitions(barch_luau_driver PRIVATE BARCH_HAS_LUAU)
        target_include_directories(barch_luau_driver BEFORE PRIVATE
            ${luau_SOURCE_DIR}/VM/include
            ${luau_SOURCE_DIR}/Compiler/include
            ${luau_SOURCE_DIR}/CodeGen/include)
        target_link_libraries(barch_luau_driver PRIVATE Luau.Compiler Luau.VM Luau.CodeGen)
        if (BARCH_HAS_NUMKONG)
            target_link_libraries(barch_luau_driver PRIVATE numkong numkong_dispatch)
        endif ()
        if (BARCH_HAS_SIMDJSON)
            target_link_libraries(barch_luau_driver PRIVATE simdjson_amalg)
        endif ()
        if (BARCH_HAS_CROW)
            target_compile_definitions(barch_luau_driver PRIVATE BARCH_HAS_CROW ASIO_STANDALONE CROW_DISABLE_STATIC_DIR)
            target_include_directories(barch_luau_driver SYSTEM PRIVATE ${crow_SOURCE_DIR}/include)
            if (USE_OPENSSL)
                target_compile_definitions(barch_luau_driver PRIVATE CROW_ENABLE_SSL)
            endif ()
        endif ()
        if (BARCH_HAS_COFETCH)
            target_compile_definitions(barch_luau_driver PRIVATE BARCH_HAS_COFETCH)
            target_link_libraries(barch_luau_driver PRIVATE cofetch)
        endif ()
    endif ()
    if (BARCH_HAS_MYSQL)
        target_compile_definitions(barch_luau_driver PRIVATE BARCH_HAS_MYSQL)
    endif ()
    if (BARCH_HAS_POSTGRES)
        target_compile_definitions(barch_luau_driver PRIVATE BARCH_HAS_POSTGRES)
    endif ()
    target_sources(barchlua PRIVATE $<TARGET_OBJECTS:barch_luau_driver>)
endif ()

if (BARCH_HAS_WASM)
    foreach (tgt barch lbarch barchlua barchjni barchd barch_luau_driver)
        if (TARGET ${tgt})
            target_compile_definitions(${tgt} PRIVATE BARCH_HAS_WASM)
            target_link_libraries(${tgt} PRIVATE barch_wamr)
        endif ()
    endforeach ()
endif ()

if (BARCH_HAS_MYSQL)
    foreach (tgt barch lbarch barchlua barchjni barchd)
        if (TARGET ${tgt})
            target_compile_definitions(${tgt} PRIVATE BARCH_HAS_MYSQL)
            target_include_directories(${tgt} PRIVATE ${MySQL_INCLUDE_DIR})
            target_link_libraries(${tgt} PRIVATE ${MySQL_LIBRARIES})
        endif ()
    endforeach ()
endif ()

if (BARCH_HAS_POSTGRES)
    foreach (tgt barch lbarch barchlua barchjni barchd)
        if (TARGET ${tgt})
            target_compile_definitions(${tgt} PRIVATE BARCH_HAS_POSTGRES)
            target_include_directories(${tgt} PRIVATE ${PostgreSQL_INCLUDE_DIRS})
            target_link_libraries(${tgt} PRIVATE ${PostgreSQL_LIBRARIES})
        endif ()
    endforeach ()
endif ()


if (NOT TEST_OD)
    message("Testing not enabled tests not generated :Use -DTEST_OD=ON")
else()


    # The lua tests, run by TestStarter in a valkey-server that loads _barch.so.
    # Not in a sanitizer build - TODO 514: valkey loads modules with
    # RTLD_DEEPBIND, which no sanitizer runtime accepts, so there they can only
    # fail, and slowly. See SANITIZER_RUN and DONE 481.
    if (NOT SANITIZE)
        add_test(NAME TestIntegers
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testintegers.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestDoubles
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testdouble.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME BicycleTest
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testbicycle.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestAbc
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testabc.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME Test123
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/test123.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestRandom
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testrnd.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBounds
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testbounds.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestKeys
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testkeys.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME LargeKeys
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testgloblarge.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME Test1111111
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/test111111.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestMSG
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testmulti.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestIntArithmetic
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testintarith.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestComposites
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testcomposites.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestZRank
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/testzrank.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBenchy
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/zbenchy.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestHashBenchy
                COMMAND ${TEST_BUILD_PATH}/TestStarter ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}/zwbenchy.lua ${TEST_BUILD_PATH}
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    endif ()

    add_test(NAME TestClean
            COMMAND sh -c "rm -f *.dat t/*/*.dat"
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

    if (PYBARCH_TEST)
        message("Python test: WORKING_DIRECTORY ${CMAKE_BINARY_DIR}")

        add_test(NAME TestInstallVENV
                COMMAND "python3" -m venv ./venv
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestInstallRedisPy
                COMMAND "venv/bin/pip" install redis
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestInstallRequestsPy
                COMMAND "venv/bin/pip" install requests
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchInstallPy
                COMMAND "venv/bin/pip" install .
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchPy
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/testbarch.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchReplicationPy
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/repltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchReplicationPy2
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/repltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # one directory, t/repltest, and the second reads what the first left, so
        # never side by side: two processes on one data directory share its shard
        # files and, since TODO 502, its replication node id and positions
        set_tests_properties(TestBarchReplicationPy TestBarchReplicationPy2 PROPERTIES
                RESOURCE_LOCK repltest_dir)
        set_tests_properties(TestBarchReplicationPy2 PROPERTIES
                DEPENDS TestBarchReplicationPy)

        add_test(NAME TestBarchLru
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/lrutest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchLruRecency
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/lrurecencytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the module's exit hook stops the maintenance pool's threads, which
        # hung every pyd test on Windows when left to static destruction - TODO 799
        add_test(NAME TestPoolExit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/poolexittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPoolExit PROPERTIES LABELS "short")

        add_test(NAME TestBarchExpireMany
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/expiretest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchList
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/listtest.py ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}
                WORKING_DIRECTORY ${TEST_BUILD_PATH})

        add_test(NAME TestBarchRPC
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/remotetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBarchSimpleClusterRPC
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/routetest.py ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}
                WORKING_DIRECTORY ${TEST_BUILD_PATH})

        # The two pull scripts, registered now that they pass. They were not in
        # here, which is how `shard::pull` sat throwing "implement this" without
        # anything saying so - see TODO 297. They differ in where the source comes
        # from: TestBarchPull reads from the barch the module starts for itself,
        # TestBarchPullSource from one its lua brings up with B.START. Both share
        # TEST_BUILD_PATH with the two above and get the same resource lock.
        add_test(NAME TestBarchPull
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/pulltest.py ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}
                WORKING_DIRECTORY ${TEST_BUILD_PATH})

        add_test(NAME TestBarchPullSource
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/pulldebug.py ${CMAKE_BINARY_DIR} ${TEST_SOURCE_PATH}
                WORKING_DIRECTORY ${TEST_BUILD_PATH})

        add_test(NAME TestRespClientLocal
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/redispytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the same command surface again over RESP3, so the protocol the writer picks
        # is exercised both ways rather than only on the RESP2 path
        add_test(NAME TestRespClientLocalRESP3
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/redispytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRespClientLocalRESP3 PROPERTIES
                ENVIRONMENT "BARCH_TEST_RESP=3")

        # the glob matcher only needs glob.cpp, so it gets a plain executable
        add_executable(globdifftest test/globdifftest.cpp src/glob.cpp)
        add_test(NAME TestGlobDifferential
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:globdifftest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # where a range sweep starts its cascade - TODO 421
        add_executable(rangebalancetest test/rangebalancetest.cpp)
        target_include_directories(rangebalancetest PRIVATE src)
        add_test(NAME TestRangeBalance
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:rangebalancetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # CI builds only the barch target, so a test program that doesn't hang off
        # it is never built there and ctest reports it Not Run - TODO 433
        if (TARGET barch)
            add_dependencies(barch rangebalancetest)
        endif ()

        # a parked connection's decisions, every short order of events - TODO 920
        add_executable(parkcoretest test/parkcoretest.cpp)
        target_include_directories(parkcoretest PRIVATE src)
        add_test(NAME TestParkCore
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:parkcoretest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestParkCore PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch parkcoretest)
        endif ()
        # what a peek of a real socket reads, and its rule over every input - TODO 934
        add_executable(socketpeektest test/socketpeektest.cpp)
        target_include_directories(socketpeektest PRIVATE src)
        add_test(NAME TestSocketPeek
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:socketpeektest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSocketPeek PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch socketpeektest)
        endif ()
        # Raft's gate, every combination of what it is told - TODO 937
        add_executable(raftgatetest test/raftgatetest.cpp src/raft_writes.cpp)
        target_include_directories(raftgatetest PRIVATE src)
        add_test(NAME TestRaftGate
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:raftgatetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRaftGate PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch raftgatetest)
        endif ()
        # the commit gate's rules, every interleaving of a few threads - TODO 938
        add_executable(commitgatetest test/commitgatetest.cpp)
        target_include_directories(commitgatetest PRIVATE src)
        add_test(NAME TestCommitGate
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:commitgatetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCommitGate PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch commitgatetest)
        endif ()
        # a shard's save view rules, every interleaving of a few threads - TODO 939
        add_executable(saveviewtest test/saveviewtest.cpp)
        target_include_directories(saveviewtest PRIVATE src)
        add_test(NAME TestSaveView
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:saveviewtest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSaveView PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch saveviewtest)
        endif ()
        # the eviction sweeps' rules, every key state and small page - TODO 940
        add_executable(evictiontest test/evictiontest.cpp)
        target_include_directories(evictiontest PRIVATE src)
        add_test(NAME TestEviction
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:evictiontest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestEviction PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch evictiontest)
        endif ()
        # member-score and field-value pairs, flat or nested by protocol - TODO 948
        add_executable(pairshapetest test/pairshapetest.cpp)
        target_include_directories(pairshapetest PRIVATE src)
        add_test(NAME TestPairShape
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:pairshapetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPairShape PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch pairshapetest)
        endif ()
        # whether a score change moves a member's key, every short run - TODO 950
        add_executable(scoremovetest test/scoremovetest.cpp)
        target_include_directories(scoremovetest PRIVATE src)
        add_test(NAME TestScoreMove
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:scoremovetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestScoreMove PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch scoremovetest)
        endif ()
        # a container scan's pages under every short interleaving of changes - TODO 951
        add_executable(scanpagetest test/scanpagetest.cpp)
        target_include_directories(scanpagetest PRIVATE src)
        add_test(NAME TestScanPage
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:scanpagetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestScanPage PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch scanpagetest)
        endif ()
        # which names are stored as numbers, over every short text - TODO 952
        add_executable(numbernametest test/numbernametest.cpp)
        target_include_directories(numbernametest PRIVATE src)
        target_link_libraries(numbernametest PRIVATE fmt::fmt)
        add_test(NAME TestNumberName
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:numbernametest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestNumberName PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch numbernametest)
        endif ()
        # the function sync poller's schedule and wake, the queue consumer's posts - TODO 941
        add_executable(waketest test/waketest.cpp)
        target_include_directories(waketest PRIVATE src)
        add_test(NAME TestWake
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:waketest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestWake PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch waketest)
        endif ()
        # a Luau call's parks, raises and budget yields against its completions - TODO 942
        add_executable(luauparktest test/luauparktest.cpp)
        target_include_directories(luauparktest PRIVATE src)
        add_test(NAME TestLuauPark
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:luauparktest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestLuauPark PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch luauparktest)
        endif ()
        # no finalizer while a store read makes a buffer under a lock - TODO 960, 961
        if (BARCH_HAS_LUAU)
            add_executable(luaugcholdtest test/luaugcholdtest.cpp src/foreign/luau_gc_hold.cpp)
            target_include_directories(luaugcholdtest PRIVATE src ${luau_SOURCE_DIR}/VM/include)
            target_compile_definitions(luaugcholdtest PRIVATE BARCH_HAS_LUAU)
            target_link_libraries(luaugcholdtest PRIVATE Luau.VM)
            add_test(NAME TestLuauGcHold
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:luaugcholdtest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestLuauGcHold PROPERTIES LABELS "short")
            if (TARGET barch)
                add_dependencies(barch luaugcholdtest)
            endif ()
        endif ()
        # a streamed reply's queues and waits against its writes, resets and stops - TODO 943
        add_executable(streamtest test/streamtest.cpp)
        target_include_directories(streamtest PRIVATE src)
        add_test(NAME TestStream
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:streamtest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestStream PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch streamtest)
        endif ()
        # a park's lists and space against pushes, unloads and job ends - TODO 944
        add_executable(blocktest test/blocktest.cpp)
        target_include_directories(blocktest PRIVATE src)
        add_test(NAME TestBlock
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:blocktest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBlock PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch blocktest)
        endif ()
        # a dropped space's files and holders - TODO 945
        add_executable(droptest test/droptest.cpp)
        target_include_directories(droptest PRIVATE src)
        add_test(NAME TestDrop COMMAND ${SANITIZER_RUN} $<TARGET_FILE:droptest> WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDrop PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch droptest)
        endif ()
        add_executable(logwordstest test/logwordstest.cpp)
        target_include_directories(logwordstest PRIVATE src)
        add_test(NAME TestLogWords COMMAND ${SANITIZER_RUN} $<TARGET_FILE:logwordstest> WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestLogWords PROPERTIES LABELS "short")
        if (TARGET barch)
            add_dependencies(barch logwordstest)
        endif ()
        # the cores stay free of I/O, locks and clocks - see docs/TRACTABILITY.md
        add_test(NAME TestCoreBoundary
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/coreboundarytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCoreBoundary PROPERTIES LABELS "short")

        # the change log: checkpoints, replay and trimming - TODO 354
        # logger for what the log says when its file can't be synced - TODO 499
        add_executable(aoflogtest test/aoflogtest.cpp src/aof_log.cpp src/aof_record.cpp
                src/queue_file.cpp src/logger.cpp src/lzr_log.cpp)
        target_include_directories(aoflogtest PRIVATE src)
        target_link_libraries(aoflogtest PRIVATE fmt::fmt)
        add_test(NAME TestAofLog
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:aoflogtest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch aoflogtest)
        endif ()

        # a source chain that times out partway is let go of - TODO 453
        add_executable(sourcechaintest test/sourcechaintest.cpp)
        target_include_directories(sourcechaintest PRIVATE src)
        add_test(NAME TestSourceChainLocks
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:sourcechaintest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch sourcechaintest)
        endif ()

        # barch.uuid's text: the hex table matches snprintf - TODO 894
        add_executable(uuidtexttest test/uuidtexttest.cpp)
        target_include_directories(uuidtexttest PRIVATE src)
        add_test(NAME TestUuidText
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:uuidtexttest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch uuidtexttest)
        endif ()

        # the key locks of pessimistic transactions: a reader waits behind a waiting
        # writer - TODO 869. A missed wake hangs, so the limit fails it.
        add_executable(txlockstest test/txlockstest.cpp src/tx_locks.cpp)
        target_include_directories(txlockstest PRIVATE src)
        target_link_libraries(txlockstest PRIVATE Threads::Threads)
        add_test(NAME TestTxLocks
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:txlockstest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLocks PROPERTIES TIMEOUT 60)
        if (TARGET barch)
            add_dependencies(barch txlockstest)
        endif ()

        # the record framing, over a real queue file - TODO 353
        add_executable(aofrecordtest test/aofrecordtest.cpp src/aof_record.cpp src/queue_file.cpp)
        target_include_directories(aofrecordtest PRIVATE src)
        add_test(NAME TestAofRecord
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:aofrecordtest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch aofrecordtest)
        endif ()

        # the queue file needs only its own translation unit - TODO 351
        add_executable(queuefiletest test/queuefiletest.cpp src/queue_file.cpp)
        target_include_directories(queuefiletest PRIVATE src)
        add_test(NAME TestQueueFile
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:queuefiletest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # pulled in with barch for the same reason locktest is: a CI build that
        # only builds the module would otherwise report this as Not Run
        if (TARGET barch)
            add_dependencies(barch queuefiletest)
        endif ()

        # the fixed routing hash and the seeded index hash - TODO 912. Header only
        add_executable(indexhashtest test/indexhashtest.cpp)
        target_include_directories(indexhashtest PRIVATE src)
        add_test(NAME TestIndexHash
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:indexhashtest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch indexhashtest)
        endif ()

        # the named message queue - TODO 366. queue_file for the ring, aof_record
        # for crc32c, logger for what it says when a record does not verify
        add_executable(messagequeuetest test/messagequeuetest.cpp src/message_queue.cpp
                src/queue_file.cpp src/aof_record.cpp src/logger.cpp src/lzr_log.cpp)
        target_include_directories(messagequeuetest PRIVATE src)
        target_link_libraries(messagequeuetest PRIVATE fmt::fmt)
        add_test(NAME TestMessageQueue
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:messagequeuetest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch messagequeuetest)
        endif ()

        # the RESP reply parser for the Luau client - TODO 379
        add_executable(respreplytest test/respreplytest.cpp src/resp_reply.cpp src/sastam.cpp
                src/logger.cpp src/lzr_log.cpp)
        target_include_directories(respreplytest PRIVATE src)
        target_link_libraries(respreplytest PRIVATE fmt::fmt)
        add_test(NAME TestRespReply
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:respreplytest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch respreplytest)
        endif ()

        add_executable(locktest test/locktest.cpp)
        set(THREADS_PREFER_PTHREAD_FLAG ON)
        find_package(Threads REQUIRED)
        target_link_libraries(locktest PRIVATE Threads::Threads)
        # snapshot tests need the dump path even when the server is Release
        target_compile_definitions(locktest PRIVATE BARCH_LOCK_DEBUG)
        # CI builds --target barch and used to skip this binary, so ctest
        # reported TestDebuggableServerLock as Not Run. Pull it in with barch.
        if (TARGET barch)
            add_dependencies(barch locktest)
        endif()
        add_test(NAME TestDebuggableServerLock
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:locktest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the numeric key codec and the key terminator contract - TODO 448. The
        # signed-overflow sanitizer is on so the integer decode cannot quietly
        # fall back on wrapping, which is what it did before this test existed.
        #
        # It links lbarch for art::s_filter_key, and the coverage and sanitizer
        # jobs deliberately build only barch (lbarch is a second copy of the same
        # sources), so it is only registered where lbarch is built: the ordinary
        # ubuntu jobs. Anywhere else it would either force lbarch or be Not Run.
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt AND fast_float_SOURCE_DIR)
            add_executable(conversionnumtest test/conversionnumtest.cpp)
            target_include_directories(conversionnumtest PRIVATE
                    src ${fast_float_SOURCE_DIR}/include)
            target_link_libraries(conversionnumtest PRIVATE lbarch fmt::fmt)
            target_compile_options(conversionnumtest PRIVATE
                    -fsanitize=signed-integer-overflow
                    -fno-sanitize-recover=signed-integer-overflow)
            target_link_options(conversionnumtest PRIVATE
                    -fsanitize=signed-integer-overflow)
            add_test(NAME TestNumericEncoding
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:conversionnumtest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # CI builds --target barch, so pull this in with it or ctest reports
            # it Not Run
            if (TARGET barch)
                add_dependencies(barch conversionnumtest)
            endif ()
        endif ()

        # the glob bracket bounds - TODO 449. An AddressSanitizer build, because
        # the bug is a read one byte past a length-delimited pattern, and the
        # answer is whatever that byte happens to be. A TSan build cannot also
        # be an ASan one - gcc rejects the pair - and this is a bounds check
        # rather than a race, so there the test builds plain and still runs.
        # No lbarch, so it is safe in every job.
        add_executable(globpatterntest test/globpatterntest.cpp src/glob.cpp)
        target_include_directories(globpatterntest PRIVATE src)
        if (NOT SANITIZE STREQUAL "thread")
            target_compile_options(globpatterntest PRIVATE
                    -fsanitize=address -fno-omit-frame-pointer)
            target_link_options(globpatterntest PRIVATE -fsanitize=address)
        endif ()
        add_test(NAME TestGlobPatternBounds
                COMMAND ${SANITIZER_RUN} $<TARGET_FILE:globpatterntest>
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        if (TARGET barch)
            add_dependencies(barch globpatterntest)
        endif ()

        # a null bulk string in a request - TODO 449. Links lbarch, so it is
        # registered where lbarch is built, the same rule as conversionnumtest.
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(respnulltest test/respnulltest.cpp)
            target_include_directories(respnulltest PRIVATE src)
            target_link_libraries(respnulltest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestRespNullBulk
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:respnulltest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch respnulltest)
            endif ()
        endif ()

        # Both tests use the in-process store through lbarch.
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(memorypeaktest test/memorypeaktest.cpp)
            target_include_directories(memorypeaktest PRIVATE src)
            target_link_libraries(memorypeaktest PRIVATE lbarch fmt::fmt)
            file(MAKE_DIRECTORY ${CMAKE_BINARY_DIR}/memory-peak)
            add_test(NAME TestMemoryPeak COMMAND $<TARGET_FILE:memorypeaktest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}/memory-peak)
            if (TARGET barch)
                add_dependencies(barch memorypeaktest)
            endif ()

            add_executable(scratchcontainertest test/scratchcontainertest.cpp)
            target_include_directories(scratchcontainertest PRIVATE src)
            target_link_libraries(scratchcontainertest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestScratchContainers
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:scratchcontainertest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch scratchcontainertest)
            endif ()

            # ART 4-byte -> 8-byte pointer expansion and mixed/pure 8-byte operations - TODO 1283
            add_executable(artptr8test test/artptr8test.cpp)
            target_include_directories(artptr8test PRIVATE src)
            target_link_libraries(artptr8test PRIVATE lbarch fmt::fmt)
            add_test(NAME TestArtPtr8
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:artptr8test>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestArtPtr8 PROPERTIES LABELS "short")
            if (TARGET barch)
                add_dependencies(barch artptr8test)
            endif ()
        endif ()

        # getBufferAt makes its buffer inside the store's callback - TODO 961. Links
        # lbarch, the same rule as scratchcontainertest
        if (BARCH_HAS_LUAU AND NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(luaugetbufferattest test/luaugetbufferattest.cpp)
            target_include_directories(luaugetbufferattest PRIVATE src)
            target_link_libraries(luaugetbufferattest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestLuauGetBufferAt
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:luaugetbufferattest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestLuauGetBufferAt PROPERTIES LABELS "short")
            if (TARGET barch)
                add_dependencies(barch luaugetbufferattest)
            endif ()
        endif ()

        # a text range holds a bounded number of keys - TODO 905. Links lbarch, the
        # same rule as scratchcontainertest
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(textrangetest test/textrangetest.cpp)
            target_include_directories(textrangetest PRIVATE src)
            target_link_libraries(textrangetest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestTextRange
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:textrangetest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch textrangetest)
            endif ()
        endif ()

        # a shed up lays its leaves down in key order - TODO 964
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(rangeshedordertest test/rangeshedordertest.cpp)
            target_include_directories(rangeshedordertest PRIVATE src)
            target_link_libraries(rangeshedordertest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestRangeShedOrder
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:rangeshedordertest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch rangeshedordertest)
            endif ()
        endif ()

        # a new leaf defines every byte it owns - TODO 965
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(leafbytestest test/leafbytestest.cpp)
            target_include_directories(leafbytestest PRIVATE src)
            target_link_libraries(leafbytestest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestLeafBytes
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:leafbytestest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch leafbytestest)
            endif ()
        endif ()

        # a new shard's root is null in memory that isn't zeroed - TODO 841
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(shardroottest test/shardroottest.cpp)
            target_include_directories(shardroottest PRIVATE src)
            target_link_libraries(shardroottest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestShardRoot
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:shardroottest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch shardroottest)
            endif ()
        endif ()

        # two writers never write from one save view - TODO 939
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(saveviewshardtest test/saveviewshardtest.cpp)
            target_include_directories(saveviewshardtest PRIVATE src)
            target_link_libraries(saveviewshardtest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestSaveViewShard
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:saveviewshardtest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestSaveViewShard PROPERTIES LABELS "short")
            if (TARGET barch)
                add_dependencies(barch saveviewshardtest)
            endif ()
        endif ()

        # AUTH lets the users store go before set_acl - TODO 1099
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(authlocktest test/authlocktest.cpp)
            target_include_directories(authlocktest PRIVATE src)
            target_link_libraries(authlocktest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestAuthLock
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:authlocktest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestAuthLock PROPERTIES LABELS "short")
            if (TARGET barch)
                add_dependencies(barch authlocktest)
            endif ()
        endif ()

        # requests pipelined across reads, the shop's catalog load - TODO 589
        if (NOT SANITIZE AND NOT COVERAGE AND TARGET lbarch AND TARGET fmt::fmt)
            add_executable(resppipelinetest test/resppipelinetest.cpp)
            target_include_directories(resppipelinetest PRIVATE src)
            target_link_libraries(resppipelinetest PRIVATE lbarch fmt::fmt)
            add_test(NAME TestRespPipeline
                    COMMAND ${SANITIZER_RUN} $<TARGET_FILE:resppipelinetest>
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (TARGET barch)
                add_dependencies(barch resppipelinetest)
            endif ()
        endif ()

        add_test(NAME TestAsyncPipeline
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/asyncpipelinetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a client that stops reading mid KEYS must not hold up anyone else - TODO 488
        add_test(NAME TestKeysStall
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/keysstalltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a client that pipelines faster than it reads must not grow the server - TODO 490
        add_test(NAME TestOutputBackpressure
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/outputbackpressuretest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # KEYS under concurrent deletes never answers with a nil - TODO 491
        add_test(NAME TestKeysNilPad
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/keysnilpadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # string writes land where a read looks, ordered_keys off or on - TODO 828
        add_test(NAME TestHashWrites
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/hashwritestest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # MGET answers in argument order across its runs of keys - TODO 827
        add_test(NAME TestMgetBatch
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mgetbatchtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # CLIENT LIST shows the replies waiting for a client - TODO 492
        add_test(NAME TestClientOmem
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clientomemtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # max_memory counts connection buffers, and they come back to 0 - TODO 493
        add_test(NAME TestMemClients
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/memclientstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # max_memory counts the Luau states, and INFO says how close it is - TODO 1021
        add_test(NAME TestLuauMemLimit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/luaumemlimittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # STATS shows max_spin as max_spin, not as local_calls - TODO 494
        add_test(NAME TestStatsSpin
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/statsspintest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # min, max and range inside a script's locked region - TODO 497
        add_test(NAME TestLockedRead
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/lockedreadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # defrag over a page holding a tombstone doesn't abort, or lose it - TODO 364
        add_test(NAME TestDefragTomb
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/defragtombtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # each defragmented page recounts the tombs - TODO 1141
        set_tests_properties(TestDefragTomb PROPERTIES ENVIRONMENT "BARCH_TEST_CHECK_TOMBS=1")

        # active_defrag changed at runtime reaches the spaces already there - TODO 605
        add_test(NAME TestDefragToggle
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/defragtoggletest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestConfig
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/configtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # unlabelled, so verify never ran it - TODO 712
        set_tests_properties(TestConfig PROPERTIES LABELS short)

        # listen_port is the port it is given, and refuses what is not one
        add_test(NAME TestListenPort
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/listenporttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestListenPort PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # KEYS while the scan worker count changes and SAVE runs - TODO 622
        add_test(NAME TestIterateWorkers
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/iterateworkerstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestIterateWorkers PROPERTIES LABELS short ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        add_test(NAME TestHybrid
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/hybridtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # CONFIG SET against the space registry lock - TODO 553
        add_test(NAME TestConfigLockOrder
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/configlockordertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # rights that differ per key space
        add_test(NAME TestSpaceAcl
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/spaceacltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a stored function survives eviction. Its own process: it drops maxmemory
        # far enough that the sweeper takes almost everything else
        add_test(NAME TestFunctionEviction
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/functionevicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # the same under zstd, where the LRU bits are on before eviction is, so the
        # sweep has to come back for the keys it gave a second chance. It stopped
        # short while a writer held its batch of the memory count - TODO 1056
        add_test(NAME TestFunctionEvictionZstd
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/functionevicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestFunctionEvictionZstd PROPERTIES
                ENVIRONMENT "BARCH_COMPRESSION=zstd")

        # a stored file is never half evicted - TODO 302. Same shape as the test
        # above and for the same reason: it drops maxmemory far enough that the
        # sweeper takes almost everything else
        add_test(NAME TestFsEviction
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/fsevicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # INFO SHARD <key> names the shard the key is really on - TODO 531
        add_test(NAME TestInfoShard
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/infoshardtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # stored Luau functions: the key range, SETF/GETF/REMF/KEYSF
        add_test(NAME TestFunctions
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/functiontest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the standalone program - TODO 237. Driven from python, but the server
        # under test has none in it, which is one of the things asserted
        add_test(NAME TestBarchd
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/barchdtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBarchd PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # barchd on a Unix socket from its command line - TODO 1023
        add_test(NAME TestBarchdSocket
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/barchdsockettest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBarchdSocket PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # package.luau: a repository that says how it is installed - TODO 582
        add_test(NAME TestPackage
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/packagetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPackage PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the git poller and FUNCTIONS SYNC take turns - TODO 583
        add_test(NAME TestSyncRace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/syncracetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSyncRace PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # package.luau depends: a package that pulls more repositories - TODO 585
        add_test(NAME TestPackageDepends
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/packagedepstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPackageDepends PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # library packages stored by commit in the repository graph - TODO 593
        add_test(NAME TestPackageLibrary
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/packagelibtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPackageLibrary PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # readers never see a torn library pin set - TODO 595. Not in the short set:
        # it takes about 25s and doesn't scale down
        add_test(NAME TestPackageLibraryStress
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/packagelibstress.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPackageLibraryStress PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # redis-cli --pipe, the shop's catalog load: an empty line and ECHO - TODO 589
        add_test(NAME TestRedisPipe
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/redispipetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRedisPipe PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the use after free check is a startup option, off unless asked for - TODO 812
        add_test(NAME TestUseAfterFreeCheck
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/uafchecktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestUseAfterFreeCheck PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a silent client or an accept error no longer stops new connections - TODO 509
        add_test(NAME TestAcceptStall
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/acceptstalltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAcceptStall PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a shard's two arena snapshots load as a pair or not at all - TODO 510
        add_test(NAME TestSnapshotPair
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/snappairtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSnapshotPair PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a queue keeps its sequence and its unfinished deliveries over a restart - TODO 511
        add_test(NAME TestQueueCrash
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queuecrashtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestQueueCrash PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a queue's removals are final only at a checkpoint - TODO 1008
        add_test(NAME TestQueueCheckpoint
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queuecheckpointtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestQueueCheckpoint PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a queue hands its handler a batch, and a failed batch goes one at a time - TODO 1011
        add_test(NAME TestQueueBatch
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queuebatchtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestQueueBatch PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # A failed head waits before it is tried again; a refused user is blocked - TODO 1015
        add_test(NAME TestQueueRetry
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queueretrytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestQueueRetry PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # A lock on a name that holds no shard, for records spread over shards - TODO 1018
        add_test(NAME TestStoreMutex
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/storemutextest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestStoreMutex PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # SET over a container made here or loaded from files - TODO 843
        add_test(NAME TestContainerSetOver
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/containersetovertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestContainerSetOver PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a server restart while a queue handler is out - TODO 517
        add_test(NAME TestQueueRestart
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queuerestarttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestQueueRestart PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a queue follows its declaration after it's opened - TODO 516
        add_test(NAME TestQueueRedeclare
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queueredeclaretest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestQueueRedeclare PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # writes made while SAVE runs are still in the change log after a kill - TODO 452
        add_test(NAME TestAofSaveRace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofsavetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofSaveRace PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a write the change log refused isn't applied either - TODO 460
        add_test(NAME TestAofWriteFailure
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aoffailtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofWriteFailure PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a sorted-set write the change log refused answers with an error - TODO 469
        add_test(NAME TestZsetWriteFailure
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/zsetfailtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestZsetWriteFailure PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a sorted-set STORE that fails partway clears its destination - TODO 472
        add_test(NAME TestZsetStoreFallback
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/zsetstorefallbacktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestZsetStoreFallback PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a range-sharded space replays into the shards that own the keys now - TODO 461
        add_test(NAME TestAofRangeReplay
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofrangetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofRangeReplay PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # lists, hashes and ordered sets refuse a range-sharded space - TODO 569
        add_test(NAME TestRangeContainers
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangecontainertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeContainers PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a store saved range sharded isn't loaded hash routed - TODO 570
        add_test(NAME TestRangeRouting
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangeroutingtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeRouting PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # one process to a data directory, and to a change log directory - TODO 571
        add_test(NAME TestDataDirLock
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/datadirlocktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDataDirLock PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # one shard's interval save can't lose keys the rebalancer moved - TODO 462
        add_test(NAME TestRangeIntervalSave
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangesavetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeIntervalSave PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # an evicted key stays gone after a kill, and a replay isn't refused over max_memory - TODO 483
        add_test(NAME TestAofEviction
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofevicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofEviction PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # INCR, EXPIRE, PERSIST and the other update commands survive a kill - TODO 486
        add_test(NAME TestAofUpdate
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofupdatetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofUpdate PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # interval saves checkpoint a hash-sharded space's change log, and never past
        # what the shard files hold - TODO 484
        add_test(NAME TestAofIntervalCheckpoint
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofintervaltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofIntervalCheckpoint PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # replication reconnects after the replica restarts, keeps what it couldn't
        # send, and keeps order - TODO 485
        add_test(NAME TestReplReconnect
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replreconnecttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplReconnect PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # replication sends the shard's result: spaces, pops, races, RESP writes and
        # expiry deadlines all end the same on the replica - TODO 498
        add_test(NAME TestReplResult
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replresulttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplResult PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a shard's two files are one save, and synced before the log is trimmed - TODO 464
        add_test(NAME TestSavePair
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/savepairtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSavePair PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a range-sharded space keeps answering while it saves - TODO 465
        add_test(NAME TestSaveFreeze
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/savefreezetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSaveFreeze PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # what's written during a save is kept, and the files are one moment - TODO 465
        add_test(NAME TestSaveCopyOnWrite
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/savecowtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSaveCopyOnWrite PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # LOAD and RELOAD say when a shard didn't load - TODO 476
        add_test(NAME TestLoadResult
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/loadresulttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestLoadResult PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a save survives defrag shrinking the arena under it - TODO 644
        add_test(NAME TestSaveDefrag
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/savedefragtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSaveDefrag PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a space saved during a transaction loads again, as at BEGIN - TODO 678
        add_test(NAME TestTxRestart
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txrestarttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxRestart PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a crash says what and where in barchd's log - TODO 646
        add_test(NAME TestCrashReport
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/crashreporttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCrashReport PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # replication refuses a gap rather than going on over it, and survives a
        # clean restart of either side - TODO 502
        add_test(NAME TestReplSync
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replsynctest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplSync PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a replica places the primary's writes where its own reads look, or
        # refuses them and says why - TODO 503
        add_test(NAME TestReplLayout
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/repllayouttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplLayout PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a replica fed by shard records alone ends up equal to its primary, for
        # every family of write - TODO 506
        add_test(NAME TestReplEquivalence
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replequivtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplEquivalence PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a shard whose load failed is never saved over its files - TODO 501
        add_test(NAME TestFailedLoadSave
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/failedloadsavetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestFailedLoadSave PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a flushed space stays flushed across SAVE, RELOAD, LOAD and a restart - TODO 477
        add_test(NAME TestEmptySave
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/emptysavetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestEmptySave PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a save holds both sides of a write that changed two shards - TODO 519
        add_test(NAME TestCrossShardSave
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/crosssavetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCrossShardSave PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a replay never puts an older value over a newer one in a file - TODO 520
        add_test(NAME TestAofAhead
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofaheadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofAhead PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the default space keeps a change log when node_aof is on - TODO 1004
        add_test(NAME TestNodeAof
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/nodeaoftest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestNodeAof PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # what a script can't reach in a transaction, and a nested CALLF joining it - TODO 708
        add_test(NAME TestTxScriptApi
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txscriptapitest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxScriptApi PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a transaction scoped to a run with no client session, cron and HTTP - TODO 709
        add_test(NAME TestTxRunScope
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txrunscopetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxRunScope PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # MULTI/EXEC as one transaction - TODO 710
        add_test(NAME TestTxExec
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txexectest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxExec PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a transaction's overlay kept and used again - TODO 711
        add_test(NAME TestTxReuse
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txreusetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxReuse PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a transaction reads its snapshot, from before-images - TODO 701
        add_test(NAME TestTxSnapshot
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txsnapshottest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxSnapshot PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # RANGE and COUNT in a transaction, and phantoms - TODO 701
        add_test(NAME TestTxRange
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txrangetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxRange PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # KEYS in a transaction with a writer queued on the shard - TODO 825
        add_test(NAME TestTxWalkWriter
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txwalkwritertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxWalkWriter PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a script's barch.store goes through the session's transaction - TODO 707
        add_test(NAME TestTxStore
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txstoretest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxStore PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # setBufferAt and the int helpers inside a transaction, and in place - TODO 737
        add_test(NAME TestTxInPlace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txinplacetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxInPlace PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # barch.store.getBuffers: many keys' bytes in one call, one MGET in a transaction - TODO 910
        add_test(NAME TestGetBuffers
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/getbufferstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestGetBuffers PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # barch.store.cursor: range reads into the caller's buffer, recorded once - TODO 962
        add_test(NAME TestCursor
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/cursortest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCursor PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a transaction's reads on configuration hide secrets as a plain call's do - TODO 963
        add_test(NAME TestTxSecrets
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txsecretstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxSecrets PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a SAVE during a transaction doesn't trim writes made since BEGIN - TODO 740
        add_test(NAME TestTxSaveMark
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txsavemarktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxSaveMark PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # COMMITTX and a USE making a new space at once don't deadlock - TODO 714
        add_test(NAME TestTxUse
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txusetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxUse PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # spaces share a maintenance pool, not a thread each - TODO 748
        add_test(NAME TestMaintenancePool
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/maintenancepooltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMaintenancePool PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a script's barch.store range reads in a transaction - TODO 701
        add_test(NAME TestTxStoreRange
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txstorerangetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxStoreRange PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # counts and offsets inside a transaction without walking every key - TODO 765
        add_test(NAME TestTxCount
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txcounttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxCount PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a count that stays out of the transaction, for a query planner - TODO 810
        add_test(NAME TestTxLooseCount
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txloosecounttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLooseCount PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # barch.store.rangeValues, and function sources left out of compression - TODO 764, 767
        add_test(NAME TestRangeValues
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangevaluestest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeValues PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # barch.tx.savepoint, a transaction's writes taken back when fn raises - TODO 766
        add_test(NAME TestSavepoint
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/savepointtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSavepoint PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # SETEX, PSETEX and GETSET over a key that's there, in a transaction or not - TODO 768
        add_test(NAME TestTxDeadline
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txdeadlinetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxDeadline PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # BEGINTX on a range sharded space - TODO 771
        add_test(NAME TestTxRanged
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txrangedtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxRanged PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a space ROLLBACK under an open transaction conflicts, Raft too - TODO 772
        add_test(NAME TestTxSpaceRollback
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txspacerollbacktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxSpaceRollback PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a version's layer is made of shards only where writes land, used again - TODO 773
        add_test(NAME TestTxThroughput
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txthroughputtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxThroughput PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_SANITIZE=${SANITIZE}")

        # commits on different shards at once, and sharing a sync of the log - TODO 775
        add_test(NAME TestTxGates
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txgatestest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxGates PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_SANITIZE=${SANITIZE}")

        # SETINTX, a test command: BEGINTX, SET and COMMITTX in one call - TODO 778
        add_test(NAME TestTxSetInTx
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txsetintxtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxSetInTx PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_SANITIZE=${SANITIZE}")

        # a transaction's limits: tx_max_keys, tx_max_bytes, tx_max_age_ms - TODO 701
        add_test(NAME TestTxLimits
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txlimitstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLimits PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the read log keeps no copy of the keys read, and conflicts stay the same - TODO 755
        add_test(NAME TestTxReadLog
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txreadlogtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxReadLog PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # statistics for transactions - TODO 706
        add_test(NAME TestTxStats
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txstatstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxStats PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a script's transaction is its connection's - TODO 705
        add_test(NAME TestTxScript
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txscripttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxScript PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # transactions in a space with no Raft, atomic in the change log - TODO 450
        add_test(NAME TestTxLocal
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txlocaltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLocal PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a transaction against its change log: torn, cut, synced late, saved over, full - TODO 450
        add_test(NAME TestTxLog
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txlogtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLog PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # logical_allocated batched per thread, frees too, never wraps - TODO 868
        add_test(NAME TestLogicalBatch
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/logicalbatchtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestLogicalBatch PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # FLUSHDB and FLUSHALL are in the change log - TODO 478
        add_test(NAME TestAofClear
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofcleartest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofClear PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # LOAD and a failed RETRIEVE are in step with the change log - TODO 479
        add_test(NAME TestAofLoad
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aofloadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofLoad PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # RETRIEVE copies a key space from another barch - TODO 480
        add_test(NAME TestRetrieve
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/retrievetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRetrieve PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a torn change log record doesn't hide the writes after it - TODO 466
        add_test(NAME TestAofTornTail
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aoftorntest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAofTornTail PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a big pipeline gets every reply back, whole and in order - TODO 475
        add_test(NAME TestPipelineReplies
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/pipelinereplytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPipelineReplies PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # pipelined GETs answered as a batch give GET's own replies - TODO 851
        add_test(NAME TestGetBatch
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/getbatchtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestGetBatch PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # requests split across reads, over tcp, unix and TLS - TODO 855
        add_test(NAME TestSplitRead
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/splitreadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSplitRead PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # START moves the listener, its flags, and two in a row - TODO 856
        add_test(NAME TestStart
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/starttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestStart PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # each Valkey module wrapper calls the handler it's named after - TODO 455
        add_test(NAME TestModuleWrappers
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/modulewrappertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # files modelled as keys, and read back through stored functions - TODO 235
        add_test(NAME TestFileStore
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/fstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # an overdue key is gone before the sweep takes it - TODO 980
        add_test(NAME TestOverdueKeys
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/overduetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestFunctionSync
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/functionsynctest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestDir
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dirtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestGitRepos
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/gitrepostest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a stored function run on a schedule - TODO 249
        # the queue transport declaration and its validation - TODO 366
        add_test(NAME TestQueue
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queuetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the consumer: a published message reaching its function - TODO 366
        add_test(NAME TestQueueConsumer
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queueconsumertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a fast publisher does not make the consumer recompile - TODO 1005
        add_test(NAME TestQueueReads
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/queuereadstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestCron
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/crontest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        if (ADD_LUAU)
            add_test(NAME TestNkLuau
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/nkluautest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            add_test(NAME TestSimdjsonLuau
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/simdjsontest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            add_test(NAME TestHttpLuau
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httptest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            if (BARCH_HAS_COFETCH)
                add_test(NAME TestFetchLuau
                        COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/fetchluautest.py
                        WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
                add_test(NAME TestMailLuau
                        COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mailluautest.py
                        WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
                # a raise after park_call that the script catches - TODO 942
                add_test(NAME TestParkRaise
                        COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/parkraisetest.py
                        WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
                # a parked call whose client leaves - TODO 559
                add_test(NAME TestParkDisconnect
                        COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/parkdisconnecttest.py
                        WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
                # a route handler that waits on I/O parks - TODO 911
                add_test(NAME TestHttpPark
                        COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httpparktest.py
                        WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
                # a native call requiring a module inside call() - TODO 567
                add_test(NAME TestAotRequire
                        COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aotrequiretest.py
                        WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            endif ()
            add_test(NAME TestRespTransport
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/resptransporttest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # service() declares every kind, transport() still does - TODO 557
            add_test(NAME TestService
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/servicetest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # barch.space from HTTP routes at once, and as different users - TODO 559
            add_test(NAME TestHttpSpace
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httpspacetest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # a rewritten route lets its old handlers go - TODO 560
            add_test(NAME TestHttpReload
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httpreloadtest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # the websocket transport, from Luau and from WASM - TODO 901
            add_test(NAME TestWebsocket
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/websockettest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # a push that throws inside http_vm_call, and locked request metatables - TODO 575
            add_test(NAME TestHttpHarden
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httphardentest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # HTTPS, and STATUS reporting it with no ssl.proto - TODO 1050
            add_test(NAME TestHttps
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httpstest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # a service() table that raises as it is read - TODO 871
            add_test(NAME TestServiceRead
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/servicereadtest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestServiceRead PROPERTIES ENVIRONMENT
                    "BARCHD=${CMAKE_BINARY_DIR}/barchd")
            # a CALLF whose wait runs out - TODO 874
            add_test(NAME TestCallfTimeout
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/callftimeouttest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestCallfTimeout PROPERTIES ENVIRONMENT
                    "BARCHD=${CMAKE_BINARY_DIR}/barchd")
            # barch.vec bitmaps: compare, bits, foldBits - TODO 966
            add_test(NAME TestVecBits
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/vecbitstest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestVecBits PROPERTIES ENVIRONMENT
                    "BARCHD=${CMAKE_BINARY_DIR}/barchd")
            # barch.vec reads a store cursor's value in place - TODO 969
            add_test(NAME TestVecCursor
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/veccursortest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestVecCursor PROPERTIES ENVIRONMENT
                    "BARCHD=${CMAKE_BINARY_DIR}/barchd")
            # a slice that ends inside a script's own coroutine - TODO 875
            add_test(NAME TestLuauCoroSlice
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/luaucoroslicetest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            set_tests_properties(TestLuauCoroSlice PROPERTIES ENVIRONMENT
                    "BARCHD=${CMAKE_BINARY_DIR}/barchd")
            # kept requests, handle metatables and deep JSON - TODO 572
            add_test(NAME TestLuauBindings
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/luaubindingtest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        endif ()

        # a files route serving another space's file store - TODO 371
        if (BARCH_HAS_CROW)
            add_test(NAME TestFilesSpace
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/filesspacetest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        endif ()

        # resp.connect - the pooled RESP client for stored functions - TODO 379
        if (BARCH_HAS_CROW)
            add_test(NAME TestRespClient
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/respclienttest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        endif ()

        # sp:call - a command in another space from Luau - TODO 378
        if (BARCH_HAS_CROW)
            add_test(NAME TestSpaceCall
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/spacecalltest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        endif ()

        # barch.fs.space: another space's file store from Luau - TODO 374
        if (BARCH_HAS_CROW)
            add_test(NAME TestFsSpace
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/fsspacetest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        endif ()

        # OFFSET on FS LS, DIR LS and fs.list - TODO 373
        add_test(NAME TestFsOffset
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/fsoffsettest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the graph store beside FS: nodes joined by edges, as ids - TODO 382
        add_test(NAME TestGraph
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/graphtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the page walk for backups, over BEGIN-time pages, and ROLLBACK - TODO 416, 417
        add_test(NAME TestPageWalk
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/pagewalktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # streaming save and load of a whole space, as numbered blocks - TODO 418
        add_test(NAME TestStreamBackup
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/streambackuptest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a test's redis client sends a command once, and waits for its answer - TODO 957
        add_test(NAME TestClientDefaults
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clientdefaultstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestClientDefaults PROPERTIES LABELS "short")

        # secondary indexes over composite key fields, phase 1 - TODO 422
        add_test(NAME TestPermIndex
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/permindextest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a FIND sees writes the maintenance thread is still applying - TODO 643
        add_test(NAME TestIndexDrain
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/indexdraintest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # space handles kept past the call that made them - TODO 427
        add_test(NAME TestSpaceHandles
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/spacehandletest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # an argument over redis_max_item_len gets an error, not a hang - TODO 428
        add_test(NAME TestRespOversize
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/respoversizetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # and the session it errors on is let go, with no close racing the
        # session collector - TODO 489
        add_test(NAME TestRespProtoErrClose
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/respprotoerrclosetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a function's own deadline and slice, and running-time deadlines - TODO 434
        add_test(NAME TestFunctionLimits
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/functionlimitstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # RANGE and ZRANGE reaching an offset by node counts - TODO 369
        add_test(NAME TestRangeOffset
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangeoffsettest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # unlabelled, so verify never ran it - TODO 712
        set_tests_properties(TestRangeOffset PROPERTIES LABELS short)

        # a range read over ordered shards holds only the shards it reads - TODO 703
        add_test(NAME TestRangeLock
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangelocktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeLock PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # DBSIZE on a range sharded space holds while the rebalancer moves keys - TODO 857
        add_test(NAME TestRangeSize
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangesizetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeSize PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # KSPACE DEPENDS refuses a range sharded space - TODO 715
        add_test(NAME TestRangeDepends
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangedependstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeDepends PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        add_test(NAME TestMergeRoute
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mergeroutetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMergeRoute PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # INFO transactions lists each open transaction - TODO 720
        add_test(NAME TestTxList
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txlisttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxList PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a pessimistic commit checks container keys in their own shard - TODO 955
        add_test(NAME TestTxContainerRead
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txcontainerreadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxContainerRead PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # DEL of a list takes its header too - TODO 891
        add_test(NAME TestListDel
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/listdeltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestListDel PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the volatile eviction policies take only keys with an expiry - TODO 893
        add_test(NAME TestVolatileEvict
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/volatileevicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestVolatileEvict PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a function's deadline running out as barch.tx.run's BEGINTX opens - TODO 758
        add_test(NAME TestTxRunBegin
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txrunbegintest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxRunBegin PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a \1 in a key comes back whole from KEYS and RANGE - TODO 760
        add_test(NAME TestKeyBytes
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/keybytestest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestKeyBytes PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # barch.uuid(): ordered UUIDv7s - TODO 761, and barch.time() - TODO 763
        add_test(NAME TestUuid
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/uuidtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestUuid PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # BEGINTX PESSIMISTIC: key locks, their waits and timeouts - TODO 719
        add_test(NAME TestTxPessimistic
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txpessimistictest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxPessimistic PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # range locks for walks in a pessimistic transaction - TODO 749
        add_test(NAME TestTxRangeLock
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txrangelocktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxRangeLock PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # GRAPH in a transaction: on the overlay, ids from the space, and the whole
        # graph locked in a pessimistic one - TODO 750
        add_test(NAME TestTxGraph
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txgraphtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxGraph PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # barch.graph in a transaction, the same as GRAPH, since it runs GRAPH - TODO 756
        add_test(NAME TestTxLuauGraph
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txluaugraphtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLuauGraph PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a key lock waited for parked, not on the I/O thread - TODO 721
        add_test(NAME TestTxLockPark
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txlockparktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLockPark PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a parked command whose time runs out as it's woken answers once - TODO 878
        add_test(NAME TestBlockWake
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/blockwaketest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBlockWake PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a park answers from the space it was made in, and leaves no registration - TODO 926
        add_test(NAME TestBlockSpace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/blockspacetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBlockSpace PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # replies ahead of a blocking command go out before it parks - TODO 930
        add_test(NAME TestReadChain
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/readchaintest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReadChain PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a USE, HELLO or MULTI behind a batch changes the connection - TODO 931
        add_test(NAME TestBatchState
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/batchstatetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBatchState PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a TLS session that read a bad record or a close_notify is let go - TODO 932
        add_test(NAME TestSessionEnd
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/sessionendtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSessionEnd PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a client that stops reading a streamed reply holds up no commit - TODO 925
        add_test(NAME TestStreamGate
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/streamgatetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestStreamGate PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a client reset mid-stream is let go - TODO 943
        add_test(NAME TestStreamReset
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/streamresettest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestStreamReset PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a batch stops when its reply can't be written - TODO 935
        add_test(NAME TestBatchWrite
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/batchwritetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBatchWrite PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # HGETALL answers a map under RESP3 - TODO 936
        add_test(NAME TestResp3Map
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/resp3maptest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestResp3Map PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # pairs nest under RESP3, HGETALL of a missing key is empty - TODO 948
        add_test(NAME TestResp3Pairs
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/resp3pairtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestResp3Pairs PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # ZINCRBY that leaves the score where it was keeps the member - TODO 950
        add_test(NAME TestZincrbySame
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/zincrbysametest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestZincrbySame PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # ZSCAN, its shapes against Valkey, and no member missed when scores move - TODO 951
        add_test(NAME TestZscan
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/zscantest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestZscan PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 4 keeps results around its storage and page switches - TODO 1094
        add_test(NAME TestWorkingSet
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/workingsettest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestWorkingSet PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 5: a reply that fails part way leaves no second reply inside it - TODO 1103
        add_test(NAME TestReplyFraming
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replyframingtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplyFraming PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 5: storage growth is not request work - TODO 1116
        add_test(NAME TestStorageWork
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/storageworktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestStorageWork PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 5: a write that runs out of heap fails whole - TODO 1117
        add_test(NAME TestHeapFail
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/heapfailtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestHeapFail PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a space with keys may not switch ordered - TODO 1121
        add_test(NAME TestOrderedSwitch
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/orderedswitchtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestOrderedSwitch PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 5: a woken blocked pop that runs out of heap - TODO 1118
        add_test(NAME TestWakeFail
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/wakefailtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestWakeFail PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # ZPOPMAX walks down with previous() over every node type - TODO 1117
        add_test(NAME TestZpopMax
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/zpopmaxtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestZpopMax PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 5: a write refused its working memory leaves the old state - TODO 1104
        add_test(NAME TestWriteReserve
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/writereservetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestWriteReserve PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # phase 6: rounds on one server with a SAVE beside each; work and reply
        # bytes clear and call counts match after every round - TODO 1107
        add_test(NAME TestMemoryRounds
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/memory_baseline.py
                        ${CMAKE_BINARY_DIR}/barchd --cases mixed get set --rounds 3 --save
                        --iterations 100 --output ${CMAKE_BINARY_DIR}/memory-rounds.json
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMemoryRounds PROPERTIES FIXTURES_SETUP memory_rounds)

        # the compare's verdicts on made-up runs - TODO 1113
        add_test(NAME TestMemoryCompareSelf
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/memorycomparetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMemoryCompareSelf PROPERTIES LABELS "short")

        # TestMemoryRounds' output against test/memory-limits.json - TODO 1113.
        # Heap peaks and settled used_memory are ranges, so this has its own
        # label and stays out of `memory`, which holds exact checks only.
        # `ctest -L memory_ranges` runs TestMemoryRounds first through the fixture.
        add_test(NAME TestMemoryCompare
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/memory_compare.py
                        ${CMAKE_BINARY_DIR}/memory-rounds.json
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMemoryCompare PROPERTIES LABELS "memory_ranges"
                FIXTURES_REQUIRED memory_rounds)

        # a SAVE with nothing written maps no arena pages - TODO 1108
        add_test(NAME TestSaveMapping
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/savemappingtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSaveMapping PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # MGET decompresses a compressed value, as GET does - TODO 1122
        add_test(NAME TestMgetCompressed
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mgetcompressedtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMgetCompressed PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # MGET gives nil for a tombstone, as GET does - TODO 1123
        add_test(NAME TestMgetTomb
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mgettombtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMgetTomb PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # MOVE, COPY DB and INCR on compressed or hashed leaves - TODO 1125
        add_test(NAME TestCrossSpaceState
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/crossspacestatetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCrossSpaceState PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the key walks show only what GET shows: no tombs or overdue keys - TODO 1127
        add_test(NAME TestLiveWalk
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/livewalktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestLiveWalk PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the shard calls that can hand out a tomb are named raw_ - TODO 1129
        add_test(NAME TestRawNames
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rawnamestest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRawNames PROPERTIES LABELS "short")

        # the shard files a key in the hash or the tree, not the caller - TODO 1130
        add_test(NAME TestShardHashed
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/shardhashedtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestShardHashed PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # INCRBYFLOAT and HINCRBYFLOAT refuse a sum that is not finite - TODO 1131
        add_test(NAME TestFloatOverflow
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/floatoverflowtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestFloatOverflow PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a copy onto an existing key takes the source's TTL - TODO 1132
        add_test(NAME TestCarriedTtl
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/carriedttltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCarriedTtl PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # DBSIZE counts container entries in an unordered space - TODO 1133
        add_test(NAME TestDbsizeUnordered
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dbsizeunorderedtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDbsizeUnordered PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # an old save's container fields in the hash move to the tree at load - TODO 1134
        add_test(NAME TestOldHashedFields
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/oldhashedfieldstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestOldHashedFields PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a load counts the tombs it reads, and a SET over a hashed tomb uncounts it - TODO 1139
        add_test(NAME TestTombReload
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/tombreloadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTombReload PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_TEST_CHECK_TOMBS=1")
        # a DEL in an unordered DEPENDS space writes a tomb reads find, and a
        # restart keeps it - TODO 1141
        add_test(NAME TestDependsTomb
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dependstombtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDependsTomb PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_TEST_CHECK_TOMBS=1")
        # leaf state transitions: cold-compress TTL, hybrid tomb overwrite,
        # KEEPTTL, OOM tomb/update atomicity, unordered COMPRESS, defrag tomb TTL - TODO 1170-1178
        add_test(NAME TestLeafState
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/leafstatetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestLeafState PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_TEST_CHECK_TOMBS=1")
        # range sharding audit: search_leaf route check, OOM move
        # safety, tomb rebalance/repartition, foreign mid-fetch rebalance, RETRIEVE
        # dictionary order, ORDERED OFF refusal, KSPACE MERGE, FLUSHDB route reset -
        # TODO 1179-1184, 1186-1189
        add_test(NAME TestRangeShardAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangeshardaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRangeShardAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd;BARCH_TEST_CHECK_TOMBS=1")
        # client transaction and MVCC overlay audit: COMMITTX arity, expired overlay writes,
        # DEPENDS rollback, parked reader wakes, drop-while-parked, plain write waits,
        # unordered scratch pool - TODO 1201-1203, 1205, 1209-1210
        add_test(NAME TestTxAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # persistence, AOF, export/import, and streaming load audit - TODO 1211-1215, 1218
        add_test(NAME TestPersistenceAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/persistenceaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPersistenceAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # allocator, hash_arena, CoW, file-backed mapping, and defrag audit - TODO 1221-1229
        add_test(NAME TestAllocatorAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/allocatoraudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAllocatorAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # RPC, RESP parser, session pipeline, server lifecycle, and io_uring audit - TODO 1233-1242
        add_test(NAME TestRpcAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rpcaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRpcAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # transactions, tx_locks, block_core, and lock_api audit - TODO 1243-1251
        add_test(NAME TestTxLocksAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txlocksaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLocksAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # auth, ACL, HTTP, sessions, and perm_index audit - TODO 1252-1260
        add_test(NAME TestAuthHttpAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/authhttpaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestAuthHttpAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # ART core, node expansion, key_range, dictionary_compressor, and glob audit - TODO 1264-1270
        add_test(NAME TestArtAudit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/artaudittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestArtAudit PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # KEYS over DEPENDS takes the latch to look in the space on top, so defrag
        # can't hide a tomb from it - TODO 1157
        add_test(NAME TestKeysDefrag
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/keysdefragtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestKeysDefrag PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a load notes an expiring key, so COUNT walks past overdue ones after a restart - TODO 1140
        add_test(NAME TestExpiryReload
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/expiryreloadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestExpiryReload PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a connection frees a reply buffer over 64 KiB once it is sent - TODO 1110
        add_test(NAME TestReplyKeep
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replykeeptest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestReplyKeep PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # names that look like numbers keep their bytes - TODO 952
        add_test(NAME TestNumericName
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/numericnametest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestNumericName PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a half closed session stays where stop() can reach it - TODO 933
        add_test(NAME TestHalfCloseStop
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/halfclosestoptest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestHalfCloseStop PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a park in a space that is unloaded or dropped - TODO 944
        add_test(NAME TestBlockUnload
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/blockunloadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestBlockUnload PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a connection that ran USE on a dropped space follows the name - TODO 945
        add_test(NAME TestUseDrop
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/usedroptest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestUseDrop PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a blocking pop isn't missed by a push, and only its timeout answers nil - TODO 879
        add_test(NAME TestPopPark
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/popparktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestPopPark PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # COMMITTX doesn't answer OK when its marker's sync failed - TODO 881
        add_test(NAME TestTxSyncFail
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txsyncfailtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxSyncFail PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # an open snapshot still reads a key that memory takes - TODO 886
        add_test(NAME TestTxEvictSnap
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txevictsnaptest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxEvictSnap PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a ring of lock waits answered with TXDEADLOCK at once - TODO 724
        add_test(NAME TestTxDeadlock
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txdeadlocktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxDeadlock PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # ledger, auction, cinema, orders, warehouse and on-call jobs keep their
        # invariants with many clients at once - TODO 725
        add_test(NAME TestTxWorkload
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txworkloadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxWorkload PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        add_test(NAME TestTxWorkloadOptimistic
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txworkloadtest.py --mode optimistic
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxWorkloadOptimistic PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # the same jobs reading what they write with GETFORUPDATE - TODO 729
        add_test(NAME TestTxWorkloadForUpdate
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txworkloadtest.py --forupdate
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxWorkloadForUpdate PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # GETFORUPDATE and MGETFORUPDATE - TODO 729
        add_test(NAME TestTxForUpdate
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txforupdatetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxForUpdate PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # transactions from Luau: barch.tx and the barch.store locks - TODO 732
        add_test(NAME TestTxLuau
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txluautest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxLuau PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # a stored function's lock wait parks - TODO 731
        add_test(NAME TestTxFunctionPark
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txfunctionparktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxFunctionPark PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the examples in examples/transactions still run - TODO 727
        add_test(NAME TestTxExamples
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/txexamplestest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestTxExamples PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # ACL key patterns are parsed and refused rather than silently dropped
        add_test(NAME TestAclFilter
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aclfiltertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestKeysStream
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/keysstreamtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestChaos
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/chaostest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # RANDOMKEY beside writers on the same shards, which TSan caught - TODO 377
        add_test(NAME TestRandomKeyRace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/randomkeyracetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # keys sharing a prefix of 256 bytes or more - TODO 473
        add_test(NAME TestLongPrefix
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/longprefixtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # sorted-set writes beside writers on the same shards - TODO 463, TODO 467
        add_test(NAME TestZsetRace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/zsetracetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the content gauges are per shard, so clearing one key space must not zero them
        add_test(NAME TestShardStats
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/shardstatstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # error counters for monitoring: timeouts, script errors, oom sheds,
        # refused connections, call and socket failures - TODO 391
        add_test(NAME TestErrStats
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/errstatstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # SETF ... AOT: the native-code experiment flag - TODO 392
        add_test(NAME TestAot
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aottest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # stored functions written in WebAssembly, only in an ADD_WASM build - TODO 820
        if (BARCH_HAS_WASM)
            add_test(NAME TestWasmFunctions
                    COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/wasmfunctiontest.py
                    WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
            # short, so the ASan and TSan jobs run it too - TODO 835
            set_tests_properties(TestWasmFunctions PROPERTIES LABELS short)
        endif ()

        # a function reads the clock for its deadline at one interrupt in a few, not
        # every one, counted through INFO - TODO 809
        add_test(NAME TestDeadlineChecks
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/deadlinechecktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a call past its deadline goes on in the overtime pool while there's room;
        # Luau, AOT and, in an ADD_WASM build, WASM - TODO 836
        add_test(NAME TestOvertime
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/overtimetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a native call stuck where it can't yield, with the CPU clock slowed so the
        # crowded case happens every run - TODO 802, TODO 805
        add_test(NAME TestAotCrowded
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aotcrowdedtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # hookless-native park race: an AOT frame parked on a foreign fill
        # while its deadline watch fires - TODO 393
        add_test(NAME TestAotParkRace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/aotparkracetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # configuration taken from the environment. Reads it at import, so the test
        # drives child processes with the environment set
        add_test(NAME TestEnvConfig
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/envconfigtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the per key space range sharding option and its plumbing
        add_test(NAME TestRangeShardConfig
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangeshardtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestForeign
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/foreigntest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestKeySplit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/keysplittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestForeignLuau
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/foreign_luau.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestForeignMysql
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/foreign_mysql.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestForeignPostgres
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/foreign_postgres.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the ordered routing the option selects, and the rebalancer behind it
        add_test(NAME TestRangeShardRouting
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangeroutetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # turning the option on for a space that already has hash sharded data in it.
        # Runs in two processes, because a key space reads its options once
        add_test(NAME TestRangeShardConvert
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangeconverttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the exact bytes each command answers with. Everything else drives barch through
        # the embedded interface or through redis-py, and neither can see a reply shape -
        # redis-py parses a bulk string and a one element array holding one into values
        # that compare equal. Every defect in DONE 33 was invisible to the suite without it
        # valkey's own tests, translated and run against valkey first and then barch -
        # see TODO 40. The valkey run is what decides which translations are faithful, so
        # this needs the valkey-server that test/CMakeLists.txt fetches; without it the
        # test reports SKIP and passes rather than failing on a missing dependency
        # the same command through a local handle and a remote one must agree. Guards the
        # reply decoder on the binary protocol, which got every element after the first
        # wrong for as long as nothing asked it for more than one - see DONE 40
        # SCAN's contract: a full iteration reports every key present at its start and
        # still present at its end, whatever is written while it runs. Hand written from
        # valkey's unit/scan.tcl, which cannot be translated mechanically - see TODO 40
        add_test(NAME TestScanGuarantees
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/scantest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestRemoteArrays
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/remotearraytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # one name holds one kind of collection, and the kinds count only their own
        # entries. Asserted against literals rather than against each other, because the
        # miscount this replaced was two walks of one prefix agreeing with each other while
        # both were wrong - see DONE 48
        # a logical export is the migration path a storage version bump leaves people
        # needing, so the test is a round trip through an emptied store - see DONE 61
        add_test(NAME TestExportRoundTrip
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/exporttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestContainerKinds
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/containerkindtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestValkeyDifferential
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/valkeytrans/differential.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestRespShapes
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/respshapetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBindings
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/bindingtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestGlobPerformance
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/globperftest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the same measurement over JSON shaped values, where a query starts with a
        # quote or a colon and the shortcuts have nothing to skip. Run separately
        # because loading a second corpus into a space that has been globbed over is
        # presently far too slow - see TODO 13
        add_test(NAME TestGlobPerformanceJson
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/globperftest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestGlobPerformanceJson PROPERTIES
                ENVIRONMENT "BARCH_PERF_CORPUS=json")
        # -fprofile-update=atomic makes every branch counter a locked add the scan
        # threads share. The fast matcher takes more branches per byte, so a coverage
        # build times the counters, not the matcher. Print, don't compare - TODO 870
        if (COVERAGE)
            set_property(TEST TestGlobPerformance TestGlobPerformanceJson APPEND
                    PROPERTY ENVIRONMENT "BARCH_PERF_NO_CEILING=1")
        endif ()

        add_test(NAME TestReplyShape
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/replyshapetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestScanGlob
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/scanglobtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestRespInfoMemory
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/redisinfotest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # walks over a dependent space, and a chain of them, see the merged view - TODO 701
        add_test(NAME TestDependsIter
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dependsitertest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDependsIter PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        # commands on a dependent space read through it, and leave its source alone - TODO 701
        add_test(NAME TestDependsWrite
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dependswritetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDependsWrite PROPERTIES LABELS "short" ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")
        add_test(NAME TestMerge
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mergetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a merge between two spaces with different dictionaries - TODO 451
        add_test(NAME TestMergeCompress
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/mergecompresstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestTraffic
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/traffictest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestLowerBound
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/lowerboundtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestRangeLimit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rangelimittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # in the short set: the sanitizer job is the reason it exists - TODO 325
        add_test(NAME TestTrafficRace
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/trafficracetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestSpaceThread
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/spacethreadtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestBpopThread
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/bstartest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestLargeDataSave
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/largetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        add_test(NAME TestLargeDataLoad
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/largetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        # the same script and the same directory: the load reads what the save
        # wrote, so the two can't run at once under ctest -j
        set_tests_properties(TestLargeDataLoad PROPERTIES DEPENDS TestLargeDataSave)

        add_test(NAME TestCompression
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/compresstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # the maintenance sweeps hand freed arena memory back with MADV_DONTNEED - TODO 824
        add_test(NAME TestMadvise
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/madvisetest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # barch.store.getDictionary / setDictionary - TODO 458
        add_test(NAME TestDictionaryBinding
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dictionarybindingtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # a RETRIEVE brings the source's dictionary with the space - TODO 521
        add_test(NAME TestRetrieveDictionary
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/retrievedicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRetrieveDictionary PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a RETRIEVE that fails or is killed partway leaves the change log in
        # step with the files - TODO 524
        add_test(NAME TestRetrieveCrash
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/retrievecrashtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRetrieveCrash PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a RETRIEVE from a source that goes silent fails instead of hanging -
        # TODO 1063. The old code hangs, and the TIMEOUT is what says so
        add_test(NAME TestRetrieveSilent
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/retrievesilenttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRetrieveSilent PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd" TIMEOUT 300)

        # barch's files stay where they started when the working directory moves -
        # TODO 526
        add_test(NAME TestDataDir
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/datadirtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDataDir PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the fs id counter is a meta key no client can see or change - TODO 527
        add_test(NAME TestMetaKeys
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/metakeytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMetaKeys PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # the dictionary file and the shard files, over restarts - TODO 518
        add_test(NAME TestDictionaryDurability
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/dictdurabilitytest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestDictionaryDurability PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        add_test(NAME TestScan
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/scantest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})

        # barchd stops cleanly, and quickly, while its background threads are
        # busy - TODO 533, 538
        add_test(NAME TestCleanExit
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/cleanexittest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestCleanExit PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # ROLLBACK puts back the files, the log and the range routes too - TODO 539, 543
        add_test(NAME TestRollback
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/rollbacktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRollback PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # MSETNX checks and writes as one step - TODO 540
        add_test(NAME TestMsetnx
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/msetnxtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestMsetnx PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a directory import stays inside the directory - TODO 541
        add_test(NAME TestSymlinkWalk
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/symlinkwalktest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestSymlinkWalk PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a partial RETRIEVE leaves every value readable - TODO 534
        add_test(NAME TestRetrievePartialDictionary
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/retrievepartialdicttest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestRetrievePartialDictionary PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a remembered file source miss goes when its ttl does - TODO 544
        add_test(NAME TestFsMiss
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/fsmisstest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestFsMiss PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a function called from another with CALLF runs to the end in its
        # caller, and an HTTP handler's header sets its deadline - TODO 552
        add_test(NAME TestNestedCall
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/nestedcalltest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestNestedCall PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # a function keeps its own deadline after calling another with CALLF - TODO 576
        add_test(NAME TestNestedCtx
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/nestedctxtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestNestedCtx PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # only barch.auth makes an HTTP session - TODO 542
        add_test(NAME TestHttpSession
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/httpsessiontest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestHttpSession PROPERTIES ENVIRONMENT
                "BARCHD=${CMAKE_BINARY_DIR}/barchd")

        # The set worth running under a sanitizer: the ones that put several
        # threads through the server at once, which is where TSan has actually
        # found things. Pair it with BARCH_TEST_SCALE so they finish - see
        # test/scale.py and TODO 206:
        #
        #   cmake -B build-tsan -DTEST_OD=ON -DSANITIZE=thread \
        #         -DCMAKE_BUILD_TYPE=RelWithDebInfo
        #   cmake --build build-tsan --target barch --parallel 2
        #   ( cd build-tsan ; BARCH_TEST_SCALE=0.05 ctest -L short --output-on-failure )
        #
        # TestBarchLru is deliberately not here. Its assertions are about
        # absolute memory pressure - it fills past a cap and checks that inserts
        # start being refused - so a smaller key count just means eviction keeps
        # up and oom_avoided_inserts stays zero. Scaling it would mean scaling
        # the cap and the overshoot together against a memory model nobody has
        # written down, so it stays full size and out of the short set.
        # TestBarchLruRecency is out for the same reason: it needs enough keys
        # to get well past the cap before the hot and cold halves can be told
        # apart at all. See TODO 305.
        #
        # TestClean and the four install tests carry the label as well, not
        # because they are worth sanitizing but because the set has to stand on
        # its own: the install tests build the venv everything else runs in, and
        # TestClean removes the .dat files a previous run left in the build
        # directory - without it TestBarchPy loads stale data and fails on a key
        # count. They are defined first, so they still run first.
        set_tests_properties(
                TestClean
                TestInstallVENV TestInstallRedisPy TestInstallRequestsPy TestBarchInstallPy
                TestBarchPy TestBarchRPC
                TestRespClientLocal TestRespClientLocalRESP3
                TestAsyncPipeline TestHybrid
                TestFunctions TestFunctionSync TestGitRepos TestDir TestFetchLuau
                TestCron
                TestKeysStream TestChaos TestScanGuarantees
                # the streamed KEYS reply crosses from a worker to the socket's thread - TODO 488
                TestKeysStall
                # reading stops and resumes around the send queue and the batch path - TODO 490
                TestOutputBackpressure
                # one walk, encoded by glob workers into one buffer - TODO 491
                TestKeysNilPad
                # MGET locks a run of shards at once, in shard number order - TODO 827
                TestMgetBatch
                # string writes choose the index the read will look in - TODO 828
                TestHashWrites
                # CLIENT LIST reads queue sizes the socket and worker threads publish - TODO 492
                TestClientOmem
                # every session adds to and takes from one shared total - TODO 493
                TestMemClients
                # a region's own write lock met by its reads - TODO 497
                TestLockedRead
                # a lock on a name, held while its body takes shard locks - TODO 1018
                TestStoreMutex
                # defrag on the maintenance thread while clients write - TODO 364
                TestDefragTomb
                # maintenance reads active_defrag while CONFIG SET writes it - TODO 605
                TestDefragToggle
                # RANDOMKEY walked a shard with no lock - TODO 377
                TestRandomKeyRace
                # sorted-set writes that went unlocked - TODO 463
                TestZsetRace
                # a node prefix length that wrapped at 256 - TODO 473
                TestLongPrefix
                # a new reactor thread and its pool - TODO 379
                TestRespReply TestRespClient
                TestMerge TestSpaceThread TestBpopThread
                TestCompression TestScan TestTrafficRace
                # the dictionary binding, same compression path - TODO 458
                TestDictionaryBinding
                # new buffer arithmetic, so the sanitizer jobs should see it - TODO 351
                TestQueueFile TestAofRecord TestAofLog
                # same reason - a new record format and a new file - TODO 366
                TestMessageQueue
                # new key-codec and parser arithmetic - TODO 448, TODO 449. Only
                # the glob one: the other two link lbarch and are registered
                # where lbarch is built, not in the sanitizer jobs.
                TestGlobPatternBounds
                # lock and unlock counts over a source chain - TODO 453
                TestSourceChainLocks
                # a socket closed under the session collector - TODO 489
                TestRespProtoErrClose
                # CONFIG SET against the space registry lock - TODO 553
                TestConfigLockOrder
                # HTTP routes opening spaces at the same time - TODO 559
                TestHttpSpace
                # a parked call whose client leaves - TODO 559
                TestParkDisconnect
                # a raise after park_call that the script catches - TODO 942
                TestParkRaise
                # a route handler that waits on I/O parks - TODO 911
                TestHttpPark
                # a rewritten route lets its old handlers go - TODO 560
                TestHttpReload
                # the websocket transport - TODO 901
                TestWebsocket
                # a push that throws inside http_vm_call - TODO 575
                TestHttpHarden
                # a service() table that raises as it is read - TODO 871
                TestServiceRead
                # a CALLF whose wait runs out - TODO 874
                TestCallfTimeout
                # barch.vec bitmaps - TODO 966
                TestVecBits
                # a slice that ends inside a script's own coroutine - TODO 875
                TestLuauCoroSlice
                # package.luau applied by the function sync - TODO 582
                TestPackage
                # the poller's interval, and syncs one at a time - TODO 583
                TestSyncRace
                # repositories a package depends on, transitively - TODO 585
                TestPackageDepends
                # library packages by commit in the repository graph - TODO 593
                TestPackageLibrary
                # redis-cli --pipe end to end - TODO 589
                TestRedisPipe
                # a native call requiring a module inside call() - TODO 567
                TestAotRequire
                # an overdue key is gone before the sweep takes it - TODO 980
                TestOverdueKeys
                PROPERTIES LABELS short)

        # Memory stability phase 6: the exact accounting, result and cleanup
        # checks, run on each change with `ctest -L memory` - TODO 1107. These
        # assert exact counts and results only. Ranges that depend on the host
        # live in test/memory_baseline.py. The label is appended, so a test
        # keeps "short" too. The barch_env fixture pulls in the venv install
        # tests, which need the network. Add `-FA barch_env` to skip them when
        # the venv is current.
        foreach (_barch_memory_test
                TestMemoryPeak TestScratchContainers TestRespInfoMemory
                TestMemClients TestWorkingSet TestReplyFraming TestWriteReserve
                TestMemoryRounds TestSaveMapping
                TestReplyKeep TestMemoryCompareSelf TestStorageWork TestHeapFail
                TestWakeFail)
            if (TEST ${_barch_memory_test})
                set_property(TEST ${_barch_memory_test} APPEND PROPERTY LABELS memory)
            endif ()
        endforeach ()

    endif ()
endif ()

# NuRaft and libgossip doing what docs/CLUSTERING.md leans on - TODO 609. It
# uses BARCH_TEST_PORT and the five ports after it.
if (BARCH_CLUSTER AND TEST_OD)
    add_executable(clusterspiketest test/clusterspiketest.cpp
            ${nuraft_SOURCE_DIR}/examples/in_memory_log_store.cxx)
    target_include_directories(clusterspiketest SYSTEM PRIVATE ${nuraft_SOURCE_DIR}/examples)
    set_source_files_properties(${nuraft_SOURCE_DIR}/examples/in_memory_log_store.cxx
            PROPERTIES COMPILE_OPTIONS -w)
    target_link_libraries(clusterspiketest PRIVATE barch_nuraft barch_gossip)
    add_test(NAME TestClusterSpike
            COMMAND ${SANITIZER_RUN} $<TARGET_FILE:clusterspiketest>
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSpike PROPERTIES LABELS "short;cluster")
    if (TARGET barch)
        add_dependencies(barch clusterspiketest)
    endif ()

    # a Raft group's log, term, vote and configuration in one file - TODO 610
    add_executable(groupstoretest test/groupstoretest.cpp src/cluster/group_store.cpp
            src/aof_record.cpp src/logger.cpp src/lzr_log.cpp)
    target_include_directories(groupstoretest PRIVATE src)
    target_link_libraries(groupstoretest PRIVATE barch_nuraft fmt::fmt)
    add_test(NAME TestGroupStore
            COMMAND ${SANITIZER_RUN} $<TARGET_FILE:groupstoretest>
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestGroupStore PROPERTIES LABELS "short;cluster")
    if (TARGET barch)
        add_dependencies(barch groupstoretest)
    endif ()

    # three Raft groups over that file, stopped and started again - TODO 610
    add_executable(raftgrouptest test/raftgrouptest.cpp src/cluster/raft_group.cpp src/cluster/raft_auth.cpp
            src/cluster/group_store.cpp src/aof_record.cpp src/logger.cpp src/lzr_log.cpp)
    target_include_directories(raftgrouptest PRIVATE src)
    target_link_libraries(raftgrouptest PRIVATE barch_nuraft fmt::fmt)
    add_test(NAME TestRaftGroup
            COMMAND ${SANITIZER_RUN} $<TARGET_FILE:raftgrouptest>
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestRaftGroup PROPERTIES LABELS "short;cluster")
    if (TARGET barch)
        add_dependencies(barch raftgrouptest)
    endif ()

    # three barchd in a cluster, and a replicated space's leader killed under
    # writes: nothing acknowledged is lost, and the members agree - TODO 610
    add_test(NAME TestCluster
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestCluster PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # snapshots, a follower catching up from one, a restart from one, and a
    # fourth node joining under writes - TODO 611
    add_test(NAME TestClusterJoin
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterjointest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterJoin PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # three spaces led by different nodes, one killed under writes to all of them,
    # and a member with another page layout copying key by key - TODO 612
    add_test(NAME TestClusterMany
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustermanytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterMany PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # redirects with epochs, routes, follower reads that see their own writes, a
    # follower with no leader, and a paused leader past its lease - TODO 613
    add_test(NAME TestClusterRoute
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterroutetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterRoute PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a leader stopped with its followers' answers on the way doesn't read past the
    # new leader's write: the lease counts from when it sent - TODO 782, 813, 815
    add_test(NAME TestClusterLease
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterleasetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLease PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")
    # a write whose commit comes back unknown is taken back before a waiting read
    # can see it - TODO 1066
    add_test(NAME TestClusterUnknownRead
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterunknownreadtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterUnknownRead PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a follower NuRaft calls isolated (N22) stays up and catches up - TODO 814
    add_test(NAME TestClusterIsolation
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterisolationtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterIsolation PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a leader read the lease can't cover, on a slow disk under writes, waits for a
    # round of answers (a read index) instead of answering TRYAGAIN - TODO 785
    add_test(NAME TestClusterReadIndex
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterreadindextest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterReadIndex PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # INIT and JOIN can be sent again after the cluster group couldn't start -
    # TODO 786
    add_test(NAME TestClusterJoinRetry
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterjoinretrytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterJoinRetry PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a group's stop waits for the appends already in NuRaft - TODO 787
    add_test(NAME TestClusterStopAppend
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterstopappendtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterStopAppend PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a repository set up through a cluster's configuration polls at its interval,
    # not once a minute - TODO 788
    add_test(NAME TestClusterSyncWake
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersyncwaketest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSyncWake PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # locks with fencing tokens: grants, expiry, contention, and a killed leader -
    # TODO 614
    add_test(NAME TestClusterLock
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterlocktest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLock PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a space split over three groups: per-key reads and redirects, whole-space
    # reads, and a node killed under writes - TODO 615
    add_test(NAME TestClusterSplit
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplit PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # each hash, list, ordered-set and string read in a split space, on every node:
    # answered by the key's group's leader and NOTLEADER elsewhere, missing keys and
    # wrong types included - TODO 796
    add_test(NAME TestClusterSplitReads
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitreadstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitReads PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a group split twice while clients write, then a node restarted - TODO 616
    add_test(NAME TestClusterSplitLive
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitlivetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitLive PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a split's hand-off held, then crashed, at the test point handoff_applied - TODO 1145, 1147
    add_test(NAME TestClusterSplitHeld
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitheldtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitHeld PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a node killed at each named place in its Raft code, and what it comes back with - TODO 1152
    add_test(NAME TestClusterCrash
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustercrashtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterCrash PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # rebuild failure, snapshot across split, split digest, range-walk tx - TODO 1159-1164
    add_test(NAME TestClusterAudit
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusteraudittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterAudit PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # cluster logical_copy on a split range-sharded Raft space - TODO 1185, 1189
    add_test(NAME TestClusterRangeLogicalCopy
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterrangecopytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterRangeLogicalCopy PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # endianness checks on binary RPC, RETRIEVE, Raft learner join, and Raft messaging - TODO 1274
    add_test(NAME TestEndianAudit
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/endianaudittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestEndianAudit PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # Raft plain writes vs pending transaction intents and Raft tx_gate exclusions - TODO 1200, 1208
    add_test(NAME TestClusterTxAudit
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxaudittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxAudit PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the live split's write fence, and SPLIT again after an unknown answer - TODO 617
    add_test(NAME TestClusterSplitFence
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitfencetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitFence PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the cluster's shared secret: no secret, a wrong one, and where it shows - TODO 620
    add_test(NAME TestClusterSecurity
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersecuritytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSecurity PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # single-key writes commit with the shard latch let go - TODO 632
    add_test(NAME TestClusterNarrow
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusternarrowtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterNarrow PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the shard count the cluster gives a replicated space - TODO 631
    add_test(NAME TestClusterShards
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustershardstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterShards PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a group keeps its leader when a member is down or busy copying - TODO 628
    add_test(NAME TestClusterLiveness
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterlivenesstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLiveness PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member copying a snapshot outlives the snapshot's source - TODO 627
    add_test(NAME TestClusterSnapshotSource
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersnapshotsourcetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSnapshotSource PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member stopped while it copies a snapshot starts no second copy - TODO 638
    add_test(NAME TestClusterStopCopy
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterstopcopytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterStopCopy PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the leader keeps the log a member copying a snapshot will need - TODO 636
    add_test(NAME TestClusterLogHold
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterlogholdtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLogHold PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a leader keeps leading while its followers' disks are slow - TODO 641
    add_test(NAME TestClusterSlowDisk
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterslowdisktest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSlowDisk PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a cluster group on slow disks keeps up with heartbeats, and its nodes stop - TODO 642
    add_test(NAME TestClusterSlowHeartbeat
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterslowheartbeattest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSlowHeartbeat PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # every write command is replicated or refused in a Raft space - TODO 663
    add_test(NAME TestClusterWrites
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterwritestest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterWrites PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # in-place writes to an existing key are replicated - TODO 662
    add_test(NAME TestClusterIncr
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterincrtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterIncr PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the bulk loads in a replicated space - TODO 681
    add_test(NAME TestClusterBulk
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterbulktest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterBulk PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a queue on a replicated space: its messages in the space's log - TODO 682
    add_test(NAME TestClusterQueue
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterqueuetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterQueue PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # FUNCTIONS in a cluster: each sync writes the spaces this node leads - TODO 683
    add_test(NAME TestClusterFunctionSync
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersynctest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterFunctionSync PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a primary's PUBLISH stream into a replicated space, through its leader - TODO 684
    add_test(NAME TestClusterReplApply
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterreplapplytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterReplApply PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a foreign source on a replicated space: the fake source and misses logged - TODO 685
    add_test(NAME TestClusterForeign
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterforeigntest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterForeign PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # HTTP on a replicated space: a follower sends what writes to the leader - TODO 687
    add_test(NAME TestClusterHttp
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterhttptest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterHttp PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # websocket routes on a replicated space: writes from the log, 1013 on a follower - TODO 902
    add_test(NAME TestClusterWebsocket
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterwebsockettest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterWebsocket PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # users in a cluster are the cluster's, changed through its log - TODO 676
    add_test(NAME TestClusterUsers
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterusertest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterUsers PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a client's stored function named like the old seed word stays a function - TODO 946
    add_test(NAME TestAuthSeed
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/authseedtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestAuthSeed PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a batch across the groups of a split space lands whole - TODO 666
    add_test(NAME TestClusterXBatch
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterxbatchtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterXBatch PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a logged command in a split space lands as one batch across its groups - TODO 689
    add_test(NAME TestClusterSplitLog
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitlogtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitLog PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # whole-space commands in a split space, group by group - TODO 690
    add_test(NAME TestClusterSplitWhole
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitwholetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitWhole PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a split space's record read halfway by a slow member - TODO 735
    add_test(NAME TestClusterSplitRecord
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersplitrecordtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSplitRecord PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a multi-field write is one log entry, read whole on a follower - TODO 738
    add_test(NAME TestClusterWholeWrite
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterwholewritetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterWholeWrite PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a key by key copy holds whole runs from the log - TODO 674
    add_test(NAME TestClusterLogicalCopy
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterlogicalcopytest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLogicalCopy PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member back from a rebuild catches up - TODO 691
    add_test(NAME TestClusterCatchUp
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustercatchuptest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterCatchUp PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # waiting, pushing and deadlock - TODO 696
    add_test(NAME TestClusterTxWait
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxwaittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxWait PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # reads in a transaction, and conflicts - TODO 695
    add_test(NAME TestClusterTxRead
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxreadtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxRead PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # transactions over a space split into two groups - TODO 694
    add_test(NAME TestClusterTxSplit
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxsplittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxSplit PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # RANGE, COUNT, KEYS and SCAN in a transaction in a Raft space - TODO 701
    add_test(NAME TestClusterTxWalk
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxwalktest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxWalk PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a forwarded commit whose answer is lost answers UNKNOWN, not a refusal - TODO 789
    add_test(NAME TestClusterTxLost
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxlosttest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxLost PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a write forwarded to another group's leader whose answer is lost says UNKNOWN - TODO 790
    add_test(NAME TestClusterForwardLost
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterforwardlosttest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterForwardLost PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # CLUSTER JOIN waits out a promotion that hasn't committed yet - TODO 797
    add_test(NAME TestClusterJoinPending
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterjoinpendingtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterJoinPending PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member killed and started again opens its space with the cluster's shard
    # count, though a client reads the space first - TODO 791
    add_test(NAME TestClusterRestartShards
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterrestartshardstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterRestartShards PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member that was down when a space was replicated opens it with the
    # cluster's shard count when it comes back - TODO 792
    add_test(NAME TestClusterLateJoin
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterlatejointest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLateJoin PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a down member doesn't keep the others out of a new group - TODO 793
    add_test(NAME TestClusterAddPastDown
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusteraddpastdowntest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterAddPastDown PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a node that leads a space's group can be removed from the cluster - TODO 1158
    add_test(NAME TestClusterRemoveLeader
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterremoveleadertest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterRemoveLeader PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the cluster's tick keeps going while the cluster group's syncs are slow - TODO 795
    add_test(NAME TestClusterTickStall
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertickstalltest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTickStall PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a SAVE of the cluster space and a heartbeat batch don't deadlock - TODO 795
    add_test(NAME TestClusterSaveBatch
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersavebatchtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSaveBatch PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # GRAPH in a transaction in a Raft space, on the leader and a follower - TODO 751
    add_test(NAME TestClusterTxGraph
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxgraphtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTxGraph PROPERTIES LABELS "cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # transactions in one group, writes only - TODO 693
    add_test(NAME TestClusterTx
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertxtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTx PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # FLUSHALL and CLEARALL clear a replicated space through its group - TODO 680
    add_test(NAME TestClusterFlushAll
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterflushalltest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterFlushAll PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a transaction in a replicated space: every member marks and goes back - TODO 677
    add_test(NAME TestClusterTransactions
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertransactiontest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTransactions PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # an install's side effects happen on every member, and a run is the same run - TODO 667
    add_test(NAME TestClusterSideEffects
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustersideeffectstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterSideEffects PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a stored function that writes runs from the log on every member - TODO 673
    add_test(NAME TestClusterLogFunctions
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterlogfunctiontest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterLogFunctions PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")
    # the same for a WASM function: the cap, the clock and the refusals - TODO 823
    if (BARCH_HAS_WASM)
        add_test(NAME TestClusterWasmLog
                COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterwasmlogtest.py
                WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(TestClusterWasmLog PROPERTIES LABELS "short;cluster"
                ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")
    endif ()

    # barch.time() and barch.uuid() are the same on every member - TODO 763
    add_test(NAME TestClusterTime
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertimetest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTime PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a stored function says whether it writes, and is routed by it - TODO 672
    add_test(NAME TestClusterFunctions
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterfunctionstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterFunctions PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # an index in a replicated space is on every member, through a snapshot too - TODO 669
    add_test(NAME TestClusterIndex
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterindextest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterIndex PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a file write cut by a leader change is in whole or not at all - TODO 665
    add_test(NAME TestClusterBatchCut
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterbatchcuttest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterBatchCut PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a read in space:CMD form follows the cluster's read rules - TODO 660
    add_test(NAME TestClusterPrefixRead
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterprefixreadtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterPrefixRead PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # writes waiting on Raft don't hold up the other clients on their thread - TODO 626
    add_test(NAME TestClusterWait
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterwaittest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterWait PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member rebuilding its copy refuses writes the whole time - TODO 621
    add_test(NAME TestClusterRebuild
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterrebuildtest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterRebuild PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # a member's digest names no applied index while it rebuilds - TODO 1064
    add_test(NAME TestClusterRebuildDigest
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clusterrebuilddigesttest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterRebuildDigest PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")

    # the Raft ports over TLS, through a leader killed under writes - TODO 620
    add_test(NAME TestClusterTls
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/clustertlstest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestClusterTls PROPERTIES LABELS "short;cluster"
            ENVIRONMENT "BARCHD=${CMAKE_BINARY_DIR}/barchd")
endif ()

# --- one directory and one port block per test -------------------------------
#
# ctest -j needs both. Every test used to run in the build directory and write
# its shards there - 3535 .dat files in one place - and 34 of them had a port
# literal, eighteen of those the same 14000. Two at once fought over both.
#
# The directory half is not here: a python test calls scale.workdir() and moves
# into <build>/t/<testname> itself, so it is isolated however it was started -
# through ctest or by hand. Doing it from here would only have isolated the
# tests ctest launches. See TODO 209.
#
# What is left is the port, which the test cannot pick for itself without
# knowing about the others. Tests read it with scale.port(), which falls back to
# the old literal when BARCH_TEST_PORT is unset, so running one by hand is
# unchanged. See TODO 207.
#
# Ports go up in twenties because a few tests need more than one - fetchluautest
# binds a web server and a crow port beside its own.
# Phase 4 & 5 tests from TEST-PLAN.md, wired into push CI - TODO 1080.
if (TEST_OD AND NOT WIN32)
    add_test(NAME TestNemesisSelftest
            COMMAND python3 ${CMAKE_SOURCE_DIR}/soak_testing/lib/nemesis_selftest.py
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestNemesisSelftest PROPERTIES LABELS "short")

    add_test(NAME TestTornWriteFuzz
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/torn_write_fuzz.py
                    --barchd ${CMAKE_BINARY_DIR}/barchd --trials 10 --seed 1078
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestTornWriteFuzz PROPERTIES LABELS "short")

    add_test(NAME TestValkeyDiffFuzz
            COMMAND ${PYTHON3_EXEC} ${TEST_SOURCE_PATH}/valkey_diff_fuzz.py
                    --barchd ${CMAKE_BINARY_DIR}/barchd
                    --valkey ${CMAKE_SOURCE_DIR}/test/${TEST_BUILD_DIR}/_deps/valkey-src/src/valkey-server
                    --ops 1000 --seed 1078
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestValkeyDiffFuzz PROPERTIES LABELS "short")

    add_test(NAME TestTxElle
            COMMAND ${PYTHON3_EXEC} ${CMAKE_SOURCE_DIR}/soak_testing/tx_elle.py
                    --barchd ${CMAKE_BINARY_DIR}/barchd --mode both
                    --workers 6 --txns 50 --keys 5 --seed 1077
            WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(TestTxElle PROPERTIES LABELS "short")
endif ()

if (BUILD_TESTING OR TEST_OD)
    get_property(_barch_tests DIRECTORY PROPERTY TESTS)
    # These four build the venv every other test runs in, and TestClean sweeps
    # the directories, so they belong in the build directory and own no port.
    set(_barch_shared_dir_tests
            TestClean TestInstallVENV TestInstallRedisPy TestInstallRequestsPy TestBarchInstallPy)
    # The short list is the one that cannot run beside anything, so it is the one
    # kept here. Everything else takes its port from BARCH_TEST_PORT and its
    # directory from scale.workdir(), which is all it needs to run in parallel.
    #
    #   - the lua and C++ tests under TestStarter bind their ports from lua and
    #     have no way to read the environment yet
    #   - TestBarchList and TestBarchSimpleClusterRPC share TEST_BUILD_PATH, where
    #     the valkey they start lives. routetest.py used to be here for a second
    #     reason as well - a port written into the lua as well as the python, so
    #     neither side could move alone - and that is fixed: the lua takes the
    #     port from ARGV now and all three come from scale.port(). The shared
    #     directory is what keeps it on this list. See TODO 295.
    #
    # See TODO 208.
    set(_barch_serial_tests
            TestIntegers TestDoubles BicycleTest TestAbc Test123 TestRandom
            TestBounds TestKeys LargeKeys Test1111111 TestMSG TestIntArithmetic
            TestComposites TestZRank TestBenchy TestHashBenchy
            TestDebuggableServerLock TestGlobDifferential
            TestBarchList TestBarchSimpleClusterRPC TestBarchPull TestBarchPullSource)
    set(_barch_port 20000)
    # TestClean deletes t/*/*.dat and the install tests build the venv, so with -j
    # they cannot simply run beside everything else - TestClean wiping a directory
    # underneath a running test is what five of them failed on the first time this
    # was tried. As a ctest fixture they are ordered before anything that needs
    # them instead. The chain between them is explicit because -j does not keep
    # definition order: the venv has to exist before pip runs in it.
    # The install tests exist only when Python is found - TODO 983.
    if (TEST TestBarchInstallPy)
        set_tests_properties(TestInstallRedisPy PROPERTIES DEPENDS TestInstallVENV)
        set_tests_properties(TestInstallRequestsPy PROPERTIES DEPENDS TestInstallRedisPy)
        set_tests_properties(TestBarchInstallPy PROPERTIES DEPENDS TestInstallRequestsPy)
    endif ()
    foreach (_s IN LISTS _barch_shared_dir_tests)
        if (TEST ${_s})
            set_tests_properties(${_s} PROPERTIES FIXTURES_SETUP barch_env)
        endif ()
    endforeach ()

    foreach (_t IN LISTS _barch_tests)
        list(FIND _barch_shared_dir_tests ${_t} _shared)
        if (_shared EQUAL -1)
            # a test that chose its own directory keeps it - TestBarchList and
            # TestBarchSimpleClusterRPC run in TEST_BUILD_PATH because that is
            # where the valkey they start lives. They share it, so they get a
            # resource lock instead of a directory and ctest will not run them
            # at the same time.
            get_test_property(${_t} WORKING_DIRECTORY _existing_dir)
            if (NOT _existing_dir STREQUAL "NOTFOUND" AND NOT _existing_dir STREQUAL "${CMAKE_BINARY_DIR}")
                set_tests_properties(${_t} PROPERTIES RESOURCE_LOCK shared_test_build_dir)
            endif ()
            # append, do not replace: TestRespClientLocalRESP3 and
            # TestGlobPerformanceJson already carry an ENVIRONMENT
            get_test_property(${_t} ENVIRONMENT _existing_env)
            if (_existing_env STREQUAL "NOTFOUND")
                set(_env "BARCH_TEST_PORT=${_barch_port}" "BARCH_TEST_NAME=${_t}")
            else ()
                set(_env ${_existing_env} "BARCH_TEST_PORT=${_barch_port}" "BARCH_TEST_NAME=${_t}")
            endif ()
            set_tests_properties(${_t} PROPERTIES
                    ENVIRONMENT "${_env}"
                    # a hung test should fail, not hold the run open for the
                    # 1500s ctest allows by default
                    TIMEOUT 600)
            # append: TestMemoryCompare also requires memory_rounds - TODO 1113
            set_property(TEST ${_t} APPEND PROPERTY FIXTURES_REQUIRED barch_env)
            list(FIND _barch_serial_tests ${_t} _serial)
            if (NOT _serial EQUAL -1)
                set_tests_properties(${_t} PROPERTIES RESOURCE_LOCK legacy_ports)
            endif ()
            math(EXPR _barch_port "${_barch_port} + 20")
        endif ()
    endforeach ()
endif ()

# Coverage-guided fuzz targets - TODO 1075 (TEST-PLAN.md Phase 2).
# With Clang, each target links libFuzzer (-fsanitize=fuzzer) on top of whatever
# SANITIZE is set (typically address,undefined). With GCC, it links a standalone
# corpus/mutation runner (test/fuzz/fuzz_standalone_main.cpp).
if (FUZZ)
    function(_barch_add_fuzz_target name)
        if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            add_executable(${name} ${ARGN})
            target_compile_options(${name} PRIVATE -fsanitize=fuzzer)
            target_link_options(${name} PRIVATE -fsanitize=fuzzer)
        else ()
            add_executable(${name} test/fuzz/fuzz_standalone_main.cpp ${ARGN})
        endif ()
        target_include_directories(${name} PRIVATE src)
    endfunction()

    _barch_add_fuzz_target(fuzz_resp_request
            test/fuzz/fuzz_resp_request.cpp
            src/rpc/redis_parser.cpp
            src/sastam.cpp
            src/statistics.cpp
            src/logger.cpp
            src/lzr_log.cpp)
    target_link_libraries(fuzz_resp_request PRIVATE fmt::fmt)

    _barch_add_fuzz_target(fuzz_resp_reply
            test/fuzz/fuzz_resp_reply.cpp
            src/resp_reply.cpp
            src/sastam.cpp
            src/logger.cpp
            src/lzr_log.cpp)
    target_link_libraries(fuzz_resp_reply PRIVATE fmt::fmt)

    _barch_add_fuzz_target(fuzz_aof_record
            test/fuzz/fuzz_aof_record.cpp
            src/aof_record.cpp)

    _barch_add_fuzz_target(fuzz_glob
            test/fuzz/fuzz_glob.cpp
            src/glob.cpp)

    _barch_add_fuzz_target(fuzz_queue_file
            test/fuzz/fuzz_queue_file.cpp
            src/queue_file.cpp)

    _barch_add_fuzz_target(fuzz_tx_locks
            test/fuzz/fuzz_tx_locks.cpp
            src/tx_locks.cpp)
    find_package(Threads REQUIRED)
    target_link_libraries(fuzz_tx_locks PRIVATE Threads::Threads)

    _barch_add_fuzz_target(fuzz_art_oracle
            test/fuzz/fuzz_art_oracle.cpp
            src/art/art.cpp
            src/art/node_impl.cpp
            src/glob.cpp
            src/logical_allocator.cpp
            src/page_modifications.cpp
            src/simd.cpp
            src/sastam.cpp
            src/statistics.cpp
            src/logger.cpp
            src/lzr_log.cpp)
    target_link_libraries(fuzz_art_oracle PRIVATE fmt::fmt Threads::Threads ${OPENSSL_LIBRARIES})

    set(_barch_fuzz_targets fuzz_resp_request fuzz_resp_reply fuzz_aof_record fuzz_glob
            fuzz_queue_file fuzz_tx_locks fuzz_art_oracle)

    # a library the targets below drive, built so libFuzzer sees its branches too
    function(_barch_fuzz_cover)
        if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            foreach (_lib IN LISTS ARGN)
                target_compile_options(${_lib} PRIVATE
                        $<$<COMPILE_LANGUAGE:C,CXX>:-fsanitize=fuzzer-no-link>)
            endforeach ()
        endif ()
    endfunction()

    # The cluster's inputs - TODO 1153. Bytes on a group's port, a group's file, and
    # what a control entry, a batch or a transaction holds
    if (BARCH_CLUSTER)
        _barch_fuzz_cover(barch_nuraft)
        set(_raft_store src/cluster/group_store.cpp src/aof_record.cpp src/logger.cpp src/lzr_log.cpp)

        _barch_add_fuzz_target(fuzz_raft_message
                test/fuzz/fuzz_raft_message.cpp
                src/cluster/raft_group.cpp
                src/cluster/raft_auth.cpp
                ${_raft_store})
        target_link_libraries(fuzz_raft_message PRIVATE barch_nuraft fmt::fmt)
        # NuRaft reads a message's type into an enum before it checks it, and its
        # headers do that here too
        if (CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            target_compile_options(barch_nuraft PRIVATE -fno-sanitize=enum)
            target_compile_options(fuzz_raft_message PRIVATE -fno-sanitize=enum)
        endif ()

        _barch_add_fuzz_target(fuzz_group_file
                test/fuzz/fuzz_group_file.cpp
                ${_raft_store})
        target_link_libraries(fuzz_group_file PRIVATE barch_nuraft fmt::fmt)

        _barch_add_fuzz_target(fuzz_raft_entry
                test/fuzz/fuzz_raft_entry.cpp
                src/cluster/entry_words.cpp
                src/tx_words.cpp
                src/sastam.cpp
                src/logger.cpp
                src/lzr_log.cpp)
        target_link_libraries(fuzz_raft_entry PRIVATE fmt::fmt)

        list(APPEND _barch_fuzz_targets fuzz_raft_message fuzz_group_file fuzz_raft_entry)
    endif ()

    # A stored function as SETF gets it - TODO 1153: its header or barch section, its
    # Luau source, and a WASM module
    if (BARCH_HAS_LUAU)
        _barch_add_fuzz_target(fuzz_function_meta
                test/fuzz/fuzz_function_meta.cpp
                src/foreign/function_meta.cpp
                src/sastam.cpp
                src/logger.cpp
                src/lzr_log.cpp)
        target_link_libraries(fuzz_function_meta PRIVATE simdjson_amalg fmt::fmt)

        _barch_fuzz_cover(Luau.VM Luau.Compiler Luau.Ast)
        _barch_add_fuzz_target(fuzz_luau_source test/fuzz/fuzz_luau_source.cpp)
        target_link_libraries(fuzz_luau_source PRIVATE Luau.Compiler Luau.VM)

        list(APPEND _barch_fuzz_targets fuzz_function_meta fuzz_luau_source)
    endif ()
    if (BARCH_HAS_WASM)
        _barch_fuzz_cover(barch_wamr)
        _barch_add_fuzz_target(fuzz_wasm_module
                test/fuzz/fuzz_wasm_module.cpp
                src/foreign/function_meta.cpp
                src/foreign/wasm_memory.cpp
                src/statistics.cpp
                src/sastam.cpp
                src/logger.cpp
                src/lzr_log.cpp)
        target_link_libraries(fuzz_wasm_module PRIVATE barch_wamr simdjson_amalg fmt::fmt)
        list(APPEND _barch_fuzz_targets fuzz_wasm_module)
    endif ()

    add_custom_target(fuzz_targets DEPENDS ${_barch_fuzz_targets})
endif ()

# A test that can't run here exits 77, and ctest shows it as skipped. It
# used to exit 0 and count a pass, which hid five tests that never found
# barchd - TODO 1136. This stays last so it reaches every test above.
get_property(barch_all_tests DIRECTORY PROPERTY TESTS)
if (barch_all_tests)
    set_tests_properties(${barch_all_tests} PROPERTIES SKIP_RETURN_CODE 77)
endif ()
