//
// Created by teejip on 8/1/26
//
// Carved out of barch.cpp, which now holds only the module entry points.
//

#include "config_api.h"
#include <ranges>
#include <cctype>
#include <cstring>
#include <cmath>
#include <shared_mutex>

#include "barch_apis.h"
#include "caller.h"
#include "vk_caller.h"
#include "module.h"
#include "conversion.h"
#include "version.h"
#include "glob.h"
#include "keys.h"
#include "art/art.h"
#include "art/iterator.h"
#include "configuration.h"
#include "keyspec.h"
#include "ioutil.h"
#include "sharded_store.h"
#include "spaces_spec.h"
#include "keyspace_locks.h"
#include "dictionary_compressor.h"
#include "statistics.h"
#include "swig_api.h"
#include "thread_pool.h"
#include "auth_api.h"
#include "rpc/server.h"
#include "rpc/restarter.h"
#include "rpc/redis_parser.h"

extern "C" {
#include "../external/include/valkeymodule.h"
}

extern "C" {

int CONFIG(caller& call, const arg_t& argv) {
    if (argv.size() < 2)
        return call.wrong_arity();
    auto s = argv[1];
    auto keyword_is = [&s](const char* lower, const char* upper) {
        return strncmp(lower, s.chars(), s.size) == 0 || strncmp(upper, s.chars(), s.size) == 0;
    };
    if (keyword_is("set", "SET")) {
        if (argv.size() != 4)
            return call.wrong_arity();
        /*
         * `to_string()`, not `chars()`.
         *
         * An argument is a view into the read buffer with a length. The RESP
         * parser happens to write a NUL over the CR after each one, which is why
         * reading the pointer as a C string worked, and this was the only place
         * in the command surface that relied on it. Measured before changing it:
         * 7,200 pipelined and concurrent `CONFIG SET`s, and the C string never
         * once differed from the length view - so this is not a bug being fixed,
         * it is a dependence on somebody else's side effect being removed. See
         * TODO 326, where it was suspected and cleared.
         */
        std::string name = argv[2].to_string(), why;
        /*
         * What the server was actually asked to set, on demand - TODO 326.
         *
         * `CONFIG SET` refusing everything in one process, with `CONFIG GET`
         * still answering, cost an evening because there was no way to see what
         * had arrived. One `getenv` on a command nobody calls in a loop is a
         * cheap thing to keep for the next time.
         */
        if (getenv("BARCH_TRACE_CONFIG")) {
            fprintf(stderr, "CFGSET name[%zu]='%s' value[%zu]='%s'\n",
                    (size_t) argv[2].size, name.c_str(),
                    (size_t) argv[3].size,
                    barch::is_secret_setting(name) ? "(a secret)" : argv[3].to_string().c_str());
        }
        // a setting barch reports but cannot change says so, rather than failing with
        // the same message as a value it could not parse
        if (barch::is_read_only_configuration(name, why)) {
            std::string msg = "cannot set '" + name + "': " + why;
            return call.push_error(msg.c_str());
        }
        (void)barch::take_configuration_refusal();   // none left from an earlier set
        int r = barch::set_configuration_value(name, argv[3].to_string());
        if (getenv("BARCH_TRACE_CONFIG"))
            fprintf(stderr, "CFGSET '%s' returned %d\n", name.c_str(), r);
        if (r == 0) {
            return call.push_simple("OK");
        }
        if (auto why = barch::take_configuration_refusal(); !why.empty()) {
            std::string msg = "cannot set '" + name + "': " + why;
            return call.push_error(msg.c_str());
        }
        return call.push_error("could not set configuration value");
    }
    if (keyword_is("get", "GET")) {
        // CONFIG GET <pattern> [<pattern> ...], as redis has it: each argument is a
        // glob, and the reply is a map of every variable that matches any of them. The
        // values are written in the form CONFIG SET takes back, so a client can read a
        // variable, change it and put it back without knowing its type.
        if (argv.size() < 3)
            return call.wrong_arity();
        std::string value;
        call.start_map();
        size_t matched = 0;
        // both barch's own names and the redis names it answers to, so a client that
        // asks for maxmemory and one that asks for max_memory_bytes are both served,
        // and CONFIG GET * shows the pair
        auto emit_matching = [&](const std::vector<std::string>& names) {
            for (const auto& name : names) {
                bool wanted = false;
                for (unsigned at = 2; at < argv.size() && !wanted; ++at) {
                    wanted = (1 == glob::stringmatchlen(argv[at], name, 1));
                }
                if (!wanted) continue;
                if (!barch::get_configuration_value(name, value)) continue;
                call.push_string(name);
                call.push_string(value);
                ++matched;
            }
        };
        emit_matching(barch::configuration_names());
        emit_matching(barch::redis_configuration_names());
        call.end_map();
        return call.ok();
    }
    if (keyword_is("resetstat", "RESETSTAT")) {
        if (argv.size() != 2)
            return call.wrong_arity();
        // the counters that count events, and the per command call counts INFO reports
        // as commandstats. Gauges are left alone - see statistics::reset_statistics
        statistics::reset_statistics();
        barch::work::request_over.store(0, std::memory_order_relaxed);
        barch::work::shared_over.store(0, std::memory_order_relaxed);
        for (auto& f : *functions_by_name()) {
            reset_command_stats(f.second);
        }
        return call.push_simple("OK");
    }
    if (keyword_is("rewrite", "REWRITE")) {
        if (argv.size() != 2)
            return call.wrong_arity();
        // barch has no configuration file of its own - it is configured through its
        // host server's file and CONFIG SET - so there is nothing to write back. This
        // is the same answer redis gives when it was started without one, which is
        // what a client that handles the error already expects
        return call.push_error("The server is running without a config file");
    }
    if (keyword_is("help", "HELP")) {
        call.start_array();
        call.push_simple("CONFIG <subcommand>");
        call.push_simple("GET <pattern> [<pattern> ...]");
        call.push_simple("    Return settings matching any glob pattern. Both barch's own");
        call.push_simple("    names and the redis names they answer to are matched.");
        call.push_simple("SET <parameter> <value>");
        call.push_simple("    Set a parameter. Redis names are resolved to the barch setting");
        call.push_simple("    they mean; ones barch reports but cannot change are refused.");
        call.push_simple("RESETSTAT");
        call.push_simple("    Reset the counters INFO reports. Gauges are left alone.");
        call.push_simple("REWRITE");
        call.push_simple("    Not supported: barch has no configuration file of its own.");
        call.push_simple("HELP");
        call.push_simple("    This text.");
        call.end_array();
        return call.ok();
    }
    return call.push_error("only the GET, SET, RESETSTAT, REWRITE and HELP keywords are supported");
}
/* B.CONFIG [SET|GET] <key> [<value>]
 *
 * Set the specified key to the specified value. */
int cmd_CONFIG(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, CONFIG);
}
int TRAIN(caller& call, const arg_t& argv) {
    std::string d;
    for (size_t i = 1; i < argv.size(); ++i) {
        d += argv[i].to_string();
        d += " ";
    }
    // trains the caller's space, not a single global model - TODO 300
    return call.push_ll(dictionary::train(call.kspace(), d));
}
/*
 * DICTIONARY GET | DICTIONARY SET <bytes> - the caller's space's zstd dictionary,
 * out and back in. See TODO 415. It's a key in the space now (TODO 527), so a
 * backup of the data carries it anyway; these stay for scripts written before.
 */
int DICTIONARY(caller& call, const arg_t& argv) {
    if (argv.size() < 2)
        return call.wrong_arity();
    std::string sub = argv[1].to_string();
    for (auto& c : sub) c = (char) toupper((unsigned char) c);
    auto space = call.kspace()->get_name();
    if (sub == "GET") {
        if (argv.size() != 2)
            return call.wrong_arity();
        dictionary_compressor::buffer_type d;
        if (!dictionary::get(space, d))
            return call.push_null();
        return call.push_bulk({d.data(), d.size()});
    }
    if (sub == "SET") {
        if (argv.size() != 3)
            return call.wrong_arity();
        std::string err;
        if (!dictionary::set(call.kspace(), argv[2], err))
            return call.push_error(err.c_str());
        return call.push_simple("OK");
    }
    return call.push_error("DICTIONARY GET|SET");
}
}

int add_config_api(ValkeyModuleCtx *ctx) {
    if (ValkeyModule_CreateCommand(ctx, NAME(CONFIG), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}

void register_config_api(function_map& r) {
    r["CONFIG"] = {::CONFIG,{"write","read","config"}};
    r["TRAIN"] = {::TRAIN,{"write"}};
    // not "data": a replica has its own dictionary, trained on its own, and
    // replicating SET would only be refused there
    r["DICTIONARY"] = {::DICTIONARY,{"read","write","config"}};
}
