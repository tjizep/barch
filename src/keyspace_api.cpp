//
// Created by teejip on 8/1/26
//
// Carved out of barch.cpp, which now holds only the module entry points.
//

#include "keyspace_api.h"
#include "drop_core.h"
#include "cluster_hooks.h"
#include "meta_keys.h"
#include <set>
#include <map>
#include <mutex>
#include "ids.h"
#include <algorithm>
#include <ranges>
#include <cctype>
#include <cstring>
#include <cmath>
#include <shared_mutex>
#include <vector>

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
#include "aof_log.h"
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

// TODO 1121: the switch moves no key, so only an empty space switches
static const char* ordered_refused = "ERR the key space holds keys; ordered switches only an empty one";
static const char* ordered_range_refused = "ERR range sharding needs ordered keys";

extern "C" {
#include "../external/include/valkeymodule.h"
}

extern "C" {

static size_t save(caller& call) {
    // the whole space, frozen when its sharding is stateful, then the change
    // log checkpoint - in sharded_store, because maintenance saves this way
    // too - TODO 462
    barch::sharded_store store(call.kspace());
    const size_t errors = store.save_space();
    save_auth();
    return errors;
}
/* B.KSPACE
    - Key space operators:
    - `KSPACE DEPENDS {depend[e|a]nt key space} ON {source key space name} [STATIC]`
      Let a key space depend on a list of one or more source key spaces (dependant missing keys are resolved in source)
      keys are added to the dependent and not propagated to the source
    - `KSPACE RELEASE {depend[e|a]nt key space} FROM {source key space name}`
     release a source from a dependent
    - `KSPACE DEPENDANTS {key space name}`
     list the dependants
    - `KSPACE DROP {key space name}`
         list the dependants
    - `KSPACE MERGE {depend[e|a]nt key space} [TO {source key space name}]`
      Merge a dependent named key space to its sources or any other random key space
    - `KSPACE OPTION [SET|GET] ORDERED [ON|OFF]` sets the current key space to ordered or unordered, option is saved in key space shards. Refused while the space holds keys
    - `KSPACE OPTION [SET|GET] LRU [ON|OFF|VOLATILE]` sets the current key space to evict lru
    - `KSPACE OPTION [SET|GET] RANDOM [ON|OFF|VOLATILE]` sets the current key space to evict randomly
    - `KSPACE OPTION GET FOREIGN|MISSING_TTL|FOREIGN_TIMEOUT|FOREIGN_QUERY_TIMEOUT|FOREIGN_INFLIGHT|FOREIGN_POOL_MAX_AGE` reports the foreign-source options read when the space was built. SET of those names is a syntax error.
    - `KSPACE OPTION GET FUNCTION_SLICE|FUNCTION_DEADLINE` reports what a stored function gets: the instructions it runs before yielding, and the wall clock bound on the whole call. Both answer the server setting unless the space overrides it.
    - `KSPACE EXIST {key space name} return `1` if space exists else `0`
 */
int KSPACE(caller& call, const arg_t& argv) {
    if (argv.size() < 2) {
        return call.wrong_arity();
    }

    art::kspace_spec parser(argv);
    if (parser.parse_options() != 0) {
        return argv.size() < 3 ? call.wrong_arity() : call.syntax_error();
    }
    if (parser.is_acl) {
        /*
         * `KSPACE ACL [KSNAME] SETUSER alice -read -write +function`
         *
         * The rights a user holds in one key space, as the differences from their
         * global ones. A space with no rule leaves them exactly as they are, so
         * nothing that works today changes. See TODO 135.
         */
        std::string space = parser.name.empty()
            ? call.kspace()->get_canonical_name() : parser.name;
        // the arguments from the verb onwards read as an ordinary ACL, so the same
        // parser handles them - it is the same vocabulary and should stay so
        arg_t tail;
        tail.push_back(art::value_type{"ACL"});
        for (size_t i = parser.acl_at; i < argv.size(); ++i) {
            tail.push_back(argv[i]);
        }
        art::acl_spec spec(tail);
        if (spec.parse_options() != 0) {
            return call.syntax_error();
        }
        if (spec.is_filter) {
            return call.push_error("ACL key patterns are not supported");
        }
        if (spec.is_secret) {
            // a secret belongs to the user, not to their rights in one space
            return call.push_error("a secret cannot be set per key space");
        }
        if (!barch::valid_username(spec.user)) {
            return call.push_error("ACL username cannot be empty or contain ':'");
        }
        if (spec.get) {
            auto all = barch::read_space_overrides(spec.user);
            auto it = all.find(space);
            call.start_array();
            if (it != all.end()) {
                for (const auto& c : it->second) {
                    call.push_values({"$" + c.first, c.second ? "true" : "false"});
                }
            }
            return call.end_array();
        }
        if (!spec.del) {
            auto& valid = get_category_map();
            for (const auto& c : spec.cat) {
                if (c.first != "all" && !valid.count(c.first)) {
                    return call.push_error("ACL category not found");
                }
            }
        }
        /*
         * In a cluster the rules are the cluster's: the change goes in its log - TODO
         * 676. With the space spelled out, since the run is in the `cluster` space.
         */
        {
            std::vector<std::string> words{"KSPACE", "ACL", space};
            for (size_t i = parser.acl_at; i < argv.size(); ++i)
                words.push_back(argv[i].to_string());
            std::string err;
            if (barch::route_users_change(words, err))
                return err.empty() ? call.push_simple("OK") : call.push_error(err.c_str());
        }
        barch::write_space_overrides(spec.user, space, spec.del ? heap::string_map<bool>{} : spec.cat);
        return call.push_simple("OK");
    }
    if (parser.is_exist) {
        return call.push_bool(barch::keyspace_exists(parser.name));
    }
    if (parser.is_depends) {
        auto source = barch::get_keyspace(parser.source);
        auto dependent = barch::get_keyspace(parser.dependant);
        if (dependent->get_shard_count() != source->get_shard_count()) {
            return call.push_error("source and dependant shard counts do not match");
        }
        // a dependant's shard N reads its source's shard N, so the two have to put every
        // key in the same shard. Two range sharded spaces can: the dependant takes the
        // source's boundaries and the source keeps them while it has dependants (TODO
        // 716). A hash sharded space and a range sharded one can't - TODO 715
        if (source->is_range_sharded() != dependent->is_range_sharded()) {
            return call.push_error(
                "a range sharded space and a hash sharded one can't depend on each other:"
                " a dependant reads its source shard by shard, so both have to put a key in the same shard");
        }
        // canonical order, not the order they are named in - see keyspace_locks.h.
        // This and RELEASE below used to take the same pair in opposite orders
        ks_two held(source, ks_mode::shared, dependent, ks_mode::unique);
        dependent->depends(source);
        return call.push_simple("OK");
    }

    if (parser.is_dependants) {
        auto dependent = barch::get_keyspace(parser.dependant); // this will throw if parameter is wrong
        auto source = dependent->source();
        if (source) {
            return call.push_string(source->get_canonical_name());
        }
        return call.push_null();
    }

    if (parser.is_merge) {
        barch::key_space_ptr to, from;
        if (parser.is_merge_default) {
            // unify with the locked two-arg path so default merge holds locks and
            // rebalance - TODO 1187
            from = call.kspace();
            to = from->source();
            if (!to)
                return call.push_simple("OK");
        } else {
            to = barch::get_keyspace(parser.source);
            from = barch::get_keyspace(parser.dependant);
        }
        /*
         * A hash sharded target takes shard N into shard N, which only finds every key
         * again when the space merged from hashes the same way - TODO 718. A range
         * sharded target routes each key by its table instead (key_space::merge).
         */
        if (!to->is_range_sharded() &&
            (from->is_range_sharded() || from->get_shard_count() != to->get_shard_count())) {
            return call.push_error(
                "a hash sharded space only takes a merge from a hash sharded space with the same shard count:"
                " it merges shard by shard, and can't route a stored key the way a command does");
        }
        /*
         * A range sharded pair keeps the boundaries it shares until the merge is done,
         * and a range sharded target keeps the table it routes by - TODO 716, 718.
         * Hold and settle before detaching `depends`, so no shed already underway can
         * publish a new table before the locks are taken - TODO 1187.
         */
        struct holding {
            barch::key_space_ptr a, b;
            holding(barch::key_space_ptr a, barch::key_space_ptr b) : a(std::move(a)), b(std::move(b)) {
                this->a->hold_rebalance();
                this->b->hold_rebalance();
                if (this->a->is_range_sharded())
                    this->a->routes().settle();
                if (this->b->is_range_sharded())
                    this->b->routes().settle();
            }
            ~holding() {
                a->release_rebalance();
                b->release_rebalance();
            }
        } still(to, from);
        barch::key_space_ptr old = nullptr;
        if (to == from->source()) {
            old = to;
            from->depends(nullptr);
        }
        // hold `from` unique when re-attaching `depends(old)` so fit() never runs under
        // a shared lock - TODO 1187
        ks_two held(from, old ? ks_mode::unique : ks_mode::shared, to, ks_mode::unique);
        struct reattach {
            barch::key_space_ptr& from;
            barch::key_space_ptr& old;
            ~reattach() {
                if (old)
                    from->depends(old);
            }
        } restore{from, old};

        // COMPRESS was parsed and then dropped here - TODO 451
        merge_options opts;
        opts.set_compressed(parser.is_merge_compress);
        from->merge(to, opts);
        return call.push_simple("OK");
    }

    if (parser.is_release) {
        auto dependent = barch::get_keyspace(parser.dependant);
        auto source = dependent->source();
        if (!source || source->get_canonical_name() != parser.source) {
            if (!parser.source.empty())
                return call.push_error("Invalid source keyspace name");
        }
        ks_two held(dependent, ks_mode::unique, source, ks_mode::shared);
        dependent->depends(nullptr);
        return call.push_simple("OK");
    }
    if (parser.is_drop) {
        auto source = parser.source.empty() ? call.kspace() : barch::get_keyspace(parser.source);
        {
            ks_unique shl(source);
            source->depends(nullptr);
            barch::sharded_store dropped(source);
            const uint64_t opens = barch::note_drop(source->space_name());
            dropped.each_shard([opens](const barch::shard_ptr& shrd) {
                shrd->opt_drop_on_release = true;
                shrd->dropped_by_name = true;
                shrd->opens_at_drop = opens;
                // now, not at the last release: until then an open of the name loaded
                // the dropped keys back - TODO 945
                if (barch::drop_core::deletes_at_drop())
                    shrd->delete_files();
            });
        }
        // unload takes the shard locks again to fail foreign flights. holding
        // them here is EDEADLK on a mutex that is not recursive.
        source = nullptr;
        if (barch::unload_keyspace(parser.source))
            return call.push_simple("OK");
    }

    if (parser.is_option && parser.is_get) {
        auto spc = call.kspace();
        ks_shared ul(spc);
        if (parser.name == "ORDERED") {
            barch::shard_ptr ptr = spc->get((size_t) 0);
            call.push_bool(ptr->opt_ordered_keys);
            return 0;
        }
        if (parser.name == "HYBRID") {
            barch::shard_ptr ptr = spc->get((size_t) 0);
            call.push_bool(ptr->opt_hybrid_keys);
            return 0;
        }
        if (parser.name == "LRU") {
            barch::shard_ptr ptr = spc->get((size_t) 0);
            call.push_bool(ptr->opt_evict_all_keys_lru);
            return 0;
        }
        if (parser.name == "RANDOM") {
            barch::shard_ptr ptr = spc->get((size_t) 0);
            call.push_bool(ptr->opt_evict_all_keys_random);
            return 0;
        }
        if (parser.name == "FOREIGN") {
            return call.push_vt(art::value_type{spc->foreign_kind_name()});
        }
        if (parser.name == "MISSING_TTL") {
            return call.push_ll(static_cast<int64_t>(spc->missing_ttl));
        }
        if (parser.name == "FOREIGN_TIMEOUT") {
            return call.push_ll(static_cast<int64_t>(spc->waiter_timeout_ms()));
        }
        if (parser.name == "FOREIGN_QUERY_TIMEOUT") {
            return call.push_ll(static_cast<int64_t>(spc->foreign_query_timeout_ms));
        }
        if (parser.name == "FUNCTION_SLICE") {
            return call.push_ll(static_cast<int64_t>(spc->function_slice()));
        }
        if (parser.name == "FUNCTION_DEADLINE") {
            return call.push_ll(static_cast<int64_t>(spc->function_deadline()));
        }
        if (parser.name == "FOREIGN_INFLIGHT") {
            call.start_array();
            call.push_ll(0);
            call.push_ll(static_cast<int64_t>(spc->foreign_max_inflight));
            return call.end_array();
        }
        if (parser.name == "FOREIGN_POOL_MAX_AGE") {
            return call.push_ll(static_cast<int64_t>(spc->pool_max_age_ms()));
        }
        if (parser.name == "KEY_SPLIT") {
            return call.push_vt(art::value_type{spc->key_split});
        }
        return call.push_simple("OK");
    }

    if (parser.is_option && parser.is_set) {
        auto spc = call.kspace();
        barch::sharded_store store(spc);
        ks_unique ul(spc);
        if (parser.name == "ORDERED") {
            // refused while the space holds keys or is range sharded; ul holds every latch - TODO 1121, 1186
            const bool on = parser.value == "ON";
            if (!barch::set_space_ordered(spc, on, true))
                return call.push_error((!on && spc->is_range_sharded()) ? ordered_range_refused : ordered_refused);
            return call.push_simple("OK");
        }
        if (parser.name == "HYBRID") {
            bool on = parser.value == "ON";
            spc->opt_hybrid_keys = on;
            store.each_shard([on](const barch::shard_ptr& shrd) {
                shrd->opt_hybrid_keys = on;
                shrd->apply_hybrid_keys();
            });
            return call.push_simple("OK");
        }
        if (parser.name == "LRU") {
            bool on = parser.value == "ON";
            bool evict_volatile = parser.value == "VOLATILE";
            store.each_shard([on, evict_volatile](const barch::shard_ptr& shrd) {
                shrd->opt_evict_all_keys_lru = on;
                shrd->opt_evict_volatile_keys_lru = evict_volatile;
                shrd->apply_lru_options();
            });
            return call.push_simple("OK");
        }
        if (parser.name == "RANDOM") {
            bool on = parser.value == "ON";
            bool evict_volatile = parser.value == "VOLATILE";
            store.each_shard([on, evict_volatile](const barch::shard_ptr& shrd) {
                shrd->opt_evict_all_keys_random = on;
                shrd->opt_evict_volatile_keys_random = evict_volatile;
            });
            return call.push_simple("OK");
        }

    }

    return call.push_null();
}
int cmd_KSPACE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, KSPACE);
}
/* B.USE
 * @return OK.
 */
int USE(caller& call, const arg_t& argv) {
    if (argv.size() == 1) {
        call.use("");
        return call.push_simple("OK");
    }
    if (argv.size() != 2) {
        return call.wrong_arity();
    }
    auto name = argv[1].to_string();
    if (name == "0") {
        call.use("");
    }else {
        call.use(name);
    }
    return call.push_simple("OK");
}
int cmd_USE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, USE);
}
/* SELECT <index> | <name>
 *
 * redis's SELECT takes a database number. This used to be another name for USE, so
 * `SELECT 1` gave a key space literally called "1" - which works, but means the numbered
 * databases a redis client believes it is switching between are only spaces whose names
 * happen to be digits, and `SELECT 0` matched the default space by a special case.
 *
 * A number is now a database: 0 is the default space, and n above zero is the space named
 * by `db_number_prefix` followed by the number - `db1`, `db2`, unless the prefix is
 * configured otherwise. A name still selects that space, which barch has always allowed
 * here, so this is a superset of redis rather than a departure and nothing that used the
 * name form has to change. USE remains the command that only takes a name.
 *
 * Two things follow from key spaces being named where redis's databases are numbered, and
 * both are written up in the docs rather than hidden here. A space whose name is a bare
 * number cannot be reached through SELECT, because the number is read as a database - use
 * USE for that. And there is no fixed count of databases: redis refuses SELECT 16 by
 * default, while here `SELECT 999` brings that space into being like any other.
 * See TODO 38.
 */
int SELECT(caller& call, const arg_t& argv) {
    if (argv.size() != 2) {
        return call.wrong_arity();
    }
    long long index = 0;
    if (conversion::to_ll(argv[1], index)) {
        if (index < 0) {
            return call.push_error("DB index is out of range");
        }
        if (index == 0) {
            call.use("");
        } else {
            // the prefix is configurable - `CONFIG SET db_number_prefix ...` - because
            // which name a number maps to is a choice barch has to make and redis does
            // not. Setting it to "" gives the pre-existing behaviour, where SELECT 1
            // selects a space literally named "1"
            call.use(barch::get_db_number_prefix() + std::to_string(index));
        }
        return call.push_simple("OK");
    }
    // not a number, so barch's own form: a key space chosen by name. This is a superset
    // of what redis accepts rather than a departure from it, and spacethreadtest.py
    // exercises it on purpose - "Yes! we can select strings too"
    call.use(argv[1].to_string());
    return call.push_simple("OK");
}
int cmd_SELECT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, SELECT);
}
int UNLOAD(caller& call, const arg_t& argv) {
    if (argv.size() > 2) {
        return call.wrong_arity();
    }
    const std::string name = argv.size() == 2 ? argv[1].to_string() : std::string();
    /*
     * Not a replicated space - TODO 681. UNLOAD changes no data: the space is saved
     * and comes back from its files when it's next used. But an entry its group
     * applies meanwhile opens it again, and can land on files the save of the
     * instance going away hasn't reached yet.
     */
    const std::string target = name.empty() ? "0" : name;
    if (barch::keyspace_exists(target) && barch::get_keyspace(target)->has_raft())
        return call.push_error("ERR UNLOAD frees a space's memory and its group may open it again before it's "
                               "saved, so a replicated space refuses it");
    barch::unload_keyspace(name);
    return call.push_simple("OK");
}
int cmd_UNLOAD(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, UNLOAD);
}
int SPACES(caller& call, const arg_t& argv) {

    if (argv.size() == 1) {
        call.start_array();
        barch::all_spaces([&call](const std::string& name, const barch::key_space_ptr& space) {
            // read locked for the meta key count - TODO 548, and a range sharded
            // space held together - TODO 862
            const uint64_t size = barch::sharded_store(space).shard_keys();
            call.push_values({name,size});
        });
        call.end_array();
    }else {
        return KSPACE(call, argv);
    }
    return call.ok();
}
int cmd_SPACES(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, SPACES);
}
/* B.SIZE
 * @return the size or o.k.a. key count.
 */
/**
 * The number of keys stored, which is deliberately not redis's DBSIZE.
 *
 * redis counts one per name. barch counts one per stored key, and a collection stores a
 * key per entry, so a hash with twenty fields weighs twenty here and one there. KEYS and
 * SCAN were brought into line with redis and report names (DONE 51); this was not, and
 * the difference is worth stating rather than hiding.
 *
 * The reason is what it would cost. This reads counters the shards already keep, so it
 * answers without walking anything. Counting names instead means either a full walk of
 * the key space on every call, or a second set of counters maintained on every container
 * write - and barch's storage is different enough from redis's that the number would
 * still not mean the same thing. A caller that wants names can count what KEYS answers.
 */
int SIZE(caller& call, const arg_t& argv) {

    if (argv.size() != 1)
        return call.wrong_arity();
    barch::sharded_store store(call.kspace());
    return call.push_ll(store.visible_size());
}
int cmd_SIZE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, SIZE);
}
/* B.SAVE
 * saves the data to files called leaf_data.dat and node_data.dat in the current directory
 * @return OK if successful
 */
int SAVE(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();
    size_t errors = save(call);
    return errors ? call.push_error("some shards not saved"): call.push_simple("OK");
}
int cmd_SAVE(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, SAVE);
}
int SAVEALL(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();
    /*
     * Each space the way SAVE does it - TODO 465. save_space freezes a stateful
     * space under one short space lock rather than holding it shared for the
     * whole write, and checkpoints the change log only when every shard saved -
     * TODO 355, TODO 452. This used to hold every stateful space shared while
     * its shards saved, which a freeze can't run under: it needs the write latch.
     */
    /*
     * Where this node is with each primary, taken before anything saves: every
     * write up to there is in memory already, so the files hold it once every
     * space has saved - TODO 502. Written down only then.
     */
    const auto positions = barch::repl::take_positions();
    size_t errors = 0;
    barch::all_spaces([&](const std::string&, const barch::key_space_ptr& ks) {
        if (ks)
            errors += barch::sharded_store(ks).save_space();
    });
    if (errors == 0)
        barch::repl::positions_saved(positions);
    return errors ? call.push_error("some shards not saved") : call.push_simple("OK");
}
int cmd_SAVEALL(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, SAVEALL);
}
int SIZEALL(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();

    uint64_t size = 0;

    // space by space, so a range sharded one is held together while it's
    // counted - TODO 862. The meta key count walks, so it's locked - TODO 548
    barch::all_spaces([&](const std::string&, const barch::key_space_ptr& space) {
        size += barch::sharded_store(space).shard_keys();
    });

    return call.push_int(size);
}
int cmd_SIZEALL(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, SIZEALL);
}
int CLEAR(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();

    barch::sharded_store store(call.kspace());
    // in the change log too, or a crash brings the keys back - TODO 478
    store.clear_space();
    // the id counter is a key, so clearing the space reset it - a block cached from
    // before would hand out numbers the counter is about to hand out again
    barch::forget_sequences(call.kspace()->get_canonical_name());

    return call.push_simple("OK");
}
int cmd_CLEAR(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, CLEAR);
}
int CLEARALL(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();
    /*
     * Every space but `configuration`, which is not data - see TODO 149.
     *
     * It holds each space's foreign settings, key_split and shard count, and the
     * global stored functions, so clearing it with the caches would silently
     * unconfigure the server. FLUSHDB still clears the selected space, so someone who
     * means to clear configuration can `USE configuration` and say so.
     */
    /*
     * In a cluster, `cluster` too - TODO 680: it's the cluster's own record of its
     * members and groups, and clearing it would take this node out.
     */
    const bool in_cluster = barch::cluster::any_bound();
    std::vector<barch::key_space_ptr> spaces;
    barch::all_spaces([&](const std::string& name, const barch::key_space_ptr& ks) {
        if (name == "configuration" || name == "configuration_")
            return;
        if (in_cluster && (name == "cluster" || name == "cluster_"))
            return;
        spaces.push_back(ks);
    });
    /*
     * A replicated space is cleared through its group, as FLUSHDB clears it, so
     * every member clears it - TODO 680. That takes this node leading it, and when it
     * doesn't lead one of them nothing is cleared: the answer names the leader of the
     * first one that isn't led here.
     */
    for (const auto& ks : spaces) {
        if (!ks->has_raft())
            continue;
        for (const auto& g : ks->raft_groups()) {
            if (!g->leader())
                return call.push_error((g->not_leader() + " - " + ks->get_canonical_name()
                                        + " is replicated and led there").c_str());
        }
    }
    for (const auto& ks : spaces) {
        // in the change log too, or a crash brings the keys back - TODO 478
        barch::sharded_store(ks).clear_space();
        barch::forget_sequences(ks->get_canonical_name());
    }


    return call.push_simple("OK");
}
int cmd_CLEARALL(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, CLEARALL);
}
int KSOPTIONS(caller& call, const arg_t& argv) {
    if (argv.size() != 3)
        return call.wrong_arity();
    if (argv[1] == "SET") {
        // refused while the space holds keys - TODO 1121
        if (argv[2] == "UNORDERED") {
            if (!barch::set_space_ordered(call.kspace(), false))
                return call.push_error(call.kspace()->is_range_sharded() ? ordered_range_refused : ordered_refused);
            return call.push_simple("OK");
        }
        if (argv[2] == "ORDERED") {
            if (!barch::set_space_ordered(call.kspace(), true))
                return call.push_error(ordered_refused);
            return call.push_simple("OK");
        }
        if (argv[2] == "HYBRID") {
            auto spc = call.kspace();
            ks_unique ul(spc);
            barch::sharded_store store(spc);
            spc->opt_hybrid_keys = true;
            store.each_shard([](const barch::shard_ptr& shard) {
                shard->opt_hybrid_keys = true;
                shard->apply_hybrid_keys();
            });
            return call.push_simple("OK");
        }
    }


    return call.push_error("Unknown option");
}
int cmd_KSOPTIONS(ValkeyModuleCtx *ctx, ValkeyModuleString ** argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, KSOPTIONS);
}
/** in a replicated space, a transaction is open - see BEGIN, TODO 677 */
static constexpr const char* tx_open_meta = "tx.open";

/*
 * The key that says a transaction is open, for the shards this run acts on - TODO 690.
 * In a split space each group marks its own shards from its own log, so each has its
 * own key, kept in its first shard so no other group's log writes it. Empty when no
 * name lands there (a range sharded space), and then there's no such key.
 */
static std::string tx_marker(const barch::key_space_ptr& spc) {
    size_t from = 0, to = 0;
    if (!barch::cluster::running_shards(from, to))
        return tx_open_meta;
    return barch::meta::name_in_shard(spc, std::string(tx_open_meta) + "/" + std::to_string(from), from);
}

static bool takes(const barch::shard_ptr& t) {
    return barch::cluster::run_takes_shard(t->get_shard_number());
}

int BEGIN(caller& call, const arg_t& argv) {

    if (argv.size() != 1)
        return call.wrong_arity();
    // every shard's write latch at once, in the one lock order, so the whole
    // space begins at a single moment. One shard at a time let a write reach a
    // later shard after an earlier one had already begun - TODO 416
    auto spc = call.kspace();
    barch::sharded_store store(spc);
    for (;;) {
        barch::shard_ptr frozen;
        {
            ks_unique held(spc);
            store.each_shard([&](const barch::shard_ptr& t) {
                if (takes(t) && !frozen && t->frozen_for_save()) frozen = t;
            });
            if (!frozen) {
                // a group's run: its shards, and once (a BEGIN sent again) - TODO 690
                size_t f = 0, e = 0;
                const bool one_group = barch::cluster::running_shards(f, e);
                store.each_shard([&](const barch::shard_ptr& t) {
                    if (takes(t) && !(one_group && t->in_transaction()))
                        t->begin_holding_lock();
                });
                break;
            }
        }
        // a save is writing from frozen pages and merges them when it's done;
        // beginning now would drop its CoW pages - TODO 465
        frozen->wait_for_frozen_save();
    }
    /*
     * In a space replicated with Raft, a key that says a transaction is open - TODO
     * 677. Written after the mark, so a ROLLBACK takes it away with everything else,
     * and COMMIT removes it. The mark is in memory: a member that restarts, or copies
     * the space, during the transaction has this key and no mark, and its ROLLBACK
     * says so rather than doing nothing while every other member goes back.
     */
    if (spc->has_raft()) {
        std::string err;
        if (const auto marker = tx_marker(spc); !marker.empty())
            barch::meta::set(spc, marker, "1", err);
    }
    // an answer, like COMMIT and ROLLBACK give - ok() sent none, which RESP read as nil
    return call.push_simple("OK");
}
int cmd_BEGIN(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, BEGIN);
}
int COMMIT(caller& call, const arg_t& argv) {

    if (argv.size() != 1)
        return call.wrong_arity();
    auto ks = call.kspace();
    barch::sharded_store store(call.kspace());
    store.each_shard([](const barch::shard_ptr& t) {
        if (takes(t)) t->commit();
    });
    if (ks->has_raft())
        if (const auto marker = tx_marker(ks); !marker.empty())
            barch::meta::remove(ks, marker);        // TODO 677, 690
    return call.push_simple("OK");
}
int cmd_COMMIT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, COMMIT);
}
int ROLLBACK(caller& call, const arg_t& argv) {
    if (argv.size() != 1)
        return call.wrong_arity();
    auto spc = call.kspace();
    barch::sharded_store store(spc);
    std::string failed;
    /*
     * A transaction open and no mark here: the others go back to their mark and this
     * member can't - TODO 677. Asked before the space lock, since reading the key
     * takes a shard latch. In a replicated space BEGIN and ROLLBACK both run on the
     * group's commit thread, one after the other, so nothing begins in between.
     */
    bool marked_here = false;
    store.each_shard([&](const barch::shard_ptr& t) {
        if (takes(t) && t->in_transaction()) marked_here = true;
    });
    const auto marker = spc->has_raft() ? tx_marker(spc) : std::string();
    if (spc->has_raft() && !marked_here && !marker.empty()) {
        std::string open;
        if (barch::meta::get(spc, marker, open)) {
            const std::string why = "this member lost the mark of the transaction in "
                                    + spc->get_canonical_name() + " (it restarted or copied the space during it)";
            barch::cluster::mark_diverged(why);
            return call.push_error(("ERR " + why).c_str());
        }
    }
    {
        /*
         * Every shard at once, under the space write lock - TODO 543. One at a
         * time, the range rebalancer could move a key between a shard already
         * rolled back and one not yet, and the second rollback took it out of
         * both. And the route table goes back with the shards: the rebalancer
         * moved keys during the transaction, the rollback put the pages back, and
         * the table still sent those keys to where they had been moved.
         */
        barch::sharded_store::write_guard held = store.lock_space_write();
        bool any = false;
        store.each_shard([&](const barch::shard_ptr& t) {
            if (takes(t) && t->in_transaction()) any = true;
        });
        if (!any)
            return call.push_simple("OK");
        store.each_shard([](const barch::shard_ptr& t) {
            if (takes(t)) t->rollback_holding_lock();
        });
        spc->refit_routes(store.shards());
        /*
         * And the files and the change log - TODO 539. The transaction's writes
         * are in the log, and a SAVE inside it wrote them to the files, so a
         * restart brought them back. Saved whole and checkpointed here, under the
         * same lock, the way RETRIEVE does before it installs: the files are the
         * rolled back space and nothing older in the log replays over them.
         * Replicas still have the writes; a LOAD on a primary leaves them the
         * same way.
         */
        const auto& log = spc->get_change_log();
        const uint64_t at = log ? log->mark() : 0;
        std::atomic<size_t> not_saved = 0;
        try {
            if (log)
                log->sync_pending();        // before the files - TODO 523
            const auto run = barch::cluster::current_run();      // the workers have none
            store.each_shard_parallel([&, run](const barch::shard_ptr& t) {
                if (run.takes(t->get_shard_number()) && !t->save_holding_lock(true))
                    ++not_saved;
            });
            // one group's shards saved isn't the space at `at`: the log stays whole - TODO 690
            size_t f = 0, e = 0;
            if (not_saved == 0 && log && !barch::cluster::running_shards(f, e)) {
                log->checkpoint(spc->space_name(), at);
                log->trim_to_last_checkpoint();
            }
        } catch (const std::exception& e) {
            failed = e.what();
            not_saved = std::max<size_t>(not_saved, 1);
        }
        if (not_saved && failed.empty())
            failed = "a shard could not be saved";
    }
    if (!failed.empty())
        return call.push_error(("ROLLBACK: rolled back, but " + failed
                                + " - a restart may bring the transaction's writes back until"
                                  " a SAVE works").c_str());
    return call.push_simple("OK");
}
int cmd_ROLLBACK(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ROLLBACK);
}
}

/* B.KSRESIDENT [ALL]
 * @return what a space's arenas cost in address space and in RAM right now.
 */
/**
 * Mapped bytes against resident bytes, per space, split by arena kind - TODO 340.
 *
 * The two are nearly the same number for an anonymous arena and come apart for a
 * file backed one, which is the point of `<space>.arena_dir`: those pages are
 * written to the file and can be dropped again, so the space is bounded by the
 * device rather than by RAM, and `resident` says how much of it is costing RAM at
 * the moment it was asked. Without this there was no way to see that - the only
 * resident number barch reported was one figure for the whole process, in INFO.
 *
 * A command rather than an INFO section on purpose. `resident` comes from mincore,
 * which walks page tables, and a space has two arenas per shard - so it is worth
 * answering when somebody asks and not worth putting in front of whatever polls
 * INFO every second.
 *
 * Each shard is measured under its own read lock, because the alternative is
 * reading `page_data` and its length while another thread is in the middle of
 * mremap'ing them.
 */
struct arena_residency {
    uint64_t leaves_mapped = 0, leaves_resident = 0;
    uint64_t nodes_mapped = 0, nodes_resident = 0;
    uint64_t arenas = 0, file_backed = 0;
    [[nodiscard]] uint64_t mapped() const { return leaves_mapped + nodes_mapped; }
    [[nodiscard]] uint64_t resident() const { return leaves_resident + nodes_resident; }
};

static arena_residency measure_residency(const barch::key_space_ptr& space) {
    arena_residency t{};
    if (!space)
        return t;
    barch::sharded_store store(space);
    store.each_shard_read([&t](const barch::shard_ptr& s) {
        const alloc_pair& ap = s->get_ap();
        const auto& leaves = ap.get_leaves();
        const auto& nodes = ap.get_nodes();
        t.leaves_mapped += leaves.mapped_bytes();
        t.leaves_resident += leaves.resident_bytes();
        t.nodes_mapped += nodes.mapped_bytes();
        t.nodes_resident += nodes.resident_bytes();
        t.arenas += 2;
        t.file_backed += (leaves.is_file_backed() ? 1u : 0u) + (nodes.is_file_backed() ? 1u : 0u);
    });
    return t;
}

int KSRESIDENT(caller& call, const arg_t& argv) {
    if (argv.size() > 2)
        return call.wrong_arity();

    auto emit = [&call](const std::string& name, const arena_residency& t) {
        call.start_map();
        call.push_string("space");                 call.push_string(name);
        call.push_string("arenas");                call.push_ll((int64_t) t.arenas);
        call.push_string("file_backed");           call.push_ll((int64_t) t.file_backed);
        call.push_string("mapped_bytes");          call.push_ll((int64_t) t.mapped());
        call.push_string("resident_bytes");        call.push_ll((int64_t) t.resident());
        call.push_string("leaves_mapped_bytes");   call.push_ll((int64_t) t.leaves_mapped);
        call.push_string("leaves_resident_bytes"); call.push_ll((int64_t) t.leaves_resident);
        call.push_string("nodes_mapped_bytes");    call.push_ll((int64_t) t.nodes_mapped);
        call.push_string("nodes_resident_bytes");  call.push_ll((int64_t) t.nodes_resident);
        call.end_map();
    };

    if (argv.size() == 2) {
        if (!(argv[1] == "ALL") && !(argv[1] == "all"))
            return call.push_error("KSRESIDENT takes ALL or nothing");
        call.start_array();
        barch::all_spaces([&](const std::string& name, const barch::key_space_ptr& space) {
            emit(name, measure_residency(space));
        });
        call.end_array();
        return call.ok();
    }

    auto spc = call.kspace();
    emit(spc ? spc->canonical() : std::string(), measure_residency(spc));
    return call.ok();
}
int cmd_KSRESIDENT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, KSRESIDENT);
}

int add_keyspace_api(ValkeyModuleCtx *ctx) {
    if (ValkeyModule_CreateCommand(ctx, NAME(SELECT), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(USE), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(SIZE), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(SIZEALL), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(KSRESIDENT), "readonly", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(SAVE), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(CLEAR), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(CLEARALL), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(KSOPTIONS), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(BEGIN), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(COMMIT), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ROLLBACK), "write", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}

void register_keyspace_api(function_map& r) {
    r["SIZE"] = {::SIZE,{"read"}};
    r["DBSIZE"] = {::SIZE,{"read"}};
    r["SIZEALL"] = {::SIZEALL,{"read"}};
    r["USE"] = {::USE,{"write"}};
    r["SELECT"] = {::SELECT,{"write"}};
    r["KSOPTIONS"] = {::KSOPTIONS,{"write"}};
    r["UNLOAD"] = {::UNLOAD,{"write"}};
    r["SPACES"] = {::SPACES,{"read"}};
    r["KSRESIDENT"] = {::KSRESIDENT,{"read"}};
    r["KSPACE"] = {::KSPACE,{"read","write"}};
    r["SAVE"] = {::SAVE,{"read"}};
    r["SAVEALL"] = {::SAVEALL,{"read"}};
    r["FLUSHDB"] = {::CLEAR,{"write","dangerous"}};
    // FLUSHALL reaches every key space, as it does in redis; FLUSHDB stays on the
    // selected one. these were the same handler, so FLUSHALL cleared only one space
    r["FLUSHALL"] = {::CLEARALL,{"write","dangerous"}};
    r["CLEARALL"] = {::CLEARALL,{"write","dangerous"}};
    // over RESP too, so a backup can hold the pages still while it walks them -
    // TODO 416. Not "data": a replica has its own pages. ROLLBACK joins them now
    // that it puts the allocator back as well as the tree - TODO 417
    r["BEGIN"] = {::BEGIN,{"write"}};
    r["COMMIT"] = {::COMMIT,{"write"}};
    r["ROLLBACK"] = {::ROLLBACK,{"write"}};
}
