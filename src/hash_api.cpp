//
// Created by teejip on 4/9/25.
//

#include "hash_api.h"
#include "value_type.h"
#include "../external/include/valkeymodule.h"
#include "art/art.h"
#include "caller.h"
#include "composite.h"
#include "module.h"
#include "keys.h"
#include "vk_caller.h"
#include "sharded_store.h"
#include <cmath>
#include <limits>
#include "key_type.h"
#include "configuration.h"
#include "queue_service.h"
#include "scan_page_core.h"
#include "art/iterator.h"
static thread_local composite hash_query;
extern "C"{
/**
 * HSET, HMSET and HSETNX are one write with three ways of answering.
 *
 * HSET counts the fields that were not there before. HMSET is the older spelling that
 * answers OK whatever happened - it is deprecated in redis and still used by half the
 * tests. HSETNX writes a single field only when it is absent, and says whether it did.
 */
enum class hset_mode { count, ok, if_absent };

int hset_impl(caller& cc, const arg_t& args, hset_mode mode) {
    // `added` counts fields that were not there before, which is what redis replies
    // with. `updated` counts the ones that were, and is only kept because insert wants
    // a callback
    int64_t added = 0;
    int64_t updated = 0;

    auto fc = [&](const art::node_ptr&) -> void {
        ++updated;
    };
    if (mode == hset_mode::if_absent) {
        if (args.size() != 4) return cc.wrong_arity();
    } else if (args.size() < 4 || (args.size() % 2) != 0) {
        return cc.wrong_arity();
    }
    if (key_ok(args[1]) != 0) {
        return cc.push_null();
    }
    // room for the encoded fields before the checkpoint or any write - TODO 1104
    barch::work::need_for_args(args);
    /*
     * A write to the checkpoint key - TODO 1008. Debezium keeps its offsets
     * there and acknowledges the WAL up to them, so they must not get ahead of
     * the queues: checkpoint first, write, then push the write itself down.
     */
    const bool checkpoint = barch::checkpoint_key_set()
        && args[1].to_view() == barch::get_checkpoint_key();
    if (checkpoint) {
        try {
            barch::mq::checkpoint_queues();
        } catch (const std::exception& e) {
            return cc.push_error((std::string("checkpoint failed: ") + e.what()).c_str());
        }
    }
    barch::sharded_store store(cc.kspace());
    // a name already holding a plain value is not a hash to add fields to, and neither is
    // one already holding a list or an ordered set. Checked before the lock, because this
    // routes to shards of its own - see key_type.h
    if (!barch::container_writable(store, args[1], barch::container_kind::hash)) {
        return cc.push_error(barch::wrong_type_message());
    }
    bool wrong_type = false;
    bool too_big = false;
    store.with_container_write(args[1], [&](const barch::shard_ptr& t) {
        auto container = conversion::convert(args[1]);

        hash_query.create(art::ts_hash, {container});
        for (size_t n = 2; n < args.size(); n += 2) {

            if (key_ok(args[n]) != 0) {
                continue;
            }

            auto field = conversion::convert(args[n]);
            hash_query.push(field);
            art::value_type key = hash_query.create();
            art::value_type val = args[n+1];
            if (!fits_in_leaf(key.size, val.size)) {
                hash_query.pop_back();
                too_big = true;
                continue;
            }

            // HSETNX must not overwrite, and insert reports whether it added
            if (t->insert(key, val, mode != hset_mode::if_absent, fc)) {
                ++added;
            }

            hash_query.pop_back();
        }
    });
    if (wrong_type) {
        return cc.push_error(barch::wrong_type_message());
    }
    if (too_big) {
        return cc.push_error(too_large_message());
    }
    if (checkpoint) {
        try {
            if (const auto& log = cc.kspace()->get_change_log())
                log->sync_committed();
        } catch (const std::exception& e) {
            return cc.push_error((std::string("checkpoint failed: ") + e.what()).c_str());
        }
    }
    if (mode == hset_mode::ok) {
        return cc.push_simple("OK");
    }
    return cc.push_ll(added);
}

int HSET(caller& cc, const arg_t& args) {
    if (barch::containers_refused(cc.kspace()))
        return cc.push_error(barch::range_container_message());   // TODO 569
    return hset_impl(cc, args, hset_mode::count);
}
int HMSET(caller& cc, const arg_t& args) {
    if (barch::containers_refused(cc.kspace()))
        return cc.push_error(barch::range_container_message());   // TODO 569
    return hset_impl(cc, args, hset_mode::ok);
}
int HSETNX(caller& cc, const arg_t& args) {
    if (barch::containers_refused(cc.kspace()))
        return cc.push_error(barch::range_container_message());   // TODO 569
    return hset_impl(cc, args, hset_mode::if_absent);
}
}
int cmd_HSET(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HSET);
}

int cmd_HMSET(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HMSET);
}

int cmd_HSETNX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HSETNX);
}


/**
 * Add a number to one hash field, creating the field when it is not there.
 *
 * HUPDATEEX cannot do this on its own: its updater is only reached through
 * shard::update, which does nothing when the key is absent, so a missing field was
 * left alone and the reply was the zero the accumulator started at. This mirrors what
 * BarchModifyInteger does for plain keys - the miss and the insert that follows it run
 * under one container write lock, so two callers cannot both decide the field is
 * missing and both create it.
 */
template<typename NumT>
static int HNUMERIC(caller& call, const arg_t& argv, NumT by, bool as_double) {
    if (argv.size() != 4)
        return call.wrong_arity();
    auto n = argv[1];
    auto f = argv[2];
    if (key_ok(n) != 0 || key_ok(f) != 0) {
        return call.push_null();
    }
    {
        // incrementing a field of a name that holds a string is a wrong type. It used to
        // create a hash beside the string and answer as though nothing were amiss
        barch::sharded_store wt_store(call.kspace());
        if (barch::kind_of(wt_store, n) == barch::key_kind::string) {
            return call.push_error(barch::wrong_type_message());
        }
    }
    NumT l = NumT();
    bool ok = false;
    // as in keys_api: a field that is present but not numeric must not be taken for an
    // absent one and overwritten by the increment
    bool present = false;
    numeric_status why = numeric_status::updated;
    barch::sharded_store store(call.kspace());
    store.with_container_write(n, [&](const barch::shard_ptr& t) {
        hash_query.create(art::ts_hash, {conversion::convert(n)});
        hash_query.push(conversion::convert(f));
        art::value_type key = hash_query.create();
        auto updater = [&](const art::node_ptr &old) -> art::node_ptr {
            if (old.null()) {
                return nullptr;
            }
            present = true;
            auto v = leaf_numeric_update(l, old, by, why);
            if (!v.null()) ok = true;
            return v;
        };
        if (!t->update(key, updater)) {
            if (!present) {
                // field absent: start it at the increment, as redis does
                l = by;
                std::string held = numeric_to_text(l);
                auto fc = [&](const art::node_ptr &) -> void {};
                t->insert(key, art::value_type{held}, true, fc);
                ok = true;
            }
        }
        hash_query.pop_back();
    });
    if (!ok) {
        if (present && why == numeric_status::overflowed) {
            // a double goes to inf rather than wrapping; redis words it so -
            // TODO 1131
            if (as_double) return call.push_error("increment would produce NaN or Infinity");
            return call.push_error("increment or decrement would overflow");
        }
        return call.push_error("hash value is not an integer");
    }
    if (as_double) {
        return call.push_double((double) l);
    }
    return call.push_ll((int64_t) l);
}

int HUPDATEEX(caller& call, const arg_t&argv, int fields_start,
              bool replies,
              const std::function<art::node_ptr(const art::node_ptr &old)> &modify) {
    if (argv.size() < 3)
        return call.wrong_arity();
    int responses = 0;
    int r = 0;
    art::key_spec spec(argv);

    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }
    barch::sharded_store store(call.kspace());
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        hash_query.create(art::ts_hash, {conversion::convert(n)});
        if (replies)
            call.start_array();
        for (size_t n = fields_start; n < argv.size(); ++n) {

            auto k = argv[n];

            if (key_ok(k) != 0) {
                if (replies)
                    r |= call.push_null();
                ++responses;
                continue;
            }


            auto updater = [&](const art::node_ptr &leaf) -> art::node_ptr {
                if (leaf.null()) {
                    if (replies)
                        r |= call.push_ll(-2);
                } else {
                    return modify(leaf);
                }
                return nullptr;
            };
            auto converted = conversion::convert(k);
            hash_query.push(converted);
            art::value_type key = hash_query.create();
            t->update(key, updater);
            hash_query.pop_back();
            ++responses;
        }
        if (replies)
            call.end_array();
    });
    return call.ok();
}


int HUPDATE(caller& call,const arg_t& argv, int fields_start,
            const std::function<art::node_ptr(const art::node_ptr &old)> &modify) {
    return HUPDATEEX(call, argv, fields_start, true, modify);
}

int INNER_HEXPIRE(caller& call, const arg_t& argv, const std::function<int64_t(int64_t)> &calc) {
    if (argv.size() < 4)
        return call.wrong_arity();
    art::hexpire_spec ex_spec(argv);
    if (ex_spec.parse_options() != VALKEYMODULE_OK) {
        return call.syntax_error();
    }
    // HUPDATE below takes the container lock; this only needs the allocator of the
    // shard the container lives on, to build the replacement leaf
    barch::sharded_store store(call.kspace());
    auto t = store.shard_for(argv[1]);
    int r = 0;
    auto updater = [&](const art::node_ptr &leaf) -> art::node_ptr {
        auto l = leaf.const_leaf();
        auto ttl = calc(ex_spec.seconds);
        bool do_set = false;
        if (ex_spec.NX) {
            do_set = !l->is_expiry();
        }
        if (ex_spec.XX) {
            do_set = l->is_expiry();
        }
        if (ex_spec.GT) {
            do_set = (l->expiry_ms() > 0 && l->expiry_ms() < ttl);
        }
        if (ex_spec.LT) {
            do_set = (l->expiry_ms() > 0 && l->expiry_ms() >= ttl);
        }
        if (do_set) {
            r |= call.push_ll(1);
            return art::make_leaf(t->get_ap(), l->get_key(), l->get_value(), ttl, l->is_volatile(), l->is_compressed());
        } else {
            r |= call.push_ll( 0);
        }
        return nullptr;
    };
    return r | HUPDATE(call, argv, ex_spec.fields_start, updater);
}

extern "C"
int HEXPIRE(caller& call, const arg_t& args) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return INNER_HEXPIRE(call, args, [](int64_t nr) -> int64_t {
            return art::now() + 1000 * nr;
        });
}

int cmd_HEXPIRE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;

    return call.vk_call(ctx, argv,argc, [](caller& call, const arg_t& args) {
        return INNER_HEXPIRE(call, args, [](int64_t nr) -> int64_t {
            return art::now() + 1000 * nr;
        });
    });

}
extern "C"
int HEXPIREAT(caller& call, const arg_t& args) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return INNER_HEXPIRE(call, args, [](int64_t nr) -> int64_t {
        return 1000 * nr;
    });
}

int cmd_HEXPIREAT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HEXPIREAT);

}
extern "C"
int HGETEX(caller& call, const arg_t &argv) {
    art::hgetex_spec spec(argv);
    int r = 0;
    if (spec.parse_options() != VALKEYMODULE_OK) {
        return call.syntax_error();
    }
    long responses = 0;
    // HUPDATEEX takes the container lock; this only needs the allocator of the shard
    // the container lives on, to build the replacement leaf
    barch::sharded_store store(call.kspace());
    call.start_array();
    r = r | HUPDATEEX(call, argv, spec.fields_start, false,
                      [&](const art::node_ptr &leaf) -> art::node_ptr {
                          auto l = leaf.const_leaf();
                          int64_t ttl = 0;
                          bool do_set = false;

                          if (spec.EX) {
                              do_set = true;
                              ttl = art::now() + spec.time_val * 1000;
                          }
                          if (spec.PX) {
                              do_set = true;
                              ttl = art::now() + spec.time_val;
                          }
                          if (spec.EXAT) {
                              do_set = true;
                              ttl = 1000 * spec.time_val;
                          }
                          if (spec.PXAT) {
                              do_set = true;
                              ttl = spec.time_val;
                          }
                          if (spec.PERSIST) {
                              do_set = true;
                          }

                          r |= call.push_vt(l->get_value());
                          ++responses;
                          if (do_set) {
                              return art::make_leaf(store.shard_for(argv[1])->get_ap(), l->get_key(), l->get_value(), ttl, l->is_volatile());
                          }
                          return nullptr;
                      });
    call.end_array();
    return r;
}
int cmd_HGETEX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx,argv,argc, HGETEX);
}
extern "C"
int HINCRBY(caller& call, const arg_t &argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    long long by = 0;
    if (argv.size() != 4)
        return call.wrong_arity();
    if (!conversion::to_ll(argv[3], by)) {
        return call.push_error("value is not an integer or out of range");
    }
    return HNUMERIC<long long>(call, argv, by, false);
}

int cmd_HINCRBY(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HINCRBY);
}
extern "C"
int HINCRBYFLOAT(caller& call, const arg_t &argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    double by = 0;
    if (argv.size() != 4)
        return call.wrong_arity();
    if (!conversion::to_double(argv[3], by) || !std::isfinite(by)) {
        // redis reads inf and nan as perfectly good floats and then refuses them for what
        // they would do to the stored value, which is a different complaint from "that is
        // not a number" - and its clients match on the wording
        std::string given(argv[3].chars(), argv[3].size);
        for (auto& ch : given) ch = (char) tolower(ch);
        if (given.find("inf") != std::string::npos || given.find("nan") != std::string::npos) {
            return call.push_error("value is NaN or Infinity");
        }
        return call.push_error("value is not a valid float");
    }
    return HNUMERIC<double>(call, argv, by, true);
}

int cmd_HINCRBYFLOAT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HINCRBYFLOAT);
}
extern "C"
int HDEL(caller& call, const arg_t &argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569

    if (argv.size() < 3)
        return call.wrong_arity();
    {
        // deleting a field of something that is not a hash is a wrong type, not a miss
        barch::sharded_store wt_store(call.kspace());
        if (barch::kind_of(wt_store, argv[1]) == barch::key_kind::string) {
            return call.push_error(barch::wrong_type_message());
        }
    }

    int responses = 0;
    art::key_spec spec;
    auto k = argv[1];
    if (key_ok(k) != 0) {
        return call.push_null();
    }

    auto del_report = [&](art::node_ptr) -> void {
        ++responses;
    };
    // this used to re-route per member and take no lock at all, so the removes ran
    // unsynchronised against readers. one route, one write lock, as HSET already did
    barch::sharded_store store(call.kspace());
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        hash_query.create(art::ts_hash, {conversion::convert(k)});
        for (size_t n = 2; n < argv.size(); ++n) {
            size_t klen = 0;
            auto k = argv[n];

            if (key_ok(k) != 0) {
                continue;
            }

            auto converted = conversion::convert(k, klen);
            hash_query.push(converted);

            art::value_type key = hash_query.create();
            t->remove(key, del_report);
            hash_query.pop_back();
        }
    });
    call.push_ll(responses);
    return call.ok();
}
int cmd_HDEL(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HDEL);
}
extern "C"
int HGETDEL(caller& call, const arg_t &argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569

    if (argv.size() < 4)
        return call.wrong_arity();
    int responses = 0;
    art::key_spec spec;
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }
    if (argv[2] != "FIELDS") {
        return call.wrong_arity();
    }
    auto del_report = [&](art::node_ptr) -> void {
        ++responses;
    };
    // as HDEL: was re-routing per member with no lock held over the removes
    barch::sharded_store store(call.kspace());
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        hash_query.create(art::ts_hash, {conversion::convert(n)});
        for (size_t n = 3; n < argv.size(); ++n) {
            auto k = argv[n];

            if (key_ok(k) != 0) {
                continue;
            }

            auto converted = conversion::convert(k);
            hash_query.push(converted);

            art::value_type key = hash_query.create();
            t->remove(key, del_report);
            hash_query.pop_back();
        }
    });
    call.push_ll(responses);
    return call.ok();
}

int cmd_HGETDEL(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HGETDEL);
}

/**
 * Shared field lookup for the H* readers.
 *
 * `as_array` is what separates the multi field readers from the single field ones.
 * HMGET and HTTL answer for a list of fields and so wrap their replies in an array;
 * HGET and HEXISTS answer for exactly one thing and must not, because a redis client
 * reading HGET expects a bulk string and HEXISTS expects an integer. Wrapping those
 * was what produced the one element array HGET used to return.
 */
int HQUERY(caller& call,const arg_t& argv, bool fancy,
           const std::function<void(art::node_ptr leaf)> &reporter, const std::function<void()> &nullreporter,
           bool as_array) {

    if (argv.size() < 3)
        return call.wrong_arity();
    {
        // reading fields off a name that holds a string is a wrong type, and the reads
        // did not say so - HGET and HMGET answered nil, which reads as "no such field"
        barch::sharded_store store(call.kspace());
        if (barch::kind_of(store, argv[1]) == barch::key_kind::string) {
            return call.push_error(barch::wrong_type_message());
        }
    }
    int fields_start = 2;
    if (fancy) {
        art::hgetex_spec spec(argv);

        if (spec.parse_options() != VALKEYMODULE_OK) {
            return call.syntax_error();
        }

        if (spec.EX||spec.PX||spec.EXAT||spec.PXAT||spec.PERSIST) {
            return call.syntax_error();
        }
        fields_start = spec.fields_start;
    }

    int responses = 0;
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }
    barch::sharded_store store(call.kspace());
    bool missing = false;
    store.with_container_write(n, [&](const barch::shard_ptr& t) {
    art::value_type any_key = hash_query.create(art::ts_hash, {conversion::convert(n)});
    art::node_ptr lb = t->raw_lower_bound(any_key);
    if (lb.null()) {
        missing = true;
        return;
    }
    if (lb.is_leaf) {
        // Check if the expanded path matches
        if (lb.const_leaf()->prefix(any_key) != 0) {
            missing = true;
            return;
        }
    }
    if (as_array) call.start_sized_array(argv.size() - fields_start);
    for (size_t arg = fields_start; arg < argv.size(); ++arg) {
        auto k = argv[arg];
        if (key_ok(k) != 0) {
            call.push_null();
        } else {
            auto converted = conversion::convert(k);
            hash_query.push(converted);
            art::value_type search_key = hash_query.create();
            art::node_ptr r = t->search(search_key);
            if (r.null()) {
                nullreporter();
            } else {
                reporter(r);
            }
            hash_query.pop_back();
            ++responses;
        }
    }
    if (as_array) call.end_array();
    });
    if (missing) {
        if (as_array) {
            return call.push_null();
        }
        // Single-field callers supply their own missing reply (HEXISTS pushes 0,
        // HGET pushes null); pushing null unconditionally here made HEXISTS emit
        // both null and 0 - TODO 1078.
        nullreporter();
        return call.ok();
    }
    return call.ok();
}

int HGET_(caller& call, const arg_t& argv,
         const std::function<void(art::node_ptr leaf)> &reporter, bool as_array) {
    return HQUERY(call, argv, false, reporter, [&]()-> void {
        call.push_null();
    }, as_array);
}
extern "C"
int HTTL(caller& call,const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    auto reporter = [&](art::node_ptr r) -> void {
        auto l = r.const_leaf();
        long long ttl = l->expiry_ms();
        if (ttl == 0) {
            call.push_ll(-1);
        } else {
            call.push_ll((ttl - art::now()) / 1000);
        }
    };
    auto nullreport = [&]() -> void {
        call.push_ll(-2);
    };
    int r = HQUERY(call, argv, true, reporter, nullreport, true);
    return r;
}
int cmd_HTTL(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HTTL);
}
extern "C"
int HGET(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    // one key and one field, and the value comes back as a bulk string. It used to be
    // wrapped in a one element array because it shared HMGET's reply path
    if (argv.size() != 3)
        return call.wrong_arity();
    auto reporter = [&](art::node_ptr r) -> void {
        auto vt = r.const_leaf()->get_value();
        call.push_vt(vt);
    };
    return HGET_(call, argv, reporter, false);
}

extern "C"
int HMGET(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    auto reporter = [&](art::node_ptr r) -> void {
        auto vt = r.const_leaf()->get_value();
        call.push_vt(vt);
    };
    return HGET_(call, argv, reporter, true);
}

/**
 * HSTRLEN key field - how long the field's value is, or 0 when there is no such field.
 *
 * Not in TODO 60's list; hash.tcl's wrong type case reaches for it, which is how it was
 * noticed. A missing field is zero rather than nil, the same way STRLEN treats a missing
 * key, so a caller cannot tell an empty value from an absent one - that is redis's
 * choice and this follows it.
 */
int HSTRLEN(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    auto reporter = [&](art::node_ptr r) -> void {
        // hash values are stored as given; the compression path is for plain keys
        call.push_ll((long long) r.const_leaf()->get_value().size);
    };
    auto nullreport = [&]() -> void {
        call.push_ll(0);
    };
    return HQUERY(call, argv, false, reporter, nullreport, false);
}
int cmd_HSTRLEN(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HSTRLEN);
}

int cmd_HGET(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HGET);
}
extern "C"
int HLEN(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 2)
        return call.wrong_arity();
    {
        // the wrong type checks these reads were missing - an empty array reads as an
        // empty hash, which is not what a string under this name means
        barch::sharded_store wt_store(call.kspace());
        if (barch::kind_of(wt_store, argv[1]) == barch::key_kind::string) {
            return call.push_error(barch::wrong_type_message());
        }
    }
    int responses = 0;
    size_t nlen = 0;
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }

    barch::sharded_store store(call.kspace());
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        hash_query.create(art::ts_hash, {conversion::convert(n, nlen), art::ts_end});
        auto search_end = hash_query.end();
        auto search_start = hash_query.prefix(2);
        auto table_key = hash_query.prefix(2);
        auto table_iter = [&](void *, art::value_type key, art::value_type unused(value))-> int {
            if (!key.starts_with(table_key.pref(1))) {
                return -1;
            }
            ++responses;

            return 0;
        };
        t->range(search_start, search_end, table_iter, nullptr);
    });
    return call.push_ll(responses);
}
int cmd_HLEN(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HLEN);
}

int cmd_HMGET(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    return cmd_HGET(ctx, argv, argc);
}
extern "C"
int HEXPIRETIME(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    auto reporter = [&](art::node_ptr r) -> void {
        auto l = r.const_leaf();
        call.push_ll(l->expiry_ms() / 1000);
    };
    // a FIELDS form reader, so it keeps the array
    return HQUERY(call, argv, true, reporter, [&]()-> void {call.push_null();}, true);
}

int cmd_HEXPIRETIME(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HEXPIRETIME);
}
extern "C"
int HGETALL(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 2)
        return call.wrong_arity();
    {
        // the same wrong type check the field reads make - HGETALL answered an empty array
        // for a name holding a string, which reads as an empty hash
        barch::sharded_store wt_store(call.kspace());
        if (barch::kind_of(wt_store, argv[1]) == barch::key_kind::string) {
            return call.push_error(barch::wrong_type_message());
        }
    }
    int responses = 0;
    auto n = argv[1];
    // a missing hash is an empty one, as in redis: an empty array, or an empty map
    // under RESP3. It answered a null - TODO 948
    auto empty = [&] {
        call.start_map();
        call.end_map();
        return call.ok();
    };
    if (key_ok(n) != 0) {
        return empty();
    }
    barch::sharded_store store(call.kspace());
    bool missing = false;
    // a read, so the shared latch, as HSCAN takes - TODO 795. Under the write latch it
    // waited out every commit of its shard in a Raft space (gate_writes_after_lock),
    // and the cluster's tick reads each node's record this way
    store.with_container_read(argv[1], [&](const barch::shard_ptr& t) {
        art::value_type search_start = hash_query.create(art::ts_hash, {conversion::convert(n)},false);

        art::value_type table_key = search_start;
        //bool exists = false;
        art::raw_iterator ai(t, search_start);
        if (!ai.ok()) {
            missing = true;
            return;
        }
        // a map, which RESP2 writes as the flat array it was - TODO 936
        call.start_map();

        while (ai.ok()) {
            auto ik = ai.key();
            if (!ik.starts_with(table_key)) break;
            auto key = ai.key();
            auto value = ai.value();
            if (!key.starts_with(table_key)) {
                break;
            }
            call.push_encoded_key(art::value_type{key.bytes + table_key.size, key.size - table_key.size});
            call.push_vt(value);
            responses += 2;
            ai.next();
        }
        call.end_map();
    });
    return missing ? empty() : call.ok();
}
int cmd_HGETALL(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HGETALL);
}
extern "C"
int HKEYS(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 2)
        return call.wrong_arity();
    {
        // the wrong type checks these reads were missing - an empty array reads as an
        // empty hash, which is not what a string under this name means
        barch::sharded_store wt_store(call.kspace());
        if (barch::kind_of(wt_store, argv[1]) == barch::key_kind::string) {
            return call.push_error(barch::wrong_type_message());
        }
    }

    int responses = 0;
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    };
    barch::sharded_store store(call.kspace());
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        art::value_type search_end = hash_query.create(art::ts_hash, {conversion::convert(n), art::ts_end});
        art::value_type search_start = hash_query.prefix(2);
        art::value_type table_key = search_start;
        call.start_array();
        auto table_iter = [&](void *, art::value_type key, art::value_type unused(value))-> int {
            if (!key.starts_with(search_start.pref(1))) {
                return -1;
            }
            call.push_encoded_key(art::value_type{key.bytes + table_key.size, key.size - table_key.size});
            responses += 1;

            return 0;
        };
        t->range(search_start, search_end, table_iter, nullptr);

        call.end_array();
    });
    return call.ok();
}
/**
 * HRANDFIELD key [count [WITHVALUES]]
 *
 * Without a count, one field or nil for a missing hash. With a positive count, up to that
 * many distinct fields; with a negative one, exactly that many allowing repeats, which is
 * how redis distinguishes sampling without replacement from sampling with it.
 *
 * The fields are collected before any are chosen. A hash is a bounded run of keys under
 * one prefix rather than the whole key space, so this is the size of the hash rather than
 * the size of the database - unlike RANDOMKEY (DONE 44), which cannot afford to collect.
 */
int HRANDFIELD(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 2 || argv.size() > 4)
        return call.wrong_arity();
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }
    bool counted = argv.size() > 2;
    long long count = 1;
    if (counted && !conversion::to_ll(argv[2], count)) {
        return call.push_error("value is not an integer or out of range");
    }
    if (count < -std::numeric_limits<long long>::max()) {
        return call.push_error("value is out of range");
    }
    bool with_values = false;
    if (argv.size() == 4) {
        std::string opt(argv[3].chars(), argv[3].size);
        for (auto& ch : opt) ch = (char) toupper(ch);
        if (opt != "WITHVALUES") return call.syntax_error();
        with_values = true;
    }
    // A negative count asks for exactly that many entries, repeats allowed, so its
    // magnitude is a promise about how long the reply will be. redis refuses one that
    // cannot be counted (past LONG_MAX) and, with WITHVALUES, one past half of that, since
    // each entry costs two elements.
    //
    // barch needs a third bound that redis does not, and it is a real difference rather
    // than an oversight: redis streams a reply to the socket as it goes, while this builds
    // the whole thing in memory first. `HRANDFIELD h -9223372036854770000` is merely a very
    // long answer there and a dead process here - it took the server down before this
    // bound existed. A million entries is far past any real use and still cheap to refuse.
    if (with_values && count < -(std::numeric_limits<long long>::max() / 2)) {
        return call.push_error("value is out of range");
    }
    if (count < -1000000) {
        return call.push_error("value is out of range");
    }

    barch::sharded_store store(call.kspace());
    if (barch::kind_of(store, n) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }

    heap::std_vector<std::string> fields;
    heap::std_vector<std::string> values;
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        composite q;
        art::value_type search_end = q.create(art::ts_hash, {conversion::convert(n), art::ts_end});
        art::value_type search_start = q.prefix(2);
        size_t prefix_len = search_start.size;
        auto collect = [&](void *, art::value_type key, art::value_type value)-> int {
            if (!key.starts_with(search_start.pref(1))) {
                return -1;
            }
            fields.emplace_back((const char*)key.bytes + prefix_len, key.size - prefix_len);
            values.emplace_back(value.chars(), value.size);
            return 0;
        };
        t->range(search_start, search_end, collect, nullptr);
    });

    auto emit = [&](size_t i) {
        if (with_values) call.start_pair();   // TODO 948
        call.push_encoded_key(art::value_type{fields[i]});
        if (with_values) {
            call.push_vt(art::value_type{values[i]});
            call.end_pair();
        }
    };

    if (fields.empty()) {
        if (!counted) return call.push_null();
        call.start_array();
        call.end_array();
        return call.ok();
    }
    if (!counted) {
        call.push_encoded_key(art::value_type{fields[std::rand() % fields.size()]});
        return call.ok();
    }
    call.start_array();
    if (count < 0) {
        // repeats allowed, and exactly as many as asked for
        for (int64_t i = 0; i < -count; ++i) {
            emit(std::rand() % fields.size());
        }
    } else {
        // distinct, so no more than there are. Shuffling the order the fields were
        // collected in is enough - they came out sorted, and a caller must not be able to
        // read the hash's order off a sample
        heap::std_vector<size_t> order;
        for (size_t i = 0; i < fields.size(); ++i) order.push_back(i);
        for (size_t i = order.size(); i > 1; --i) {
            std::swap(order[i - 1], order[std::rand() % i]);
        }
        size_t want = std::min<size_t>((size_t) count, order.size());
        for (size_t i = 0; i < want; ++i) emit(order[i]);
    }
    call.end_array();
    return call.ok();
}
int cmd_HRANDFIELD(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HRANDFIELD);
}

/** HVALS key - the values, in the order the fields sort, which is what HKEYS answers in */
int HVALS(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 2)
        return call.wrong_arity();
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }
    barch::sharded_store store(call.kspace());
    if (barch::kind_of(store, n) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }
    store.with_container_write(argv[1], [&](const barch::shard_ptr& t) {
        composite q;
        art::value_type search_end = q.create(art::ts_hash, {conversion::convert(n), art::ts_end});
        art::value_type search_start = q.prefix(2);
        call.start_array();
        auto table_iter = [&](void *, art::value_type key, art::value_type value)-> int {
            if (!key.starts_with(search_start.pref(1))) {
                return -1;
            }
            call.push_vt(value);
            return 0;
        };
        t->range(search_start, search_end, table_iter, nullptr);
        call.end_array();
    });
    return call.ok();
}
/**
 * HSCAN key cursor [MATCH pattern] [COUNT n] [NOVALUES]
 *
 * SCAN's contract over one hash: a full iteration reports every field that is there
 * throughout it, repeats are allowed, and COUNT is a hint about how much work to do per
 * call rather than how many fields come back.
 *
 * It is much less work than SCAN because a hash does not span shards. Its fields are a
 * contiguous run of keys under one prefix in the shard the name routes to, so a position
 * in that run is a whole cursor - which is what the scan_cursor's buffer holds here,
 * rather than the shard and page a key space scan needs.
 *
 * A cursor of 0 starts an iteration. Any other value is one this connection was given
 * back; one that is not recognised starts again from the beginning rather than erroring,
 * since a client is allowed to lose one.
 */
int HSCAN(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 3)
        return call.wrong_arity();
    auto n = argv[1];
    if (key_ok(n) != 0) {
        return call.push_null();
    }
    long long given = 0;
    if (!conversion::to_ll(argv[2], given) || given < 0) {
        return call.push_error("invalid cursor");
    }
    long long count = 10;
    bool novalues = false;
    std::string match;
    for (size_t i = 3; i < argv.size(); ++i) {
        std::string opt(argv[i].chars(), argv[i].size);
        for (auto& ch : opt) ch = (char) toupper(ch);
        if (opt == "NOVALUES") {
            novalues = true;
        } else if (opt == "MATCH" && i + 1 < argv.size()) {
            match.assign(argv[i + 1].chars(), argv[i + 1].size);
            ++i;
        } else if (opt == "COUNT" && i + 1 < argv.size()) {
            if (!conversion::to_ll(argv[i + 1], count) || count < 1) {
                return call.push_error("syntax error");
            }
            ++i;
        } else {
            return call.syntax_error();
        }
    }

    barch::sharded_store store(call.kspace());
    if (barch::kind_of(store, n) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }

    caller::iteration_ptr cursor;
    if (given != 0) {
        cursor = call.get_iteration((size_t) given);
    }
    // where to resume: the saved key if this cursor has one, the prefix otherwise
    std::string from;
    if (cursor && !cursor->buffer.empty()) {
        from.assign((const char*) cursor->buffer.data(), cursor->buffer.size());
    }

    heap::std_vector<std::string> fields;
    heap::std_vector<std::string> values;
    std::string next;
    bool complete = true;
    store.with_container_read(argv[1], [&](const barch::shard_ptr& t) {
        composite q;
        art::value_type prefix = q.create(art::ts_hash, {conversion::convert(n)}, false);
        size_t plen = prefix.size;
        art::value_type start = from.empty() ? prefix : art::value_type{from};
        art::node_ptr lb = t->raw_lower_bound(start);
        if (lb.null() || !lb.is_leaf) return;
        barch::scan_page_core::page page(count);
        for (art::raw_iterator i(t, lb.const_leaf()->get_key()); i.ok(); i.next()) {
            auto k = i.key();
            if (!k.starts_with(prefix)) return;
            const art::leaf *l = i.l();
            if (!l || !l->live()) continue;
            const auto field = k.sub(plen);
            const auto v = novalues ? art::value_type{} : l->get_value();
            const auto cost = sizeof(std::string) + field.size + (novalues ? 0 : sizeof(std::string) + v.size);
            if (page.at(cost) == barch::scan_page_core::step::resume) {
                // more to come: remember where to pick up
                next.assign(k.chars(), k.size);
                complete = false;
                return;
            }
            if (!match.empty()) {
                // the slice is still encoded - a component carries its own type byte and
                // terminator - so matching the pattern against it compared the pattern to
                // bytes no caller ever typed, and MATCH found nothing. Put a composite
                // lead in front and the ordinary key renderer gives the text back
                // the renderer starts reading components at byte two, so the lead needs
                // a companion byte in front of the component - the same one a real
                // composite carries between its parts
                std::string decodable;
                decodable.push_back((char) art::tcomposite);
                decodable.push_back('\x01');
                decodable.append(field.chars(), field.size);
                std::string text = encoded_key_as_string(art::value_type{decodable});
                if (1 != glob::stringmatchlen(art::value_type{match}, art::value_type{text}, 0)) {
                    continue;
                }
            }
            fields.emplace_back(field.chars(), field.size);
            if (!novalues) values.emplace_back(v.chars(), v.size);
        }
    });

    if (complete) {
        if (cursor) call.erase_iteration(cursor->id);
        call.push_string("0");
    } else {
        if (!cursor) {
            auto max_iterations = barch::get_max_scan_iterators();
            if (max_iterations && call.iteration_count() >= max_iterations) {
                return call.push_error("too many open SCAN cursors, finish one or use CLIENT CLEAR_ITERS");
            }
            cursor = call.create_iteration();
        }
        cursor->buffer.assign(next.begin(), next.end());
        call.push_string(std::to_string(cursor->id));
    }
    call.start_sized_array(fields.size() + values.size());
    for (size_t x = 0; x < fields.size(); ++x) {
        call.push_encoded_key(art::value_type{fields[x]});
        if (!novalues) {
            call.push_vt(art::value_type{values[x]});
        }
    }
    call.end_array();
    return call.ok();
}
int cmd_HSCAN(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HSCAN);
}

int cmd_HVALS(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HVALS);
}

int cmd_HKEYS(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HKEYS);
}
extern "C"
int HEXISTS(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 3)
        return call.wrong_arity();
    int cnt = 0;
    auto reporter = [&](art::node_ptr unused(r)) -> void {
        ++cnt;
    };
    // no array: the reply is the flag on its own, as a redis client expects
    int r = HQUERY(call, argv, false, reporter, [&]()-> void {

    }, false);
    if (r == call.ok()) {
        return call.push_bool(cnt>0);
    }
    return call.push_null();
}

int cmd_HEXISTS(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, HEXISTS);
}

int add_hash_api(ValkeyModuleCtx *ctx) {
    if (ValkeyModule_CreateCommand(ctx, NAME(HSET), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HSETNX), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HRANDFIELD), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HSTRLEN), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HVALS), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HSCAN), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HGETDEL), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HGETEX), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HMSET), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HEXPIRE), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HDEL), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HINCRBY), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HINCRBYFLOAT), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HGET), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HTTL), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HLEN), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HEXPIRETIME), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HMGET), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HGETALL), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HKEYS), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(HEXISTS), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}

/* the hash commands as a RESP client sees them.
 *
 * HGETEX and HQUERY are deliberately not registered, not an oversight. Both are
 * implemented and reachable from the valkey module side, but neither has been settled
 * over RESP - HGETEX in particular shares HUPDATEEX's option parsing, which is not a
 * barch_function at all but a helper taking extra arguments, so it cannot go in this
 * table as it stands. */
void register_hash_api(function_map& r) {
    r["HSET"] = {::HSET,{"write","hash","data"}};
    r["HMSET"] = {::HMSET,{"write","hash","data"}};
    r["HSETNX"] = {::HSETNX,{"write","hash","data"}};
    r["HRANDFIELD"] = {::HRANDFIELD,{"read","hash","data"}};
    r["HSTRLEN"] = {::HSTRLEN,{"read","hash","data"}};
    r["HVALS"] = {::HVALS,{"read","hash","data"}};
    r["HSCAN"] = {::HSCAN,{"read","hash","data"}};
    r["HEXPIREAT"] = {::HEXPIREAT,{"write","hash","data"}};
    r["HEXPIRE"] = {::HEXPIRE,{"write","hash","data"}};
    //r["HGETEX"] = ::HGETEX;
    r["HMGET"] = {::HMGET,{"read","hash","data"}};
    r["HINCRBY"] = {::HINCRBY,{"write","hash","data"}};
    r["HINCRBYFLOAT"] = {::HINCRBYFLOAT,{"write","hash","data"}};
    r["HDEL"] = {::HDEL,{"write","hash","data"}};
    r["HGETDEL"] = {::HGETDEL,{"write","hash","data"}};
    r["HTTL"] = {::HTTL,{"read","hash","data"}};
    r["HGET"] = {::HGET,{"read","hash","data"}};
    r["HLEN"] = {::HLEN,{"read","hash","data"}};
    r["HEXPIRETIME"] = {::HEXPIRETIME,{"read","hash","data"}};
    r["HGETALL"] = {::HGETALL,{"read","hash","data"}};
    r["HKEYS"] = {::HKEYS,{"read","hash","data"}};
    r["HEXISTS"] = {::HEXISTS,{"read","hash","data"}};
}
