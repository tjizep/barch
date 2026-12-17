//
// Created by teejip on 4/9/25.
//

#include "ordered_api.h"
#include <bit>
#include <cstdlib>
#include <cctype>
#include <optional>
#include <utility>
#include "sharded_store.h"
#include <map>
#include <cmath>
#include "key_type.h"
#include "conversion.h"
#include "art/art.h"
#include "composite.h"
#include "art/iterator.h"
#include "keys.h"
#include "module.h"
#include "vk_caller.h"
#include "score_move_core.h"
#include "scan_page_core.h"
#include "scratch_container.h"
#include <fmt/format.h>
// TODO: one day this counters gonna wrap
static std::atomic<int64_t> counter = art::now() * 1000000;
// The marker that puts a member index key before the score keys of the same set.
//
// It was the bare literal "", which does not build an empty component: the const char*
// form leaves out the separator, so the component after it merges in and the key came out
// byte for byte identical to that of a set whose name really began with an 0x03. Two
// different things with one encoding - see DONE 62.
#define IX_MEMBER conversion::empty_component()

static thread_local composite cmd_ZADD_q1;
static thread_local composite cmd_ZADD_qindex;
/*
 * Set up on a thread's first sorted set query. A namespace scope thread_local
 * whose set up throws calls std::terminate. This one filled a heap set of free
 * ids, so a failed allocation there stopped the server - TODO 1118. A mask
 * takes no heap.
 */
struct query_pool {
    static_assert(max_queries_per_call <= 64);
    composite query[max_queries_per_call]{};
    uint64_t used = 0;

    size_t create() {
        for (size_t i = 0; i < max_queries_per_call; i++) {
            if (!(used & (uint64_t{1} << i))) {
                used |= uint64_t{1} << i;
                return i;
            }
        }
        abort();
    }

    composite &operator[](size_t i) {
        if (i >= max_queries_per_call) {
            abort();
        }
        return query[i];
    }

    void release(size_t id) {
        if (id >= max_queries_per_call || !(used & (uint64_t{1} << id))) {
            abort();
        }
        used &= ~(uint64_t{1} << id);
    }
};

thread_local query_pool queries;

struct query {
    size_t id = queries.create();
    composite *cache = &queries[id];

    composite *operator->() const {
        return cache; //&queries[id];
    }

    ~query() {
        queries.release(id);
    }
};

struct ordered_keys {
    ordered_keys(const ordered_keys &) = default;

    ordered_keys(ordered_keys &&) = default;

    ordered_keys(
        const composite &score_key,
        const composite &member_key,
        art::value_type value) : score_key(score_key), member_key(member_key), value(value) {
    }

    composite score_key;
    composite member_key;
    art::value_type value;
};

/*
 * Both of these write to a shard the caller already holds for writing, and
 * never touch its latch. They used to try_lock() it, which can't tell "this
 * thread holds it" from "another thread holds it", so a caller that held
 * nothing wrote to the tree unlocked whenever another writer had the shard -
 * TODO 463. `t` is the shard that owns the set, from write_locked or
 * with_container_write on the set's name.
 *
 * A member is two keys, the score key and the member index that points at it,
 * and a failed write (a change log that can't grow, say - TODO 460) can land
 * between them. These put the first key back when the second fails, so the
 * member is either whole or not there, and then let the error through to the
 * client. They used to log it and carry on, so the command answered as if the
 * write had happened - TODO 469.
 *
 * Putting it back is a write too, and can fail for the same reason. Then it's
 * logged and the original error still goes to the client.
 */
static void insert_ordered(const barch::shard_ptr& t, composite &score_key, composite &member_key,
                           art::value_type value, bool update = false) {
    auto sk = score_key.create();
    auto mk = member_key.create();
    // looked up rather than learned from insert's callback, which only fires on a
    // replacement - with update false an existing key is kept and it says nothing
    auto was = t->search(sk);
    const bool existed = !was.null() && was.is_leaf && !was.const_leaf()->is_tomb();
    t->insert(sk, value, update);
    try {
        t->insert(mk, sk, update);
    } catch (...) {
        // a score key that was already there belongs to a member that was
        // already whole, so it stays
        if (!existed) {
            try {
                t->remove(sk);
            } catch (const std::exception& e) {
                barch::err({"could not undo a half written sorted set member:", e.what()});
            }
        }
        throw;
    }
}

static void remove_ordered(const barch::shard_ptr& t, composite &score_key, composite &member_key) {
    auto sk = score_key.create();
    auto mk = member_key.create();
    // the index first, because its value is the score key, which is all it
    // takes to put it back
    bool had_index = t->remove(mk);
    try {
        t->remove(sk);
    } catch (...) {
        if (had_index) {
            try {
                t->insert(mk, sk, true);
            } catch (const std::exception& e) {
                barch::err({"could not undo a half removed sorted set member:", e.what()});
            }
        }
        throw;
    }
}

static void insert_ordered(const barch::shard_ptr& t, ordered_keys &thing, bool update = false) {
    insert_ordered(t, thing.score_key, thing.member_key, thing.value, update);
}

static void remove_ordered(const barch::shard_ptr& t, ordered_keys &thing) {
    remove_ordered(t, thing.score_key, thing.member_key);
}

// encoded member bytes plus score, copied out of the tree for ZRANGESTORE
using zrange_row = std::pair<std::string, double>;

/**
 * Replace the sorted set `dest` with `rows`, on `t`, the shard that owns it,
 * held for writing. What ZRANGESTORE and the ZUNIONSTORE / ZINTERSTORE /
 * ZDIFFSTORE step have in common.
 *
 * It's either all of `rows` or, when it fails, nothing - TODO 470. A write
 * that failed partway used to leave whatever members came before it, next to
 * an error. So first the change log is asked to hold room for all of it:
 * erasing what's there, writing every member, and erasing them all again in
 * case this still fails. If there isn't room, it refuses with nothing written.
 * The room is held against other shards' writers until this returns, so the
 * log can't refuse these writes partway - TODO 471. Something else still can
 * (memory, say), and then the destination is cleared out of the same held room.
 */
template<class Rows>
static void store_ordered(const barch::shard_ptr& t, art::value_type dest, const Rows& rows) {
    auto d = conversion::convert(dest);
    // The snapshot is independent of dest, even for a store into its own input.
    // Replay it for log sizing only when needed. Keep just one pair of keys.
    composite score_key, member_key;
    auto each_key = [&](auto&& visit) {
        rows([&](art::value_type member, double score) {
            conversion::comparable_key sc(score), mk(member);
            score_key.create(art::ts_ordered_map, {d, sc, mk});
            member_key.create(art::ts_ordered_map, {IX_MEMBER, d, mk});
            visit(score_key, member_key);
        });
    };

    // held until this returns, through the fallback clear as well
    std::optional<barch::aof::log::reservation> held;
    if (const auto& log = t->change_log) {
        const size_t space = t->space_name().size();
        uint64_t bytes = 0;
        for (const auto& k : barch::container_keys(t, dest)) {
            bytes += barch::aof::log::record_bytes(space, k.size(), 0);
        }
        each_key([&](composite& score, composite& member) {
            const size_t sk = score.key_buffer.size();
            const size_t mk = member.key_buffer.size();
            // the score key and the index that points at it, then erasing both
            bytes += barch::aof::log::record_bytes(space, sk, 0)
                   + barch::aof::log::record_bytes(space, mk, sk)
                   + barch::aof::log::record_bytes(space, sk, 0)
                   + barch::aof::log::record_bytes(space, mk, 0);
        });
        held.emplace(*log, bytes);    // throws with nothing written yet
    }

    try {
        barch::remove_container(t, dest);
        each_key([&](composite& score, composite& member) {
            insert_ordered(t, score, member, {});
        });
    } catch (...) {
        try {
            barch::remove_container(t, dest);
        } catch (const std::exception& e) {
            barch::err({"could not clear a sorted set a failed store left partly filled:",
                        e.what()});
        }
        throw;
    }
}


/**
 * A score as redis reads one: the C library's parse, so inf and exponent forms are
 * numbers, and only nan and a word that is not a number at all are refused.
 *
 * conversion::to_double is stricter than that and rejects "inf", which made ZINCRBY refuse
 * an increment redis stores happily.
 */
static bool score_bound(art::value_type v, double& out);
static bool refuse_if_not_zset(caller& call, barch::sharded_store& store, art::value_type name);

static bool read_score(art::value_type v, double& out) {
    std::string t(v.chars(), v.size);
    if (t.empty()) return false;
    char *tail = nullptr;
    out = std::strtod(t.c_str(), &tail);
    if (tail != t.c_str() + t.size()) return false;
    return !std::isnan(out);
}

/**
 * A score bound as the score map stores it. convert() makes a number only of text that
 * prints back the same, and `1e0` is a score of 1 - TODO 952. Text that is no score
 * keeps the key it always had.
 */
static conversion::comparable_key score_bound(art::value_type v) {
    double d = 0;
    if (read_score(v, d)) return conversion::comparable_key(d);
    return conversion::convert(v, true);
}

/** a stored score as a reply: a double, as ZSCORE gives it - TODO 952 */
static int push_score_key(caller& call, art::value_type score) {
    Variable v = encoded_key_as_variant(score);
    if (v.index() == var_double) return call.push_double(v.d());
    if (v.index() == var_int64) return call.push_double(static_cast<double>(v.i()));
    return call.push_encoded_key(score);
}

extern "C"

int ZADD(caller& call, const arg_t &argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569

    if (argv.size() < 4)
        return call.wrong_arity();
    int responses = 0;
    int r = call.ok();
    art::zadd_spec zspec(argv);
    if (zspec.parse_options() != call.ok()) {
        return call.syntax_error();
    }
    auto key = argv[1];
    if (key_ok(key) != 0) {
        return call.push_null();
    }
    // room for the member and score keys before any write - TODO 1104
    barch::work::need_for_args(argv);

    barch::sharded_store kstore(call.kspace());
    // a name already holding a plain value, a list or a hash is not an ordered set to add
    // members to. Before the lock, because this routes to shards of its own - key_type.h
    if (!barch::container_writable(kstore, key, barch::container_kind::ordered_map)) {
        return call.push_error(barch::wrong_type_message());
    }
    auto t = kstore.write_locked(key);

    zspec.LFI = true;
    int64_t updated = 0;
    int64_t fkadded = 0;
    auto fc = [&](const art::node_ptr &) -> void {
        ++updated;
    };
    auto fcfk = [&](const art::node_ptr &val) -> void {
        if (val.is_leaf) {
            t->remove(val.const_leaf()->get_value());
        }
        --fkadded;
    };

    auto container = conversion::convert(key);
    query pfxq;
    auto score_prefix = pfxq->create(art::ts_ordered_map, {container}, false);
    bool incr_skipped = false;
    double incr_result = 0;
    int64_t added = 0;
    int64_t changed = 0;
    if (zspec.INCR && (argv.size() - zspec.fields_start) != 2) {
        return call.syntax_error();
    }
    // refuse the whole call if any pair is short or a score is not a float, so a
    // later bad score cannot leave the earlier pairs already written
    if ((argv.size() - zspec.fields_start) % 2 != 0) {
        return call.syntax_error();
    }
    for (size_t n = zspec.fields_start; n < argv.size(); n += 2) {
        double probe = 0;
        if (!read_score(argv[n], probe)) {
            return call.push_error("value is not a valid float");
        }
    }
    for (size_t n = zspec.fields_start; n < argv.size(); n += 2) {
        auto k = argv[n];
        if (n + 1 >= argv.size()) {
            return call.syntax_error();
        }
        auto v =argv[n + 1];

        // the score is judged before the key check, because an empty or unreadable score
        // is a bad score rather than a bad key - `ZADD z '' m` used to answer as though it
        // had worked, and so did `ZADD z nan m`
        double sc = 0;
        if (!read_score(k, sc)) {
            return call.push_error("value is not a valid float");
        }
        if (key_ok(k) != 0 || key_ok(v) != 0) {
            r |= call.push_null();
            ++responses;
            continue;
        }

        auto member = conversion::convert(v);
        auto member_ix = cmd_ZADD_qindex.create(art::ts_ordered_map, {IX_MEMBER, container, member});
        bool exists = false;
        double old_score = 0;
        auto found = t->search(member_ix);
        if (!found.null() && found.is_leaf) {
            auto fl = found.const_leaf();
            if (!fl->is_tomb() && !fl->deleted() && !fl->expired()) {
                auto sk = fl->get_value();
                if (sk.size >= score_prefix.size + numeric_key_size) {
                    old_score = conversion::enc_bytes_to_dbl(
                        sk.sub(score_prefix.size, numeric_key_size));
                    exists = true;
                }
            }
        }
        if (zspec.INCR) {
            double next = (exists ? old_score : 0) + sc;
            if (std::isnan(next)) {
                return call.push_error("resulting score is not a number (NaN)");
            }
            sc = next;
            incr_result = sc;
        }
        if (exists) {
            if (zspec.NX) {
                if (zspec.INCR) incr_skipped = true;
                continue;
            }
            if (zspec.GT && !(sc > old_score)) {
                if (zspec.INCR) incr_skipped = true;
                continue;
            }
            if (zspec.LT && !(sc < old_score)) {
                if (zspec.INCR) incr_skipped = true;
                continue;
            }
            if (sc != old_score) ++changed;
        } else if (zspec.XX) {
            if (zspec.INCR) incr_skipped = true;
            continue;
        } else {
            ++added;
            ++changed;
        }

        // the score is encoded from the number already parsed rather than from the text
        // again. The text reader does not accept "inf", so a positive infinity was being
        // stored as the string "inf" - a component of a different shape - and every read
        // of that member afterwards missed it. -inf happened to survive, which is why the
        // two behaved differently
        auto score = conversion::comparable_key(sc);
        if (score.ctype() != art::tfloat && score.ctype() != art::tdouble) {
            r |= call.push_null();
            ++responses;
            continue;
        }

        art::value_type qkey = cmd_ZADD_q1.create(art::ts_ordered_map, {container, score, member});
        if (zspec.LFI) {
            t->insert({}, member_ix, qkey, true, fcfk);
            ++fkadded;
        }
        t->insert({}, qkey, {}, true, fc);
        ++responses;
    }
    // a waiter on BZMPOP needs to know the set now has a member. Cheap when nobody is
    // waiting, and the only way a blocking pop on a zset ever wakes
    t->call_unblock(key.to_string());
    if (zspec.INCR) {
        if (incr_skipped) return call.push_null();
        return call.push_double(incr_result);
    }
    call.push_ll(zspec.CH ? changed : added);

    return call.ok();
}
int cmd_ZADD(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZADD);
}
extern "C"
int ZREM(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569

    if (argv.size() < 3)
        return call.wrong_arity();
    int responses = 0;
    int r = call.ok();
    int64_t removed = 0;
    auto key = argv[1];
    if (key_ok(key) != 0) {
        return call.push_null();
    }
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    auto container = conversion::convert(key);
    query q1, qmember;
    q1->create(art::ts_ordered_map, {container});
    qmember->create(art::ts_ordered_map, {IX_MEMBER, container});
    /*
     * Find every member first, then remove. A lookup can run out of memory. When
     * that happened between removes, the error came back with some members gone
     * and the rest still there. Now a failure in the first pass leaves the set as
     * it was. The removes only free, and a free does not fail - TODO 1117.
     *
     * The iterator is a lower bound, so a member that is not there lands on the
     * member after it. Each lookup checks it found the key it asked for. Without
     * that check, `ZREM k missing present` removed the wrong member.
     */
    heap::vector<uint8_t> keys;
    std::vector<std::pair<uint32_t, uint32_t>, heap::allocator<std::pair<uint32_t, uint32_t>>> found;
    auto keep = [&](art::value_type k) {
        keys.insert(keys.end(), k.bytes, k.bytes + k.size);
        return (uint32_t) k.size;
    };
    for (size_t n = 2; n < argv.size(); ++n) {
        auto mem = argv[n];
        if (key_ok(mem) != 0) {
            r |= call.push_null();
            ++responses;
            continue;
        }
        auto member = conversion::convert(mem);
        qmember->push(member);
        art::value_type wanted = qmember->create();
        ++responses;
        auto leaf = t->search(wanted);
        if (!leaf.null() && leaf.is_leaf) {
            auto l = leaf.const_leaf();
            if (!l->is_tomb() && !l->deleted() && !l->expired()) {
                const uint32_t mk = keep(wanted);
                found.emplace_back(mk, keep(l->get_value()));
            }
        }
        qmember->pop(1);
    }
    size_t at = 0;
    for (const auto& [mk, sk] : found) {
        const art::value_type member_key{(const char*) keys.data() + at, mk};
        const art::value_type score_key{(const char*) keys.data() + at + mk, sk};
        at += mk + sk;
        t->remove(score_key);
        if (t->remove(member_key)) {
            ++removed;
        }
    }
    return call.push_ll(removed);
}
int cmd_ZREM(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREM);
}

extern "C"
int ZINCRBY(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 4)
        return call.wrong_arity();
    int responses = 0;
    int64_t updated = 0;
    auto key = argv[1];
    if (key_ok(key) != 0) {
        return call.push_null();
    }
    barch::sharded_store kstore(call.kspace());
    // ZINCRBY creates the set when it is not there, so it claims the name like ZADD does
    if (!barch::container_writable(kstore, argv[1], barch::container_kind::ordered_map)) {
        return call.push_error(barch::wrong_type_message());
    }
    auto t = kstore.write_locked(argv[1]);
    auto fcfk = [&](const art::node_ptr& ) -> void {
        ++updated;
    };

    double incr = 0.0f;
    // an infinite increment is allowed - redis stores it and only complains when the
    // arithmetic would produce a nan, which is adding opposite infinities. A nan handed
    // in directly is refused here, in redis's wording rather than "invalid argument"
    if (!read_score(argv[2], incr)) {
        return call.push_error("value is not a valid float");
    }
    auto v = argv[3];

    if (key_ok(v) != 0) {
        return call.push_error("invalid argument");
    }
    // the member as ZADD writes it, or member 10 is a second one - TODO 952
    auto target = conversion::convert(v);
    auto target_member = target.get_value();
    auto container = conversion::convert(key);
    query q1, q2, qfield;
    art::value_type field_key = qfield->create(art::ts_ordered_map, {IX_MEMBER, container, target});
    auto prefix = q1->create(art::ts_ordered_map, {container},false);

    art::iterator fields(t, field_key);
    if (fields.ok()) {
        auto kf = fields.key();
        if (kf.starts_with(field_key)) {
            art::iterator scores(t, fields.value());
            if (scores.ok()) {
                auto k = scores.key();
                auto val = scores.value();
                if (k.starts_with(prefix)) {
                    auto encoded_number = k.sub(prefix.size, numeric_key_size);
                    auto member = k.sub(prefix.size + numeric_key_size);
                    if (target_member == member) {
                        double number = conversion::enc_bytes_to_dbl(encoded_number);
                        number += incr;
                        // adding opposite infinities is the one arithmetic redis refuses,
                        // because the result cannot be ordered against anything
                        if (std::isnan(number)) {
                            return call.push_error("resulting score is not a number (NaN)");
                        }
                        q1->push(conversion::comparable_key(number));
                        q1->push(member);
                        art::value_type qkey = q1->create();
                        // the same score makes the same key, so the insert would do
                        // nothing and the remove below would take the only copy. An
                        // increment of 0, or one too small to change the double, did
                        // that and lost the member - TODO 950
                        if (barch::score_move_core::plan(k, qkey) == barch::score_move_core::step::keep) {
                            q1->pop(2);
                            return call.push_double(number);
                        }
                        t->insert({}, qkey, val, true, fcfk);
                        t->insert( kf, qkey, true);

                        q1->pop(2);
                        if (!scores.remove()) // remove the current one
                        {
                            return call.push_error("internal error");
                        };

                        ++responses;
                        return call.push_double(number);
                    }
                }
            }
        };
    }


    if (responses == 0) {
        // A member has two keys: the score ordered one, and its entry in the member index
        // that says where to find it. This branch wrote only the first, so nothing could
        // find the member afterwards - ZSCORE answered nil, and the next ZINCRBY did not
        // find it either, so instead of adding to the score it wrote a second entry for
        // the same member. That is where the duplicate in a ZRANGE reply came from, which
        // TODO 64 had put down to the translated tests leaning on each other. It was this.
        composite score_key, member_key;
        auto mk = conversion::convert(v);
        score_key.create(art::ts_ordered_map, {container, conversion::comparable_key(incr), mk});
        member_key.create(art::ts_ordered_map, {IX_MEMBER, container, mk});
        ordered_keys fresh(score_key, member_key, v);
        insert_ordered(t, fresh);
        return call.push_double(incr);
    }

    return 0;
}
int cmd_ZINCRBY(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZINCRBY);
}


extern "C"
int ZCOUNT(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    size_t nlen, minlen, maxlen;
    const char *n = argv[1].chars(); nlen = argv[1].size;
    const char *smin = argv[2].chars(); minlen = argv[2].size;
    const char *smax = argv[3].chars();maxlen = argv[3].size;

    if (key_ok(smin, minlen) != 0 || key_ok(smax, maxlen) != 0 || key_ok(n, nlen) != 0) {
        return call.push_null();
    }

    auto container = conversion::convert(n, nlen);
    std::string min_s(smin, minlen), max_s(smax, maxlen);
    bool open_min = false, open_max = false;
    if (!min_s.empty() && min_s[0] == '(') { open_min = true; min_s.erase(0, 1); }
    if (!max_s.empty() && max_s[0] == '(') { open_max = true; max_s.erase(0, 1); }
    double lo = 0, hi = 0;
    if (!read_score(art::value_type{min_s}, lo) || !read_score(art::value_type{max_s}, hi)) {
        return call.push_error("min or max is not a float");
    }
    auto mn = score_bound(art::value_type{min_s});
    auto mx = score_bound(art::value_type{max_s});
    query lq, uq, pq;
    auto lower = lq->create(art::ts_ordered_map, {container, mn});
    auto prefix = pq->create(art::ts_ordered_map, {container}, false);
    auto upper = uq->create(art::ts_ordered_map, {container, mx}, false);
    long long count = 0;
    art::iterator ai(t, lower);
    while (ai.ok()) {
        auto ik = ai.key();
        if (!ik.starts_with(prefix)) break;
        if (ik.sub(0, prefix.size + numeric_key_size) <= upper) {
            double sc = conversion::enc_bytes_to_dbl(ik.sub(prefix.size, numeric_key_size));
            if (open_min && sc == lo) { ai.next(); continue; }
            if (open_max && sc == hi) break;
            ++count;
        } else {
            break;
        }
        ai.next();
    }
    return call.push_ll(count);
}
int cmd_ZCOUNT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZCOUNT);

}

/**
 * ZRANGE and ZREVRANGE with start and stop read as positions, which is what redis means
 * by them unless BYSCORE or BYLEX says otherwise.
 *
 * They used to be converted to scores and used as bounds, so `ZRANGE key 0 -1` - the way
 * almost every example fetches a whole set - described a range whose upper bound sorted
 * below its lower one and answered empty. See TODO 38.
 *
 * Positions are zero based and both ends are inclusive; a negative counts back from the
 * end, so -1 is the last member. Out of range positions are clamped rather than refused,
 * again as redis does, so 0 to -1 is the whole set whatever its size and an empty set
 * answers with an empty array rather than an error.
 */
/*
 * Whether this tree's node counts say what walking it would see - no pull source
 * folded in and no tombstones, which the counts include and a walk skips. When they
 * do, a position can be reached with iterator::skip instead of walking. TODO 369.
 */
static bool counts_match_walk(const barch::shard_ptr& t) {
    return !t->sources() && t->get_tree_size() == t->get_size();
}

static int zrange_by_index(caller& call, barch::shard_ptr t, const art::zrange_spec &spec,
                           heap::std_vector<zrange_row>* collect = nullptr) {
    auto parse = [](const std::string& text, int64_t& out) -> bool {
        if (text.empty()) return false;
        char* end = nullptr;
        long long v = std::strtoll(text.c_str(), &end, 10);
        if (end == text.c_str() || *end != '\0') return false;
        out = (int64_t) v;
        return true;
    };
    int64_t start = 0, stop = 0;
    if (!parse(spec.start, start) || !parse(spec.stop, stop)) {
        return call.push_error("value is not an integer or out of range");
    }

    auto container = conversion::convert(spec.key);
    query lq, pq;
    auto lower = lq->create(art::ts_ordered_map, {container});
    auto prefix = pq->create(art::ts_ordered_map, {container}, false);

    // one pass in key order, which is score order. The members are held as they are
    // found, the way the existing REV path already does, and the shard stays locked
    // for the whole call
    // score and member are kept separately because only the score has a fixed width. The
    // pair used to be held as one slice of numeric_key_size * 2 and the member read back
    // out of its second half, which silently cut every member to ten characters - a
    // member is whatever length the caller gave it, and there is no bound to slice at
    struct scored { art::value_type score, member; };
    heap::std_vector<scored> found;
    art::iterator ai(t, lower);
    auto is_member = [&](art::value_type v) {
        return v.size > prefix.size + numeric_key_size;
    };
    auto as_scored = [&](art::value_type v) -> scored {
        return {v.sub(prefix.size, numeric_key_size),
                v.sub(prefix.size + numeric_key_size, v.size - prefix.size - numeric_key_size)};
    };

    /*
     * The members are one unbroken run of keys, so where the node counts can be
     * trusted the size of the set is a count, and position `start` is a skip away.
     * Only the members asked for are read. Before, every member was collected just
     * to slice a few out, so a page deep into a large set cost the whole set.
     * `found` then holds positions [first, first + found.size()).
     */
    int64_t n = 0;
    int64_t first = 0;
    // anything under the prefix too short to be a member sorts before the members
    while (ai.ok() && ai.key().starts_with(prefix) && !is_member(ai.key()))
        ai.next();
    if (counts_match_walk(t)) {
        if (ai.ok() && ai.key().starts_with(prefix)) {
            query uq;
            auto upper = uq->create(art::ts_ordered_map, {container, art::ts_end});
            art::iterator e(t, upper);
            if (e.ok()) {
                n = ai.fast_distance(e);
            } else {
                e.last();
                n = 1 + ai.fast_distance(e);
            }
        }
        if (start < 0) start += n;
        if (stop < 0) stop += n;
        if (start < 0) start = 0;
        if (stop >= n) stop = n - 1;
        if (n > 0 && start <= stop && start < n) {
            // REV counts from the high end, so it wants the mirror image of the span
            first = spec.REV ? n - 1 - stop : start;
            int64_t want = stop - start + 1;
            if (first > 0)
                ai.skip(first);
            for (int64_t i = 0; i < want && ai.ok(); ++i, ai.next()) {
                auto v = ai.key();
                if (!v.starts_with(prefix) || !is_member(v)) break;
                found.push_back(as_scored(v));
            }
        }
    } else {
        while (ai.ok()) {
            auto v = ai.key();
            if (!v.starts_with(prefix)) break;
            if (!is_member(v)) { ai.next(); continue; }
            found.push_back(as_scored(v));
            ai.next();
        }
        n = (int64_t) found.size();
        if (start < 0) start += n;
        if (stop < 0) stop += n;
        if (start < 0) start = 0;
        if (stop >= n) stop = n - 1;
    }

    auto emit_one = [&](const scored& rec) {
        if (collect) {
            collect->push_back({std::string(rec.member.chars(), rec.member.size),
                                conversion::enc_bytes_to_dbl(rec.score)});
            return;
        }
        if (spec.has_withscores) call.start_pair();   // TODO 948
        call.push_encoded_key(rec.member);
        if (spec.has_withscores) {
            push_score_key(call, rec.score);
            call.end_pair();
        }
    };
    if (!collect)
        call.start_array();
    if (n > 0 && start <= stop && start < n) {
        for (int64_t i = start; i <= stop; ++i) {
            // REV counts positions from the high score end
            int64_t at = (spec.REV ? n - 1 - i : i) - first;
            if (at < 0 || at >= (int64_t) found.size())
                continue;
            emit_one(found[(size_t) at]);
        }
    }
    if (!collect)
        call.end_array();
    return call.ok();
}

static int zrange(caller& call, barch::shard_ptr t, const art::zrange_spec &spec,
                  heap::std_vector<zrange_row>* collect = nullptr) {

    auto container = conversion::convert(spec.key);
    // A lex bound carries the character that says whether its end is open - `[a` includes
    // a, `(a` excludes it, and `-` and `+` are the ends of the range. barch only ever
    // understood the bare form, so the bracket has to come off before the bound is
    // encoded, or `[a` looks for a member whose name starts with a bracket
    std::string lex_start(spec.start);
    std::string lex_stop(spec.stop);
    bool lex_open_start = false, lex_open_stop = false;
    // `-` and `+` are the ends of the range rather than members, so they bound nothing
    bool lex_from_start = false, lex_to_end = false;
    bool score_open_start = false, score_open_stop = false;
    std::string score_start(spec.start), score_stop(spec.stop);
    if (spec.BYLEX) {
        auto strip = [](std::string v, bool& open) -> std::string {
            if (v.empty()) return v;
            if (v[0] == '(' || v[0] == '[') {
                open = (v[0] == '(');
                return v.substr(1);
            }
            return v;
        };
        lex_from_start = (lex_start == "-");
        lex_to_end = (lex_stop == "+");
        if (!lex_from_start) lex_start = strip(lex_start, lex_open_start);
        if (!lex_to_end) lex_stop = strip(lex_stop, lex_open_stop);
        // `+` as min or `-` as max is an empty range
        if (lex_start == "+" || lex_stop == "-") {
            if (spec.CARD || spec.REMOVE) return call.push_ll(0);
            call.start_array();
            call.end_array();
            return call.ok();
        }
    } else {
        if (!score_start.empty() && score_start[0] == '(') {
            score_open_start = true;
            score_start.erase(0, 1);
        }
        if (!score_stop.empty() && score_stop[0] == '(') {
            score_open_stop = true;
            score_stop.erase(0, 1);
        }
    }
    // a lex bound is a member, encoded as ZADD encodes one; a score bound is a score
    auto mn = spec.BYLEX ? conversion::convert(lex_start) : score_bound(art::value_type{score_start});
    auto mx = spec.BYLEX ? conversion::convert(lex_stop) : score_bound(art::value_type{score_stop});
    query lq, uq, pq, tq, xq;
    art::value_type upper_exact;
    art::value_type lower;
    art::value_type prefix;
    art::value_type nprefix;
    art::value_type upper;
    if (spec.BYLEX) {
        // it is implied that mn and mx are non-numeric strings
        prefix = pq->create(art::ts_ordered_map, {IX_MEMBER, container},false);
        nprefix = tq->create(art::ts_ordered_map, {container},false);
        // `-` starts at the first member there is, which is the prefix itself
        lower = lex_from_start ? prefix
                               : lq->create(art::ts_ordered_map, {IX_MEMBER, container, mn});
        upper = uq->create(art::ts_ordered_map, {IX_MEMBER, container, mx},false);
        // the whole key for the member the stop names, which is what an exclusive stop has
        // to recognise. Comparing the truncated form cannot do it: the member equal to the
        // bound is a prefix of it and so reads as less than, which is exactly the case
        // being excluded
        upper_exact = xq->create(art::ts_ordered_map, {IX_MEMBER, container, mx});
    } else {
        lower = lq->create(art::ts_ordered_map, {container, mn});
        prefix = pq->create(art::ts_ordered_map, {container},false);
        nprefix = prefix;
        upper = uq->create(art::ts_ordered_map, {container, mx},false);
    }
    long long count = 0;
    long long replies = 0;
    heap::std_vector<std::pair<art::value_type, art::value_type> > bylex;
    heap::std_vector<art::value_type> rev;
    heap::vector<ordered_keys> removals;
    if (!spec.REMOVE && !spec.CARD && collect == nullptr)
        call.start_array();

    // REV collects the whole range and slices it afterwards, and CARD counts it, so
    // only a plain forward LIMIT can skip ahead or stop early. See TODO 369
    const bool forward_limit = spec.has_limit && !spec.REV && !spec.CARD && !spec.REMOVE
                               && collect == nullptr;
    bool skip_ahead = forward_limit && spec.offset > 0 && spec.count != 0
                      && counts_match_walk(t);
    const bool stop_when_full = forward_limit && spec.count > 0;
    art::iterator ai(t,lower);
    while (ai.ok()) {
        auto v = ai.key();
        if (!v.starts_with(prefix)) {
            break;
        }
        // an exclusive start names a member that is not in the range. The walk begins at
        // that member, so it is the first entry and skipping it is the whole of it
        if (spec.BYLEX && lex_open_start && v == lower) {
            ai.next();
            continue;
        }
        // an exclusive stop ends the walk at the member it names, before reporting it
        if (spec.BYLEX && lex_open_stop && !lex_to_end && v == upper_exact) {
            break;
        }
        art::value_type current_comp;
        art::value_type score_key = v;
        if (spec.BYLEX) {
            current_comp = v.sub(0, prefix.size + mx.get_size() - 1);
            score_key = ai.value();
        } else {
            current_comp = v.sub(0, prefix.size + numeric_key_size);
            double sc = conversion::enc_bytes_to_dbl(v.sub(nprefix.size, numeric_key_size));
            if (score_open_start) {
                double lo = 0;
                if (read_score(art::value_type{score_start}, lo) && sc == lo) {
                    ai.next();
                    continue;
                }
            }
            if (score_open_stop) {
                double hi = 0;
                if (read_score(art::value_type{score_stop}, hi) && sc == hi) {
                    break;
                }
            }
        }
        bool within = (spec.BYLEX && lex_to_end) || current_comp <= upper;
        if (within && spec.BYLEX && (!lex_from_start || !lex_to_end)) {
            auto member = score_key.sub(nprefix.size + numeric_key_size);
            std::string mem = encoded_key_as_string(member);
            if (!mem.empty() && mem[0] == '$') mem.erase(0, 1);
            if (!lex_from_start) {
                int c = mem.compare(lex_start);
                if (c < 0 || (lex_open_start && c == 0)) within = false;
            }
            if (within && !lex_to_end) {
                int c = mem.compare(lex_stop);
                if (c > 0) break;
                if (lex_open_stop && c == 0) within = false;
            }
        }
        if (within && skip_ahead && count == 0) {
            // the members in range are one unbroken run from here, so the ones the
            // offset leaves out can be stepped over by count rather than read. The
            // key it lands on goes round the loop again and gets every check
            count = ai.skip(spec.offset);
            skip_ahead = false;
            continue;
        }
        if (within) {
            bool doprint = !spec.has_limit;
            if (spec.CARD) {
                doprint = true;
            } else if (spec.REV && !spec.REMOVE) {
                // collect the whole range; LIMIT is applied after reverse
                if (spec.has_limit && spec.count == 0) doprint = false;
                else doprint = true;
            } else if (spec.has_limit) {
                // COUNT 0 is empty, not "no limit". Negative COUNT is unlimited from OFFSET
                if (spec.count == 0) doprint = false;
                else if (spec.count < 0) doprint = count >= spec.offset;
                else doprint = count >= spec.offset
                               && (count - spec.offset < spec.count);
            }
            if (doprint) {
                auto encoded_number = score_key.sub(nprefix.size, numeric_key_size);
                auto member = score_key.sub(nprefix.size + numeric_key_size);
                bool pushed = false;

                if (spec.REV && !spec.REMOVE) {
                    if (spec.BYLEX) {
                        bylex.push_back({member, encoded_number});
                        pushed = true;
                    } else {
                        rev.push_back(score_key.sub(nprefix.size, numeric_key_size * 2));
                        pushed = true;
                    }
                }
                if (!pushed && collect && !spec.REMOVE) {
                    collect->push_back({std::string(member.chars(), member.size),
                                        conversion::enc_bytes_to_dbl(encoded_number)});
                    pushed = true;
                }
                if (!pushed && spec.REMOVE) // scheduled for removal
                {
                    // room for this entry before it is built. Nothing is removed until
                    // all are collected, so a refusal here changes nothing - TODO 1105
                    barch::work::need(sizeof(ordered_keys) +
                                      2 * (member.size + encoded_number.size + 32));
                    composite score_key, member_key;
                    score_key.create(art::ts_ordered_map, {container, encoded_number, member});
                    // fyi: member key means lex key
                    member_key.create(art::ts_ordered_map, {IX_MEMBER, container, member});
                    removals.push_back({score_key, member_key, art::value_type()});
                }
                if (!pushed && spec.CARD) {
                    ++replies;
                } else if (!pushed && !spec.REMOVE) // bylex should be in correct order
                {
                    if (spec.has_withscores) call.start_pair();   // TODO 948
                    call.push_encoded_key(member);
                    ++replies;
                    if (spec.has_withscores) {
                        push_score_key(call, encoded_number);
                        ++replies;
                        call.end_pair();
                    }
                }
            }
            ++count;
            // a forward walk with a LIMIT is done once it has handed out what was
            // asked for. It used to carry on to the end of the range regardless
            if (stop_when_full && count >= spec.offset + spec.count)
                break;
        } else {
            break;
        }
        ai.next();
    }
    auto slice_begin = [&](size_t n) -> size_t {
        if (!spec.has_limit) return 0;
        if (spec.offset < 0) return 0;
        return (size_t) spec.offset > n ? n : (size_t) spec.offset;
    };
    auto slice_end = [&](size_t n, size_t begin) -> size_t {
        if (!spec.has_limit) return n;
        if (spec.count == 0) return begin;
        if (spec.count < 0) return n;
        size_t want = begin + (size_t) spec.count;
        return want > n ? n : want;
    };
    if (spec.CARD) {
        return call.push_ll(replies);
    }
    if (spec.BYLEX && !spec.REMOVE) {
        if (spec.REV) {
            std::sort(bylex.begin(), bylex.end(), [](auto &a, auto &b) {
                return b < a;
            });
        }
        size_t b0 = slice_begin(bylex.size());
        size_t b1 = slice_end(bylex.size(), b0);
        for (size_t i = b0; i < b1; ++i) {
            auto &rec = bylex[i];
            if (collect) {
                collect->push_back({std::string(rec.first.chars(), rec.first.size),
                                    conversion::enc_bytes_to_dbl(rec.second)});
            } else {
                if (spec.has_withscores) call.start_pair();   // TODO 948
                call.push_encoded_key(rec.first);
                ++replies;
                if (spec.has_withscores) {
                    push_score_key(call, rec.second);
                    ++replies;
                    call.end_pair();
                }
            }
        }
    } else if (spec.REV && !spec.REMOVE) {
        std::sort(rev.begin(), rev.end(), [](auto &a, auto &b) {
            return b < a;
        });
        size_t b0 = slice_begin(rev.size());
        size_t b1 = slice_end(rev.size(), b0);
        for (size_t i = b0; i < b1; ++i) {
            auto &rec = rev[i];
            if (collect) {
                collect->push_back({
                    std::string(rec.sub(numeric_key_size, rec.size - numeric_key_size).chars(),
                                rec.size - numeric_key_size),
                    conversion::enc_bytes_to_dbl(rec.sub(0, numeric_key_size))});
            } else {
                if (spec.has_withscores) call.start_pair();   // TODO 948
                call.push_encoded_key(rec.sub(numeric_key_size, numeric_key_size));
                ++replies;
                if (spec.has_withscores) {
                    push_score_key(call, rec.sub(0, numeric_key_size));
                    ++replies;
                    call.end_pair();
                }
            }
        }
    };
    if (!spec.REMOVE && collect == nullptr) {
        call.end_array();
    } else if (spec.REMOVE) {
        for (auto &r: removals) {
            remove_ordered(t, r.score_key, r.member_key);
        }
        return call.push_ll(removals.size());
    }

    return 0;
}
extern "C"
int ZRANGE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    if (spec.has_limit && !spec.BYSCORE && !spec.BYLEX)
        return call.push_error("syntax error");
    if (spec.BYLEX && spec.has_withscores)
        return call.push_error("syntax error");
    if (!spec.BYSCORE && !spec.BYLEX) {
        return zrange_by_index(call, t, spec);
    }
    // ZRANGE ... BYSCORE REV writes the higher bound first. The walk is still
    // low to high; REV only turns the reply around
    if (spec.REV && spec.BYSCORE) {
        double a = 0, b = 0;
        if (score_bound(art::value_type{spec.start}, a)
            && score_bound(art::value_type{spec.stop}, b) && a > b) {
            std::swap(spec.start, spec.stop);
        }
    }
    return zrange(call, t, spec);
}

int cmd_ZRANGE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx,argv,argc,ZRANGE);
}

/**
 * ZRANGESTORE dest src min max [BYSCORE|BYLEX] [REV] [LIMIT off count]
 *
 * A ZRANGE written into dest, counted. WITHSCORES has nowhere to go and is a
 * syntax error. LIMIT without BYSCORE/BYLEX is too. An empty range deletes dest
 * if it was there rather than leaving an empty set.
 */
extern "C"
int ZRANGESTORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 5)
        return call.wrong_arity();
    auto dest = argv[1];
    auto src = argv[2];
    if (key_ok(dest) != 0 || key_ok(src) != 0)
        return call.push_error("invalid key");
    art::zrange_spec spec(argv);
    spec.key_pos = 2;
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    if (spec.has_withscores)
        return call.syntax_error();
    if (spec.has_limit && !spec.BYSCORE && !spec.BYLEX)
        return call.syntax_error();
    barch::sharded_store kstore(call.kspace());
    if (refuse_if_not_zset(call, kstore, src))
        return 0;
    heap::std_vector<zrange_row> rows;
    {
        auto t = kstore.write_locked(src);
        if (spec.REV && spec.BYSCORE) {
            double a = 0, b = 0;
            if (score_bound(art::value_type{spec.start}, a)
                && score_bound(art::value_type{spec.stop}, b) && a > b) {
                std::swap(spec.start, spec.stop);
            }
        }
        if (!spec.BYSCORE && !spec.BYLEX)
            zrange_by_index(call, t, spec, &rows);
        else
            zrange(call, t, spec, &rows);
    }
    // the source lock is let go above, before this one is taken, so the two are
    // never held together and there's no order to get wrong. Clearing and filling
    // the destination happen under one lock - TODO 463
    if (barch::work::checking()) {
        // room for a member key and a score key per row before the old destination
        // is cleared, as ZOPER reserves - TODO 1105
        uint64_t bytes = 0;
        for (const auto& row : rows) bytes += 2 * (row.first.size() + sizeof(double) + 16);
        barch::work::need(bytes);
    }
    auto t = kstore.write_locked(dest);
    store_ordered(t, dest, [&](auto&& visit) {
        for (const auto& [id, score] : rows) visit(art::value_type{id}, score);
    });
    return call.push_ll((long long) rows.size());
}
int cmd_ZRANGESTORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZRANGESTORE);
}
extern "C"
int ZCARD(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 2)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    auto n = argv[1];

    if (key_ok(n) != 0) {
        return call.push_null();
    }

    auto container = conversion::convert(n);
    query lq, uq;
    auto lower = lq->create(art::ts_ordered_map, {container});
    auto upper = uq->create(art::ts_ordered_map, {container, art::ts_end});
    long long count = 0;
    art::iterator ai(t, lower);
    while (ai.ok()) {
        if (!ai.key().starts_with(lower.pref(1))) break;
        if (ai.key() <= upper) {
            ++count;
        } else {
            break;
        }
        ai.next();
    }
    return call.push_ll(count);
}

int cmd_ZCARD(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx,argv,argc,ZCARD);
}

enum ops {
    difference = 0,
    intersect = 1,
    onion = 2
};
#if 0
static double rnd(float f) {
	return std::round((double)f * 100000.0) / 100000.0;
}
#endif


/**
 * Is `member` in this ordered set, and at what score?
 *
 * Through the member index, which is what it is for. The set algebra used to ask a
 * different question - it sought the other set at `{set, score}` and checked whether the
 * score sitting there matched - so it answered "does that set hold anything with the same
 * score", and two sets sharing a score looked like a match whatever their members were.
 * That is why an intersection came back looking like a union.
 */
static bool member_score(barch::sharded_store& kstore, const std::string& set,
                         art::value_type member, double& out) {
    composite mq, cq;
    auto container = conversion::convert(art::value_type{set});
    art::value_type mkey = mq.create(art::ts_ordered_map,
                                     {IX_MEMBER, container, conversion::comparable_key(member)});
    art::value_type prefix = cq.create(art::ts_ordered_map, {container}, false);
    bool found = false;
    kstore.with_container_read(art::value_type{set}, [&](const barch::shard_ptr& t) {
        auto n = t->search(mkey);
        if (n.null() || !n.is_leaf) return;
        auto l = n.const_leaf();
        if (l->is_tomb() || l->deleted() || l->expired()) return;
        // the index holds the score key, and the score is the component after the name
        auto sk = l->get_value();
        if (sk.size < prefix.size + numeric_key_size) return;
        out = conversion::enc_bytes_to_dbl(sk.sub(prefix.size, numeric_key_size));
        found = true;
    });
    return found;
}

/** every member of one ordered set, with its score */
static void each_member(barch::sharded_store& kstore, const std::string& set,
                        const std::function<void(art::value_type, double)>& cb) {
    composite lq;
    auto container = conversion::convert(art::value_type{set});
    art::value_type lower = lq.create(art::ts_ordered_map, {container});
    kstore.with_container_read(art::value_type{set}, [&](const barch::shard_ptr& t) {
        for (art::iterator i(t, lower); i.ok(); i.next()) {
            auto v = i.key();
            if (!v.starts_with(lower.pref(1))) break;
            if (v.size < lower.size + numeric_key_size) continue;
            const art::leaf *l = i.l();
            if (!l || l->is_tomb() || l->deleted() || l->expired()) continue;
            auto encoded_number = v.sub(lower.size, numeric_key_size);
            cb(v.sub(lower.size + numeric_key_size),
               conversion::enc_bytes_to_dbl(encoded_number));
        }
    });
}

/**
 * ZUNION, ZINTER and ZDIFF, and the STORE and CARD forms of them.
 *
 * One member of the result is one member of the inputs, and its score is what AGGREGATE
 * says to do with the scores it had in each input it appeared in, after each of those was
 * multiplied by that input's WEIGHT. Both of those used to be wrong in the same way: the
 * weight was indexed by how far through the first set the walk had got rather than by
 * which set the score came from, and only the first set's score was ever used, so the
 * aggregate had nothing to aggregate.
 *
 * A union has to walk every input, not just the first. That is why it was left unfinished -
 * the shape of the old loop could not express it.
 */
static int ZOPER(
    caller& call,
    const arg_t& argv,
    ops operate,
    art::value_type store = {},
    bool card = false,
    bool removal = false,
    const char *named = "zunion") {

    // three is enough: a count and one input. It used to want four, so a single input set
    // - which redis allows and its tests use - was refused as a wrong argument count
    if (argv.size() < 3)
        return call.wrong_arity();
    art::zops_spec spec(argv);

    if (spec.parse_options() != call.ok()) {
        if (spec.bad_limit) {
            return call.push_error("LIMIT can't be negative");
        }
        if (spec.bad_weight) {
            return call.push_error("weight value is not a float");
        }
        if (spec.no_keys) {
            return call.push_error(("at least 1 input key is needed for '"
                                    + std::string(named) + "' command").c_str());
        }
        return call.syntax_error();
    }
    if (spec.keys.empty()) {
        return call.push_error(("at least 1 input key is needed for '"
                                + std::string(named) + "' command").c_str());
    }
    // a STORE form writes a set rather than answering one, so it has nowhere to put the
    // scores WITHSCORES asks for - redis calls that a syntax error and its tests check it
    if (!store.empty() && spec.has_withscores) {
        return call.syntax_error();
    }
    barch::sharded_store kstore(call.kspace());

    auto weight_of = [&](size_t which) -> double {
        return which < spec.weight_values.size() ? spec.weight_values[which] : 1.0;
    };
    // an infinite score times a zero weight is NaN, and redis keeps the convention that
    // the answer is 0 rather than storing the NaN - `if (isnan(score)) score = 0` at both
    // the union walk and the intersection walk. A NaN in the store is worse than a wrong
    // number: it is not equal to itself, so it sorts unpredictably and never compares
    // equal to anything a later range asks for
    auto weighted = [&](double score, size_t which) -> double {
        double w = score * weight_of(which);
        return std::isnan(w) ? 0.0 : w;
    };
    auto combine = [&](double have, double add, size_t seen) -> double {
        switch (spec.aggr) {
            case art::zops_spec::min: return seen ? std::min(have, add) : add;
            case art::zops_spec::max: return seen ? std::max(have, add) : add;
            default: {                                  // sum, and the default
                if (!seen) return add;
                // +inf and -inf add to NaN. Same convention, same reason
                double total = have + add;
                return std::isnan(total) ? 0.0 : total;
            }
        }
    };

    // member bytes to the score it has earned so far, and how many inputs it came from.
    // the encoded member is the identity here, exactly as it is in the store.
    // Move large snapshots and results to managed scratch storage.
    struct acc { double score{}; size_t seen{}; };
    static constexpr size_t spill_threshold = 4096;
    static constexpr size_t spill_bytes_threshold = 1u << 20; // 1 MiB cap per active worker - TODO 1089
    auto encode_acc = [](const acc& a) -> std::string {
        std::string s(sizeof(acc), '\0');
        std::memcpy(s.data(), &a, sizeof(acc));
        return s;
    };
    auto decode_acc = [](const std::string& s) -> acc {
        acc a{};
        if (s.size() >= sizeof(acc)) {
            std::memcpy(&a, s.data(), sizeof(acc));
        }
        return a;
    };
    // IEEE-754 order-preserving 8-byte big-endian key prefix so scratch::map's
    // bytewise iteration yields exact (score, member) order without a heap sort.
    auto score_sort_key = [](double score, const std::string& id) -> std::string {
        if (score == 0.0) score = 0.0; // normalize -0.0 to +0.0
        uint64_t u = 0;
        std::memcpy(&u, &score, sizeof(u));
        u = (u & (1ull << 63)) ? ~u : (u ^ (1ull << 63));
        std::string out;
        out.reserve(8 + id.size());
        for (int shift = 56; shift >= 0; shift -= 8) {
            out.push_back(static_cast<char>((u >> shift) & 0xffu));
        }
        out.append(id);
        return out;
    };

    barch::work::charge member_strings(barch::work::shared_current(), 0);
    heap::map<std::string, acc> gathered;
    size_t gathered_bytes = 0;
    std::optional<barch::scratch::map<std::string, std::string>> spilled;

    auto ensure_spilled = [&]() {
        if (spilled) return;
        spilled.emplace();
        for (const auto& [k, v] : gathered) {
            spilled->set(k, encode_acc(v));
        }
        decltype(gathered){}.swap(gathered);
        member_strings.resize(0);
        gathered_bytes = 0;
    };
    auto should_spill = [&](size_t next_key_bytes) -> bool {
        return gathered.size() >= spill_threshold
            || gathered_bytes + next_key_bytes + sizeof(acc) >= spill_bytes_threshold;
    };
    auto put_acc = [&](const std::string& id, const acc& a) {
        if (!spilled && should_spill(id.size())) {
            ensure_spilled();
        }
        if (spilled) {
            spilled->set(id, encode_acc(a));
        } else {
            const auto prior = member_strings.size();
            member_strings.resize(prior + barch::work::string_bytes(id.size()));
            auto [it, inserted] = gathered.insert_or_assign(id, a);
            if (!inserted) member_strings.resize(prior);
            if (inserted) gathered_bytes += id.size() + sizeof(acc);
        }
    };
    auto note = [&](art::value_type member, double score, size_t which) {
        barch::work::charge temporary(barch::work::shared_current(), barch::work::string_bytes(member.size));
        std::string id(member.chars(), member.size);
        if (spilled) {
            auto cur = spilled->get(id);
            if (!cur) {
                spilled->set(id, encode_acc(acc{weighted(score, which), 1}));
            } else {
                acc a = decode_acc(*cur);
                a.score = combine(a.score, weighted(score, which), a.seen);
                ++a.seen;
                spilled->set(id, encode_acc(a));
            }
            return;
        }
        auto it = gathered.find(id);
        if (it == gathered.end()) {
            if (should_spill(id.size())) {
                ensure_spilled();
                spilled->set(id, encode_acc(acc{weighted(score, which), 1}));
            } else {
                gathered_bytes += id.size() + sizeof(acc);
                member_strings.resize(member_strings.size() + barch::work::string_bytes(id.size()));
                gathered[id] = acc{weighted(score, which), 1};
            }
        } else {
            it->second.score = combine(it->second.score, weighted(score, which), it->second.seen);
            ++it->second.seen;
        }
    };

    long long cardinality = 0;
    if (operate == onion) {
        for (size_t k = 0; k < spec.keys.size(); ++k) {
            each_member(kstore, spec.keys[k], [&](art::value_type m, double sc) {
                note(m, sc, k);
            });
        }
    } else {
        // intersection and difference are both decided by the first set's members.
        // They're copied out first, so the first set's lock is gone before another
        // set is looked up. Looking them up from inside each_member held one set's
        // read lock while waiting for another's, and with writers queued on both
        // shards two of these in opposite orders waited on each other - TODO 468
        barch::work::charge first_strings(barch::work::shared_current(), 0);
        heap::std_vector<zrange_row> first;
        std::optional<barch::scratch::map<std::string, uint64_t>> snapshot;
        size_t first_bytes = 0;
        each_member(kstore, spec.keys[0], [&](art::value_type m, double sc) {
            first_bytes += m.size + sizeof(zrange_row);
            if (!snapshot && (first.size() >= spill_threshold || first_bytes >= spill_bytes_threshold)) {
                snapshot.emplace();
                for (const auto& [id, score] : first)
                    snapshot->set(id, std::bit_cast<uint64_t>(score));
                decltype(first){}.swap(first);
                first_strings.resize(0);
            }
            if (snapshot) {
                snapshot->set(m.to_string(), std::bit_cast<uint64_t>(sc));
                return;
            }
            first_strings.resize(first_strings.size() + barch::work::string_bytes(m.size));
            first.emplace_back(std::string(m.chars(), m.size), sc);
        });
        auto consider = [&](const std::string& id, double sc) {
            art::value_type m{id};
            size_t found = 0;
            double total = weighted(sc, 0);
            size_t seen = 1;
            for (size_t k = 1; k < spec.keys.size(); ++k) {
                double other = 0;
                if (member_score(kstore, spec.keys[k], m, other)) {
                    ++found;
                    total = combine(total, weighted(other, k), seen);
                    ++seen;
                }
            }
            bool keep = (operate == intersect) ? (found == spec.keys.size() - 1)
                                               : (found == 0);
            if (keep) {
                if (card) ++cardinality;
                else put_acc(id, acc{total, seen});
            }
        };
        if (snapshot) {
            for (const auto& [id, bits] : *snapshot) consider(id, std::bit_cast<double>(bits));
        } else {
            for (const auto& [id, score] : first) consider(id, score);
        }
    }

    const size_t total_count = spilled ? spilled->size() : gathered.size();
    if (card) {
        long long n = cardinality;
        if (spec.limit > 0 && n > spec.limit) n = spec.limit;
        return call.push_ll(n);
    }

    // redis answers these in score order, and by member where scores tie.
    // On the small path we sort lightweight pointers into `gathered` (no duplicate
    // string copies). On the spilled path we order through a second scratch::map.
    auto emit_or_store = [&](auto&& for_each_sorted) -> int {
        if (store.empty()) {
            const bool flat_scores = spec.has_withscores && call.get_protocol() < 3;
            call.start_sized_array(total_count * (flat_scores ? 2 : 1));
            for_each_sorted([&](art::value_type id, double sc) {
                if (spec.has_withscores) call.start_pair();   // TODO 948
                call.push_encoded_key(id);
                if (spec.has_withscores) {
                    call.push_double(sc);
                    call.end_pair();
                }
            });
            call.end_array();
            return call.ok();
        }
        // the destination is replaced, not added to, which is what redis does with it.
        // The inputs were read above, each under its own lock and none of them still
        // held, so this is the only lock taken here. Clearing and filling happen under
        // it together - TODO 463
        if (barch::work::checking()) {
            // room for a member key and a score key per member before the old
            // destination is cleared - TODO 1104
            uint64_t bytes = 0;
            for_each_sorted([&](art::value_type id, double) {
                bytes += 2 * (id.size + sizeof(double) + 16);
            });
            barch::work::need(bytes);
        }
        auto t = kstore.write_locked(store);
        store_ordered(t, store, for_each_sorted);
        (void) removal;
        return call.push_ll((long long) total_count);
    };

    if (!spilled) {
        heap::std_vector<std::pair<const std::string*, double>> ordered;
        ordered.reserve(gathered.size());
        for (const auto& [id, a] : gathered) {
            ordered.emplace_back(&id, a.score);
        }
        std::sort(ordered.begin(), ordered.end(),
            [](const auto& a, const auto& b) {
                if (a.second != b.second) return a.second < b.second;
                return *a.first < *b.first;
            });
        return emit_or_store([&](auto&& fn) {
            for (const auto& [idp, sc] : ordered) fn(art::value_type{*idp}, sc);
        });
    }

    barch::scratch::map<std::string, std::string> sorted;
    for (auto [id, raw] : *spilled) {
        acc a = decode_acc(raw);
        std::string score_bytes(sizeof(double), '\0');
        std::memcpy(score_bytes.data(), &a.score, sizeof(double));
        sorted.set(score_sort_key(a.score, id), score_bytes);
    }
    spilled->clear();
    return emit_or_store([&](auto&& fn) {
        for (auto [sk, score_bytes] : sorted) {
            double sc = 0.0;
            if (score_bytes.size() >= sizeof(double)) {
                std::memcpy(&sc, score_bytes.data(), sizeof(double));
            }
            fn(art::value_type{sk}.sub(8), sc);
        }
    });
}

extern "C"
int ZDIFF(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    try {
        return ZOPER(call, argv, difference, {}, false, false, "zdiff");
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
    }
    return call.push_error("internal error");
}

int cmd_ZDIFF(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZDIFF);
}
extern "C"
int ZDIFFSTORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    // argv[1] was read before anything checked there was an argv[1], so calling this
    // bare answered with small_vector's `at()` rather than a wrong arity
    if (argv.size() < 4)
        return call.wrong_arity();
    auto member = argv[1];
    if (member.empty())
        return call.push_error("syntax error");
    arg_t narg;
    std::copy(++argv.begin(), argv.end(), std::back_inserter(narg));
    return ZOPER(call, narg, difference, member, false, false, "zdiffstore");
}

int cmd_ZDIFFSTORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZDIFFSTORE);
}
extern "C"
int ZINTERSTORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    // argv[1] was read before anything checked there was an argv[1], so calling this
    // bare answered with small_vector's `at()` rather than a wrong arity
    if (argv.size() < 4)
        return call.wrong_arity();
    auto member = argv[1];
    if (member.empty())
        return call.push_error("syntax error");
    arg_t narg;
    std::copy(++argv.begin(), argv.end(), std::back_inserter(narg));
    return ZOPER(call, narg, intersect, member, false, false, "zinterstore");
}

int cmd_ZINTERSTORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZINTERSTORE);
}
/**
 * ZRANDMEMBER key [count [WITHSCORES]]
 *
 * HRANDFIELD over an ordered set, and it follows it closely (DONE 54): no count answers
 * one member, a positive count answers that many distinct ones, a negative count answers
 * exactly that many and allows repeats. The same bound applies for the same reason - the
 * whole reply is built before it is sent, so a magnitude past a million is refused rather
 * than attempted.
 */
/**
 * ZREMRANGEBYSCORE key min max - remove every member whose score falls in the range.
 *
 * Both ends are inclusive, and each member has two keys to remove: the score ordered one
 * and its entry in the member index. Removing while walking would invalidate the iterator,
 * so the range is collected first and the run is the size of what is being removed rather
 * than the size of the set.
 */
extern "C"
int ZREMRANGEBYSCORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 4)
        return call.wrong_arity();
    if (key_ok(argv[1]) != 0)
        return call.push_null();
    // `(1` is an exclusive bound here exactly as it is for ZCOUNT and ZRANGEBYSCORE.
    // The bounds were read with read_score, which refuses the paren outright, so every
    // exclusive ZREMRANGEBYSCORE answered "min or max is not a float". See DONE 119
    std::string min_s(argv[2].chars(), argv[2].size);
    std::string max_s(argv[3].chars(), argv[3].size);
    bool open_min = false, open_max = false;
    if (!min_s.empty() && min_s[0] == '(') { open_min = true; min_s.erase(0, 1); }
    if (!max_s.empty() && max_s[0] == '(') { open_max = true; max_s.erase(0, 1); }
    double lo = 0, hi = 0;
    if (!read_score(art::value_type{min_s}, lo) || !read_score(art::value_type{max_s}, hi)) {
        return call.push_error("min or max is not a float");
    }
    barch::sharded_store kstore(call.kspace());
    if (barch::kind_of(kstore, argv[1]) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }
    // one write lock for the walk and the removal, so nothing can change a score
    // between reading it and removing the member. It used to read through
    // each_member and member_score, each under its own read lock, and then remove
    // with no lock at all - TODO 463. Those two lock the set themselves, so under
    // this lock the walk is done here, the way ZREMRANGEBYRANK does it
    auto t = kstore.write_locked(argv[1]);
    auto container = conversion::convert(argv[1]);
    query lq, pq;
    auto lower = lq->create(art::ts_ordered_map, {container});
    auto prefix = pq->create(art::ts_ordered_map, {container}, false);
    struct scored { std::string score, member; };
    heap::std_vector<scored> doomed;
    for (art::iterator ai(t, lower); ai.ok(); ai.next()) {
        auto v = ai.key();
        if (!v.starts_with(prefix)) break;
        if (v.size <= prefix.size + numeric_key_size) continue;
        const art::leaf *l = ai.l();
        if (!l || l->is_tomb() || l->deleted() || l->expired()) continue;
        auto enc = v.sub(prefix.size, numeric_key_size);
        double sc = conversion::enc_bytes_to_dbl(enc);
        if (sc < lo || sc > hi) continue;
        if (open_min && sc == lo) continue;
        if (open_max && sc == hi) continue;
        auto mem = v.sub(prefix.size + numeric_key_size,
                         v.size - prefix.size - numeric_key_size);
        // room for this entry before it is copied. Nothing is removed until all are
        // collected, so a refusal here changes nothing - TODO 1105
        barch::work::need(sizeof(scored) + barch::work::string_bytes(enc.size) +
                          barch::work::string_bytes(mem.size));
        doomed.push_back({std::string(enc.chars(), enc.size),
                          std::string(mem.chars(), mem.size)});
    }
    long long removed = 0;
    for (const auto& d : doomed) {
        composite score_key, member_key;
        art::value_type sc{d.score};
        art::value_type mem{d.member};
        score_key.create(art::ts_ordered_map, {container, sc, mem});
        member_key.create(art::ts_ordered_map, {IX_MEMBER, container, mem});
        remove_ordered(t, score_key, member_key);
        ++removed;
    }
    return call.push_ll(removed);
}
int cmd_ZREMRANGEBYSCORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREMRANGEBYSCORE);
}

extern "C"
int ZRANDMEMBER(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 2 || argv.size() > 4)
        return call.wrong_arity();
    if (key_ok(argv[1]) != 0)
        return call.push_null();
    bool counted = argv.size() > 2;
    long long count = 1;
    if (counted && !conversion::to_ll(argv[2], count)) {
        return call.push_error("value is not an integer or out of range");
    }
    bool with_scores = false;
    if (argv.size() == 4) {
        std::string opt(argv[3].chars(), argv[3].size);
        for (auto& ch : opt) ch = (char) toupper(ch);
        if (opt != "WITHSCORES") return call.syntax_error();
        with_scores = true;
    }
    if (count < -std::numeric_limits<long long>::max()
        || (with_scores && count < -(std::numeric_limits<long long>::max() / 2))
        || count < -1000000) {
        return call.push_error("value is out of range");
    }
    barch::sharded_store kstore(call.kspace());
    if (barch::kind_of(kstore, argv[1]) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }
    std::string set(argv[1].chars(), argv[1].size);
    heap::std_vector<std::string> members;
    heap::std_vector<double> scores;
    each_member(kstore, set, [&](art::value_type m, double sc) {
        members.emplace_back(m.chars(), m.size);
        scores.push_back(sc);
    });
    auto emit = [&](size_t ix) {
        if (with_scores) call.start_pair();   // TODO 948
        call.push_encoded_key(art::value_type{members[ix]});
        if (with_scores) {
            call.push_double(scores[ix]);
            call.end_pair();
        }
    };
    if (members.empty()) {
        if (!counted) return call.push_null();
        call.start_array();
        call.end_array();
        return call.ok();
    }
    if (!counted) {
        call.push_encoded_key(art::value_type{members[std::rand() % members.size()]});
        return call.ok();
    }
    call.start_array();
    if (count < 0) {
        for (long long i = 0; i < -count; ++i) emit(std::rand() % members.size());
    } else {
        heap::std_vector<size_t> order;
        for (size_t i = 0; i < members.size(); ++i) order.push_back(i);
        for (size_t i = order.size(); i > 1; --i) {
            std::swap(order[i - 1], order[std::rand() % i]);
        }
        size_t want = std::min<size_t>((size_t) count, order.size());
        for (size_t i = 0; i < want; ++i) emit(order[i]);
    }
    call.end_array();
    return call.ok();
}
int cmd_ZRANDMEMBER(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZRANDMEMBER);
}

/**
 * ZSCORE key member, and ZMSCORE key member [member ...]
 *
 * The score a member holds, or nil when the set or the member is not there - which is the
 * one question the member index answers directly, so neither walks the set.
 */
extern "C"
int ZSCORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 3)
        return call.wrong_arity();
    if (key_ok(argv[1]) != 0)
        return call.push_null();
    barch::sharded_store kstore(call.kspace());
    if (barch::kind_of(kstore, argv[1]) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }
    std::string set(argv[1].chars(), argv[1].size);
    auto wanted = conversion::convert(argv[2]);
    double score = 0;
    if (!member_score(kstore, set, wanted.get_value(), score)) {
        return call.push_null();
    }
    return call.push_double(score);
}
int cmd_ZSCORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZSCORE);
}
extern "C"
int ZMSCORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 3)
        return call.wrong_arity();
    if (key_ok(argv[1]) != 0)
        return call.push_null();
    barch::sharded_store kstore(call.kspace());
    if (barch::kind_of(kstore, argv[1]) == barch::key_kind::string) {
        return call.push_error(barch::wrong_type_message());
    }
    std::string set(argv[1].chars(), argv[1].size);
    call.start_array();
    for (size_t i = 2; i < argv.size(); ++i) {
        auto wanted = conversion::convert(argv[i]);
        double score = 0;
        if (member_score(kstore, set, wanted.get_value(), score)) {
            call.push_double(score);
        } else {
            call.push_null();
        }
    }
    call.end_array();
    return call.ok();
}
int cmd_ZMSCORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZMSCORE);
}

/**
 * ZSCAN key cursor [MATCH pattern] [COUNT n] [NOSCORES] - TODO 951
 *
 * HSCAN's contract over one ordered set: a full iteration reports every member that
 * is there throughout it, repeats are allowed, and COUNT is a hint about the work.
 *
 * It walks the member index, which is ordered by name, not the score keys. A score
 * change moves a member's score key but not its index entry. Walking scores, a member
 * whose score dropped behind the saved key was never reported. The index entry holds
 * the score key, so the score and the member come from there, as member_score reads.
 *
 * The reply is flat under both protocols, and a score is a bulk string under both, as
 * Redis and Valkey send it. scan_page_core.h decides where a page ends.
 */
extern "C"
int ZSCAN(caller& call, const arg_t& argv) {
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
    bool noscores = false;
    std::string match;
    for (size_t i = 3; i < argv.size(); ++i) {
        std::string opt(argv[i].chars(), argv[i].size);
        for (auto& ch : opt) ch = (char) toupper(ch);
        if (opt == "NOSCORES") {
            noscores = true;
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
    // where to resume: the saved index key if this cursor has one, the prefix otherwise
    std::string from;
    if (cursor && !cursor->buffer.empty()) {
        from.assign((const char*) cursor->buffer.data(), cursor->buffer.size());
    }

    heap::std_vector<std::string> members;
    heap::std_vector<double> scores;
    std::string next;
    bool complete = true;
    store.with_container_read(argv[1], [&](const barch::shard_ptr& t) {
        composite iq, sq;
        auto container = conversion::convert(n);
        art::value_type prefix = iq.create(art::ts_ordered_map, {IX_MEMBER, container}, false);
        art::value_type score_prefix = sq.create(art::ts_ordered_map, {container}, false);
        art::value_type start = from.empty() ? prefix : art::value_type{from};
        art::node_ptr lb = t->lower_bound(start);
        if (lb.null() || !lb.is_leaf) return;
        barch::scan_page_core::page page(count);
        for (art::iterator i(t, lb.const_leaf()->get_key()); i.ok(); i.next()) {
            auto k = i.key();
            if (!k.starts_with(prefix)) return;
            const art::leaf *l = i.l();
            if (!l || l->is_tomb() || l->deleted() || l->expired()) continue;
            auto sk = l->get_value();
            if (sk.size < score_prefix.size + numeric_key_size) continue;
            const auto member = sk.sub(score_prefix.size + numeric_key_size);
            const auto cost = sizeof(std::string) + member.size + (noscores ? 0 : sizeof(double));
            if (page.at(cost) == barch::scan_page_core::step::resume) {
                // more to come: the next page starts at this key
                next.assign(k.chars(), k.size);
                complete = false;
                return;
            }
            if (!match.empty()) {
                // the member is still encoded; give it a composite lead so the key
                // renderer gives the text back, as HSCAN does
                std::string decodable;
                decodable.push_back((char) art::tcomposite);
                decodable.push_back('\x01');
                decodable.append(member.chars(), member.size);
                std::string text = encoded_key_as_string(art::value_type{decodable});
                if (1 != glob::stringmatchlen(art::value_type{match}, art::value_type{text}, 0)) {
                    continue;
                }
            }
            members.emplace_back(member.chars(), member.size);
            if (!noscores) scores.emplace_back(conversion::enc_bytes_to_dbl(sk.sub(score_prefix.size, numeric_key_size)));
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
    call.start_sized_array(members.size() + scores.size());
    for (size_t x = 0; x < members.size(); ++x) {
        call.push_encoded_key(art::value_type{members[x]});
        if (!noscores) {
            call.push_string(fmt::format("{}", scores[x]));
        }
    }
    call.end_array();
    return call.ok();
}
extern "C"
int ZUNION(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return ZOPER(call, argv, onion, {}, false, false, "zunion");
}
int cmd_ZUNION(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZUNION);
}
extern "C"
int ZUNIONSTORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    auto dest = argv[1];
    if (dest.empty())
        return call.push_error("syntax error");
    arg_t narg;
    std::copy(++argv.begin(), argv.end(), std::back_inserter(narg));
    return ZOPER(call, narg, onion, dest, false, false, "zunionstore");
}
int cmd_ZUNIONSTORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZUNIONSTORE);
}
extern "C"
int ZINTERCARD(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return ZOPER(call, argv, intersect, {"#",1}, true, false, "zintercard");
}

int cmd_ZINTERCARD(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZINTERCARD);
}
extern "C"
int ZINTER(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    try {
        return ZOPER(call, argv, intersect, {}, false, false, "zinter");
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
    }
    return call.push_error("internal error");
}

int cmd_ZINTER(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZINTER);
}
static bool refuse_if_not_zset(caller& call, barch::sharded_store& store, art::value_type name) {
    if (barch::kind_of(store, name) == barch::key_kind::string) {
        call.push_error(barch::wrong_type_message());
        return true;
    }
    auto held = barch::kind_of_container(store, name);
    if (held != barch::container_kind::none && held != barch::container_kind::ordered_map) {
        call.push_error(barch::wrong_type_message());
        return true;
    }
    return false;
}

struct zpopped {
    std::string member;
    std::string score;
    // the two keys to remove: the score ordered key and the member index
    std::string key, index;
};

/*
 * Visit up to count members of one set, smallest or largest first, and change
 * nothing. f gets each score key and returns false to stop.
 *
 * Each step opens a new iterator on the key just seen and steps once, as the
 * old pop did with one iterator per member. Going down leans on previous(),
 * which was wrong on node48 and node256 until TODO 1117: ZPOPMAX of 600 gave
 * w599 five times. test/zpopmaxtest.py covers each node type.
 */
template<class F>
static void walk_zpop(const barch::shard_ptr& t, art::value_type lower, art::value_type upper,
                      bool want_max, int64_t count, F&& f) {
    heap::vector<uint8_t> at;
    for (int64_t n = 0; n < count; ++n) {
        art::iterator i(t, n ? art::value_type{at.data(), at.size()} : (want_max ? upper : lower));
        if (want_max) {
            // the first iterator sits past the set, or nowhere when the set is last
            if (!n && !i.ok()) i.last();
            else i.previous();
        } else if (n) {
            i.next();
        }
        if (!i.ok()) break;
        auto v = i.key();
        if (!v.starts_with(lower) || v.size < lower.size + numeric_key_size) break;
        if (!f(v)) break;
        at.assign(v.bytes, v.bytes + v.size);
    }
}

/**
 * copy up to count members from one set already locked on t. false when it was empty
 *
 * A pop copies, replies, makes room for the reply, then removes with remove_popped.
 * The first three can run out of memory and change nothing. The removes only free,
 * and a free does not fail. The pop used to remove before it replied, so a failed
 * reply lost the members - TODO 1117, 1118.
 */
static bool zmpop_one(const barch::shard_ptr& t, art::value_type name,
                      bool want_max, int64_t count,
                      heap::std_vector<zpopped>& out) {
    auto container = conversion::convert(name);
    query lq, uq;
    auto lower = lq->create(art::ts_ordered_map, {container}, false);
    auto upper = uq->create(art::ts_ordered_map, {container, art::ts_end});
    const size_t start = out.size();
    walk_zpop(t, lower, upper, want_max, count, [&](art::value_type v) {
        auto encoded_number = v.sub(lower.size, numeric_key_size);
        auto member = v.sub(lower.size + numeric_key_size);
        zpopped one;
        one.member.assign(member.chars(), member.size);
        one.score.assign(encoded_number.chars(), encoded_number.size);
        one.key.assign(v.chars(), v.size);
        composite member_key;
        auto ix = member_key.create(art::ts_ordered_map,
                                    {IX_MEMBER, container, art::value_type{one.member}});
        one.index.assign(ix.chars(), ix.size);
        out.push_back(std::move(one));
        return true;
    });
    return out.size() > start;
}

/** remove what zmpop_one copied, once its reply is made - TODO 1118 */
static void remove_popped(caller& call, const barch::shard_ptr& t, const heap::std_vector<zpopped>& popped) {
    call.reply_room();
    // the index first, then the score key: ZPOPMIN used to leave the index behind
    for (auto& one : popped) {
        t->remove(art::value_type{one.index});
        t->remove(art::value_type{one.key});
    }
}

/*
 * The bytes zmpop_one copies out for up to count members, reserved before it removes
 * any - TODO 1105. It walks the same members as the pop and only reads. The woken
 * callbacks don't call it: nothing there catches a throw.
 */
static void need_for_zpop(const barch::shard_ptr& t, art::value_type name,
                          bool want_max, int64_t count) {
    if (!barch::work::checking()) [[likely]]
        return;
    auto container = conversion::convert(name);
    query lq, uq;
    auto lower = lq->create(art::ts_ordered_map, {container}, false);
    auto upper = uq->create(art::ts_ordered_map, {container, art::ts_end});
    uint64_t bytes = 0;
    walk_zpop(t, lower, upper, want_max, count, [&](art::value_type v) {
        auto member = v.sub(lower.size + numeric_key_size);
        composite member_key;
        auto ix = member_key.create(art::ts_ordered_map, {IX_MEMBER, container, member});
        bytes += sizeof(zpopped) +
                 barch::work::string_bytes(member.size) +
                 barch::work::string_bytes(numeric_key_size) +
                 barch::work::string_bytes(v.size) +
                 barch::work::string_bytes(ix.size);
        return true;
    });
    barch::work::need(bytes);
}

// whether zmpop_one would find a member, taking nothing
static bool zset_has_items(const barch::shard_ptr& t, art::value_type name) {
    auto container = conversion::convert(name);
    query lq;
    auto lower = lq->create(art::ts_ordered_map, {container}, false);
    art::iterator i(t, lower);
    if (!i.ok()) return false;
    const auto v = i.key();
    return v.starts_with(lower) && v.size >= lower.size + numeric_key_size;
}

/*
 * A parked pop's look once its session is on the keys' lists of waiters - TODO 879.
 * The command looks, lets its shard go, and is only registered after. A ZADD in
 * between found nobody to wake, and the pop waited with the member there. So a set
 * with a member wakes its first waiter here, as the ZADD would have. An empty one
 * wakes nobody, so a waiter that parks again can't spin.
 */
static std::function<void()> zset_recheck(const barch::key_space_ptr& spc, const caller::keys_t& blocks) {
    heap::std_vector<std::string> names;
    for (const auto& b : blocks)
        names.push_back(b.key);
    return [spc, names]() {
        try {
            barch::sharded_store st(spc);
            for (const auto& n : names) {
                art::value_type name{n};
                auto one = st.write_locked(name);
                if (zset_has_items(one.ptr(), name))
                    one.ptr()->call_unblock(n);
            }
        } catch (const std::exception&) {
            // a look it can't take wakes nobody. The next ZADD still does
        }
    };
}

/**
 * ZPOPMIN key [count] and ZPOPMAX key [count].
 *
 * The reply is member, score, member, score - which is redis's order and not the
 * order this used to answer in. Under RESP3 a pop with a count nests each pair.
 *
 * Removal goes through `zmpop_one`, the same helper ZMPOP uses, because these two had
 * their own loop that removed the score-ordered key with `i.remove()` and left the member
 * index behind. A member popped and then added again met a stale index. See DONE 118.
 */
static int zpop_flat(caller& call, const arg_t& argv, bool want_max) {
    if (argv.size() < 2 || argv.size() > 3)
        return call.wrong_arity();
    auto k = argv[1];
    if (key_ok(k) != 0)
        return call.push_null();
    barch::sharded_store kstore(call.kspace());
    // type before the count: `ZPOPMIN k 0` on a string is WRONGTYPE, not an empty array
    if (refuse_if_not_zset(call, kstore, k)) return 0;
    long long count = 1;
    if (argv.size() == 3) {
        // `call.ok() != to_ll(...)` is what ZPOPMIN used to write, and to_ll answers a
        // bool while ok() is zero - so a count that parsed cleanly compared unequal and
        // every ZPOPMIN with a count was an error. ZPOPMAX had it right
        // redis says the same thing about a word and about a negative number here -
        // both are "not a count" - and a count of 0 is an empty array, not an error
        if (!conversion::to_ll(argv[2], count) || count < 0) {
            return call.push_error("value is out of range, must be positive");
        }
    }
    heap::std_vector<zpopped> popped;
    auto t = kstore.write_locked(k);
    need_for_zpop(t.ptr(), k, want_max, count);
    zmpop_one(t, k, want_max, count, popped);
    // with a count it is a list of pairs, which RESP3 nests; without, one flat
    // pair - TODO 948
    const bool list = argv.size() == 3;
    call.start_array();
    for (const auto& one : popped) {
        call.start_pair(list);
        call.push_encoded_key(art::value_type{one.member});
        push_score_key(call, art::value_type{one.score});
        call.end_pair(list);
    }
    call.end_array();
    remove_popped(call, t, popped);
    return call.ok();
}

extern "C"
int ZPOPMIN(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return zpop_flat(call, argv, false);
}
int cmd_ZPOPMIN(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZPOPMIN);
}
extern "C"
int ZPOPMAX(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return zpop_flat(call, argv, true);
}

int cmd_ZPOPMAX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZPOPMAX);
}

static void reply_zmpop(caller& call, art::value_type name,
                        const heap::std_vector<zpopped>& popped) {
    call.start_array();
    call.push_vt(name);
    call.start_array();
    for (const auto& one : popped) {
        call.start_array();
        call.push_encoded_key(art::value_type{one.member});
        push_score_key(call, art::value_type{one.score});
        call.end_array();
    }
    call.end_array();
    call.end_array();
}

static void reply_bzpop(caller& call, art::value_type name, const zpopped& one) {
    call.start_array();
    call.push_vt(name);
    call.push_encoded_key(art::value_type{one.member});
    push_score_key(call, art::value_type{one.score});
    call.end_array();
}

/**
 * ZMPOP numkeys key [key ...] MIN|MAX [COUNT n]
 * BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT n]
 *
 * Pop from the first of several sets that has anything. Removal takes both keys -
 * the score-ordered one and the member index - which is what ZREM does and what
 * ZPOPMIN/ZPOPMAX still do not. The blocking form uses parse_block_timeout.
 */
static int zmpop(caller& call, const arg_t& argv, bool blocking) {
    const size_t numkeys_idx = blocking ? 2 : 1;
    if (argv.size() < numkeys_idx + 3) {
        return call.wrong_arity();
    }
    if (blocking && call.has_blocks()) {
        return call.push_error("block already set");
    }
    uint64_t time_out = 0;
    if (blocking && !parse_block_timeout(call, argv[1], time_out)) {
        return 0;
    }
    long long numkeys = 0;
    if (!conversion::to_ll(argv[numkeys_idx], numkeys) || numkeys < 1) {
        return call.push_error("numkeys should be greater than 0");
    }
    const size_t where_idx = numkeys_idx + (size_t) numkeys + 1;
    if (where_idx >= argv.size()) {
        return call.syntax_error();
    }
    std::string where(argv[where_idx].chars(), argv[where_idx].size);
    for (char& ch : where) ch = (char) std::toupper((unsigned char) ch);
    bool want_max = false;
    if (where == "MAX") {
        want_max = true;
    } else if (where != "MIN") {
        return call.syntax_error();
    }
    long long count = 1;
    bool saw_count = false;
    for (size_t i = where_idx + 1; i < argv.size(); ++i) {
        std::string opt(argv[i].chars(), argv[i].size);
        for (char& ch : opt) ch = (char) std::toupper((unsigned char) ch);
        if (!saw_count && opt == "COUNT" && i + 1 < argv.size()) {
            ++i;
            if (!conversion::to_ll(argv[i], count) || count < 1) {
                return call.push_error("count should be greater than 0");
            }
            saw_count = true;
        } else {
            return call.syntax_error();
        }
    }

    barch::sharded_store store(call.kspace());
    for (size_t i = 0; i < (size_t) numkeys; ++i) {
        if (refuse_if_not_zset(call, store, argv[numkeys_idx + 1 + i])) return 0;
    }

    auto spc = call.kspace();
    std::optional<barch::sharded_store::write_guard> space_lock;
    if (numkeys > 1) {
        space_lock = store.lock_space_write();
    }
    caller::keys_t blocks;
    for (size_t i = 0; i < (size_t) numkeys; ++i) {
        auto name = argv[numkeys_idx + 1 + i];
        if (key_ok(name) != 0) {
            return call.push_error("invalid key");
        }
        barch::sharded_store::write_locked_shard one;
        barch::shard_ptr t;
        if (numkeys == 1) {
            one = store.write_locked(name);
            t = one.ptr();
        } else {
            t = spc->get(name);
        }
        heap::std_vector<zpopped> popped;
        need_for_zpop(t, name, want_max, count);
        if (zmpop_one(t, name, want_max, count, popped)) {
            reply_zmpop(call, name, popped);
            remove_popped(call, t, popped);
            return call.ok();
        }
        if (blocking) {
            blocks.emplace_back(name.to_string(), t->get_shard_number());
        }
    }
    if (blocking && !blocks.empty()) {
        call.add_block(blocks, time_out,
            [want_max, count](caller& cc, const caller::keys_t& keys) {
                if (keys.empty()) {
                    cc.push_null();
                    return;
                }
                barch::sharded_store st(cc.kspace());
                for (auto& k : keys) {
                    art::value_type name{k.key};
                    auto t = st.write_locked(name);
                    heap::std_vector<zpopped> popped;
                    if (zmpop_one(t, name, want_max, count, popped)) {
                        reply_zmpop(cc, name, popped);
                        remove_popped(cc, t, popped);
                        return;
                    }
                }
                // woken by a change that left nothing to take - keep waiting rather
                // than answering nil, which only the timeout does
                cc.set_blocks_registered(zset_recheck(cc.kspace(), keys));
                cc.retry_block();
            });
        call.set_blocks_registered(zset_recheck(call.kspace(), blocks));
        return 0;
    }
    return call.push_null();
}
extern "C"
int ZMPOP(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return zmpop(call, argv, false);
}
extern "C"
int BZMPOP(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return zmpop(call, argv, true);
}

/**
 * BZPOPMIN key [key ...] timeout, and BZPOPMAX.
 *
 * The older blocking pop, and the one clients still send. BZMPOP does the same job, but
 * it takes a count, answers a nested array, and reads its timeout first rather than last -
 * so these need their own parse and their own reply, and nothing else. The pop and the
 * waiter are the ones ZMPOP already uses.
 *
 * A key holding something that is not a set is refused rather than waited on. Without
 * that `BZPOPMIN notaset 0` waits for a set that can never arrive, and 0 means forever.
 */
static int bzpop(caller& call, const arg_t& argv, bool want_max) {
    if (argv.size() < 3) {
        return call.wrong_arity();
    }
    if (call.has_blocks()) {
        return call.push_error("block already set");
    }
    uint64_t time_out = 0;
    if (!parse_block_timeout(call, argv.back(), time_out)) {
        return 0;
    }
    const size_t last = argv.size() - 1;   // where the timeout sits, so the keys stop here
    barch::sharded_store store(call.kspace());
    for (size_t i = 1; i < last; ++i) {
        if (key_ok(argv[i]) != 0) {
            return call.push_error("invalid key");
        }
        if (refuse_if_not_zset(call, store, argv[i])) return 0;
    }
    auto spc = call.kspace();
    std::optional<barch::sharded_store::write_guard> space_lock;
    // more than one name means more than one shard, so the whole space is held
    if (last > 2) {
        space_lock = store.lock_space_write();
    }
    caller::keys_t blocks;
    for (size_t i = 1; i < last; ++i) {
        auto name = argv[i];
        barch::sharded_store::write_locked_shard one;
        barch::shard_ptr t;
        if (last == 2) {
            one = store.write_locked(name);
            t = one.ptr();
        } else {
            t = spc->get(name);
        }
        heap::std_vector<zpopped> popped;
        need_for_zpop(t, name, want_max, 1);
        if (zmpop_one(t, name, want_max, 1, popped)) {
            reply_bzpop(call, name, popped.front());
            remove_popped(call, t, popped);
            return call.ok();
        }
        blocks.emplace_back(name.to_string(), t->get_shard_number());
    }
    if (!blocks.empty()) {
        call.add_block(blocks, time_out,
            [want_max](caller& cc, const caller::keys_t& keys) {
                if (keys.empty()) {
                    cc.push_null();
                    return;
                }
                barch::sharded_store st(cc.kspace());
                for (auto& k : keys) {
                    art::value_type name{k.key};
                    auto t = st.write_locked(name);
                    heap::std_vector<zpopped> popped;
                    if (zmpop_one(t, name, want_max, 1, popped)) {
                        reply_bzpop(cc, name, popped.front());
                        remove_popped(cc, t, popped);
                        return;
                    }
                }
                cc.set_blocks_registered(zset_recheck(cc.kspace(), keys));
                cc.retry_block();
            });
        call.set_blocks_registered(zset_recheck(spc, blocks));
        return 0;
    }
    return call.push_null();
}
extern "C"
int BZPOPMIN(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return bzpop(call, argv, false);
}
int cmd_BZPOPMIN(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, BZPOPMIN);
}
extern "C"
int BZPOPMAX(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    return bzpop(call, argv, true);
}
int cmd_BZPOPMAX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, BZPOPMAX);
}
extern "C"
int ZREVRANGE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    if (spec.BYSCORE || spec.BYLEX || spec.has_limit)
        return call.push_error("syntax error");
    spec.REV = true;
    spec.BYLEX = false;
    if (!spec.BYSCORE) {
        return zrange_by_index(call, t, spec);
    }
    return zrange(call, t, spec);
}

int cmd_ZREVRANGE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREVRANGE);
}
// this is deprecated in later redis and can be replaced by range using BYSCORE command
/**
 * A score range bound, as redis reads one: a number, or an exclusive form written with a
 * leading `(`, or the words -inf and +inf. Refusing a bound that is none of those is the
 * point - a caller with a typo used to get an empty reply and no complaint.
 */
static bool score_bound(art::value_type v, double& out) {
    std::string t(v.chars(), v.size);
    if (t.empty()) return false;
    if (t[0] == '(') t.erase(0, 1);
    if (t.empty()) return false;
    return read_score(art::value_type{t}, out);
}

/**
 * A lex range bound. redis requires the leading character to say whether the end is open,
 * so `(a` and `[a` are bounds and a bare `a` is an error, with `-` and `+` meaning the
 * ends of the range.
 */
static bool lex_bound(art::value_type v) {
    if (v.size == 0) return false;
    char c = v.chars()[0];
    if (v.size == 1 && (c == '-' || c == '+')) return true;
    return c == '(' || c == '[';
}

extern "C"
int ZRANGEBYSCORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    if (spec.REV || spec.BYLEX)
        return call.push_error("syntax error");
    double lo = 0, hi = 0;
    if (!score_bound(argv[2], lo) || !score_bound(argv[3], hi)) {
        return call.push_error("min or max is not a float");
    }
    spec.REV = false;
    spec.BYLEX = false;
    return zrange(call, t, spec);
}

int cmd_ZRANGEBYSCORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZRANGEBYSCORE);
}
// also deprecated can be replaced by REVRANGE with BYSCORE arg
extern "C"
int ZREVRANGEBYSCORE(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    spec.REV = true;
    spec.BYLEX = false;
    // by score is in the name, so the index path never applies here - an earlier
    // edit to ZREVRANGE matched this function too and sent 3.01 down it
    spec.BYSCORE = true;
    // the old command takes max then min; the walk is still low to high, then reversed
    std::swap(spec.start, spec.stop);
    return zrange(call, t, spec);
}
int cmd_ZREVRANGEBYSCORE(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREVRANGEBYSCORE);
}
extern "C"
int ZREMRANGEBYLEX(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    spec.REV = false;
    spec.BYLEX = true;
    spec.REMOVE = true;
    return zrange(call, t, spec);
}

int cmd_ZREMRANGEBYLEX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREMRANGEBYLEX);
}
extern "C"
int ZRANGEBYLEX(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    if (!lex_bound(argv[2]) || !lex_bound(argv[3])) {
        return call.push_error("min or max not valid string range item");
    }
    spec.REV = false;
    spec.BYLEX = true;
    return zrange(call, t, spec);
}

int cmd_ZRANGEBYLEX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZRANGEBYLEX);
}
extern "C"
int ZLEXCOUNT(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    if (!lex_bound(argv[2]) || !lex_bound(argv[3])) {
        return call.push_error("min or max not valid string range item");
    }
    spec.REV = false;
    spec.BYLEX = true;
    spec.CARD = true;
    return zrange(call, t, spec);
}
int cmd_ZLEXCOUNT(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZLEXCOUNT);
}
extern "C"
int ZREVRANGEBYLEX(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 4)
        return call.wrong_arity();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    art::zrange_spec spec(argv);
    if (spec.parse_options() != call.ok()) {
        return call.push_error("syntax error");
    }
    spec.REV = true;
    spec.BYLEX = true;
    // max then min, same as ZREVRANGEBYSCORE
    std::swap(spec.start, spec.stop);
    return zrange(call, t, spec);
}

int cmd_ZREVRANGEBYLEX(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREVRANGEBYLEX);
}
extern "C"
/**
 * ZRANK key member [WITHSCORE]
 *
 * redis's ZRANK: the position of one member counting from the lowest score, zero based,
 * and nil when the member is not in the set. It used to take two bounds and answer how
 * many members fell between them, which is a different question - ZFASTRANK still answers
 * that one, in constant time, and is the right command for it. See TODO 38.
 */
int ZRANK(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 3 || argv.size() > 4) {
        return call.wrong_arity();
    }
    bool withscore = false;
    if (argv.size() == 4) {
        auto opt = argv[3].to_string();
        for (auto& ch : opt) ch = (char) toupper((unsigned char) ch);
        if (opt != "WITHSCORE") {
            return call.syntax_error();
        }
        withscore = true;
    }
    auto c = argv[1];
    if (c.empty() || argv[2].empty()) {
        return call.wrong_arity();
    }
    // the member is stored encoded, the same way ZADD writes it - which is why zrange
    // hands it back through push_encoded_key. Comparing the raw argument against the
    // stored bytes never matches
    auto wanted_key = conversion::convert(argv[2]);
    art::value_type wanted = wanted_key.get_value();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.read_locked(c);

    auto container = conversion::convert(c);
    query lq, pq;
    auto lower = lq->create(art::ts_ordered_map, {container});
    auto prefix = pq->create(art::ts_ordered_map, {container}, false);

    int64_t position = 0;
    bool found = false;
    art::value_type score{};
    art::iterator ai(t, lower);
    while (ai.ok()) {
        auto v = ai.key();
        if (!v.starts_with(prefix)) break;
        auto member = v.sub(prefix.size + numeric_key_size);
        if (member == wanted) {
            score = v.sub(prefix.size, numeric_key_size);
            found = true;
            break;
        }
        ++position;
        ai.next();
    }
    if (!found) {
        return call.push_null();
    }
    if (withscore) {
        call.start_array();
        call.push_ll(position);
        push_score_key(call, score);
        call.end_array();
        return call.ok();
    }
    return call.push_ll(position);
}
int cmd_ZRANK(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZRANK);
}

extern "C"
int ZREVRANK(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() < 3 || argv.size() > 4) {
        return call.wrong_arity();
    }
    bool withscore = false;
    if (argv.size() == 4) {
        auto opt = argv[3].to_string();
        for (auto& ch : opt) ch = (char) toupper((unsigned char) ch);
        if (opt != "WITHSCORE") {
            return call.syntax_error();
        }
        withscore = true;
    }
    auto c = argv[1];
    if (c.empty() || argv[2].empty()) {
        return call.wrong_arity();
    }
    auto wanted_key = conversion::convert(argv[2]);
    art::value_type wanted = wanted_key.get_value();
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.read_locked(c);

    auto container = conversion::convert(c);
    query lq, pq;
    auto lower = lq->create(art::ts_ordered_map, {container});
    auto prefix = pq->create(art::ts_ordered_map, {container}, false);

    int64_t position = 0;
    int64_t n = 0;
    bool found = false;
    art::value_type score{};
    art::iterator ai(t, lower);
    while (ai.ok()) {
        auto v = ai.key();
        if (!v.starts_with(prefix)) break;
        auto member = v.sub(prefix.size + numeric_key_size);
        if (member == wanted) {
            score = v.sub(prefix.size, numeric_key_size);
            found = true;
            position = n;
        }
        ++n;
        ai.next();
    }
    if (!found) {
        return call.push_null();
    }
    int64_t rev = n - 1 - position;
    if (withscore) {
        call.start_array();
        call.push_ll(rev);
        push_score_key(call, score);
        call.end_array();
        return call.ok();
    }
    return call.push_ll(rev);
}
int cmd_ZREVRANK(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREVRANK);
}

extern "C"
int ZREMRANGEBYRANK(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 4)
        return call.wrong_arity();
    auto parse = [](const std::string& text, int64_t& out) -> bool {
        if (text.empty()) return false;
        char* end = nullptr;
        long long v = std::strtoll(text.c_str(), &end, 10);
        if (end == text.c_str() || *end != '\0') return false;
        out = (int64_t) v;
        return true;
    };
    int64_t start = 0, stop = 0;
    if (!parse(argv[2].to_string(), start) || !parse(argv[3].to_string(), stop)) {
        return call.push_error("value is not an integer or out of range");
    }
    if (key_ok(argv[1]) != 0)
        return call.push_error("invalid key");
    barch::sharded_store kstore(call.kspace());
    if (refuse_if_not_zset(call, kstore, argv[1]))
        return 0;
    auto t = kstore.write_locked(argv[1]);
    auto container = conversion::convert(argv[1]);
    query lq, pq;
    auto lower = lq->create(art::ts_ordered_map, {container});
    auto prefix = pq->create(art::ts_ordered_map, {container}, false);
    struct scored { std::string score, member; };
    heap::std_vector<scored> found;
    art::iterator ai(t, lower);
    while (ai.ok()) {
        auto v = ai.key();
        if (!v.starts_with(prefix)) break;
        if (v.size <= prefix.size + numeric_key_size) { ai.next(); continue; }
        auto sc = v.sub(prefix.size, numeric_key_size);
        auto mem = v.sub(prefix.size + numeric_key_size,
                         v.size - prefix.size - numeric_key_size);
        // as ZREMRANGEBYSCORE: reserved as collected, before anything is removed
        barch::work::need(sizeof(scored) + barch::work::string_bytes(sc.size) +
                          barch::work::string_bytes(mem.size));
        found.push_back({std::string(sc.chars(), sc.size),
                         std::string(mem.chars(), mem.size)});
        ai.next();
    }
    const int64_t n = (int64_t) found.size();
    if (start < 0) start += n;
    if (stop < 0) stop += n;
    if (start < 0) start = 0;
    if (stop >= n) stop = n - 1;
    int64_t removed = 0;
    if (n > 0 && start <= stop && start < n) {
        for (int64_t i = start; i <= stop; ++i) {
            composite score_key, member_key;
            art::value_type sc{found[(size_t) i].score};
            art::value_type mem{found[(size_t) i].member};
            score_key.create(art::ts_ordered_map, {container, sc, mem});
            member_key.create(art::ts_ordered_map, {IX_MEMBER, container, mem});
            remove_ordered(t, score_key, member_key);
            ++removed;
        }
    }
    return call.push_ll(removed);
}
int cmd_ZREMRANGEBYRANK(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZREMRANGEBYRANK);
}
extern "C"
int ZFASTRANK(caller& call, const arg_t& argv) {
    if (barch::containers_refused(call.kspace()))
        return call.push_error(barch::range_container_message());   // TODO 569
    if (argv.size() != 4) {
        return call.wrong_arity();
    }
    barch::sharded_store kstore(call.kspace());
    auto t = kstore.write_locked(argv[1]);
    auto c = argv[1];
    if (c.empty()) {
        return call.wrong_arity();
    }
    auto a = argv[2];
    if (a.empty()) {
        return call.wrong_arity();
    }
    auto b = argv[3];
    if (b.empty()) {
        return call.wrong_arity();
    }

    composite qlower, qupper;
    auto container = conversion::convert(c);
    auto lower = score_bound(a);
    auto upper = score_bound(b);
    auto min_key = qlower.create(art::ts_ordered_map, {container, lower},false);
    auto max_key = qupper.create(art::ts_ordered_map, {container, upper}, false);
    if (max_key < min_key) {
        return call.push_ll(0);
    }

    art::iterator first(t, min_key);
    art::iterator last(t, max_key);

    int64_t rank = 0;
    if (first.ok() && last.ok()) {
        rank += last.key() == max_key ? 1 : 0;
        rank += first.fast_distance(last);
    }

    return call.push_ll(rank);
}
int cmd_ZFASTRANK(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    vk_caller call;
    return call.vk_call(ctx, argv, argc, ZFASTRANK);
}
int add_ordered_api(ValkeyModuleCtx *ctx) {
    if (ValkeyModule_CreateCommand(ctx, NAME(ZPOPMIN), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZPOPMAX), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZADD), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREM), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZCOUNT), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZCARD), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZDIFF), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZDIFFSTORE), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZINTERSTORE), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZINCRBY), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREMRANGEBYLEX), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZINTERCARD), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZINTER), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZRANGE), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREVRANGE), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZRANGEBYSCORE), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREVRANGEBYSCORE), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREVRANGEBYLEX), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZRANGEBYLEX), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZLEXCOUNT), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZRANK), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREVRANK), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZREMRANGEBYRANK), "write deny-oom", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZRANGESTORE), "write deny-oom", 1, 2, 1) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, NAME(ZFASTRANK), "readonly", 1, 1, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}

/* the ordered set commands as a RESP client sees them */
void register_ordered_api(function_map& r) {
    // the categories say what a command does, and authorisation refuses a caller who
    // lacks any bit the command declares - so a reader marked write demands a
    // permission it never uses. Only the forms that actually mutate are write here

    r["ZADD"] = {::ZADD,{"write","orderedset","data"}};
    r["ZREM"] = {::ZREM,{"write","orderedset","data"}};
    r["ZINCRBY"] = {::ZINCRBY,{"write","orderedset","data"}};
    r["ZRANGE"] = {::ZRANGE,{"read","orderedset","data"}};
    r["ZCARD"] = {::ZCARD,{"read","orderedset","data"}};
    r["ZCOUNT"] = {::ZCOUNT,{"read","orderedset","data"}};
    r["ZDIFF"] = {::ZDIFF,{"read","orderedset","data"}};
    r["ZDIFFSTORE"] = {::ZDIFFSTORE,{"write","orderedset","data"}};
    r["ZINTERSTORE"] = {::ZINTERSTORE,{"write","orderedset","data"}};
    r["ZREMRANGEBYSCORE"] = {::ZREMRANGEBYSCORE,{"write","orderedset","data"}};
    r["ZRANDMEMBER"] = {::ZRANDMEMBER,{"read","orderedset","data"}};
    r["ZSCORE"] = {::ZSCORE,{"read","orderedset","data"}};
    r["ZMSCORE"] = {::ZMSCORE,{"read","orderedset","data"}};
    r["ZSCAN"] = {::ZSCAN,{"read","orderedset","data"}};
    r["ZUNION"] = {::ZUNION,{"read","orderedset","data"}};
    r["ZUNIONSTORE"] = {::ZUNIONSTORE,{"write","orderedset","data"}};
    r["ZINTERCARD"] = {::ZINTERCARD,{"read","orderedset","data"}};
    r["ZINTER"] = {::ZINTER,{"read","orderedset","data"}};
    r["ZPOPMIN"] = {::ZPOPMIN,{"write","orderedset","data"}};
    r["ZPOPMAX"] = {::ZPOPMAX,{"write","orderedset","data"}};
    r["ZMPOP"] = {::ZMPOP,{"write","orderedset","data"}};
    // the blocking pops live here and not in add_ordered_api: the waiter is add_block,
    // which is the RESP side's, and the module path has no way to park a call. BZMPOP has
    // always been registered this way; BZPOPMIN and BZPOPMAX follow it
    r["BZMPOP"] = {::BZMPOP,{"write","orderedset","data"}};
    r["BZPOPMIN"] = {::BZPOPMIN,{"write","orderedset","data"}};
    r["BZPOPMAX"] = {::BZPOPMAX,{"write","orderedset","data"}};
    r["ZREVRANGE"] = {::ZREVRANGE,{"read","orderedset","data"}};
    r["ZRANGEBYSCORE"] = {::ZRANGEBYSCORE,{"read","orderedset","data"}};
    r["ZREVRANGEBYSCORE"] = {::ZREVRANGEBYSCORE,{"read","orderedset","data"}};
    r["ZREMRANGEBYLEX"] = {::ZREMRANGEBYLEX,{"write","orderedset","data"}};
    r["ZRANGEBYLEX"] = {::ZRANGEBYLEX,{"read","orderedset","data"}};
    r["ZLEXCOUNT"] = {::ZLEXCOUNT,{"read","orderedset","data"}};
    r["ZREVRANGEBYLEX"] = {::ZREVRANGEBYLEX,{"read","orderedset","data"}};
    r["ZRANK"] = {::ZRANK,{"read","orderedset","data"}};
    r["ZREVRANK"] = {::ZREVRANK,{"read","orderedset","data"}};
    r["ZREMRANGEBYRANK"] = {::ZREMRANGEBYRANK,{"write","orderedset","data"}};
    r["ZRANGESTORE"] = {::ZRANGESTORE,{"write","orderedset","data"}};
    r["ZFASTRANK"] = {::ZFASTRANK,{"read","orderedset","data"}};
}
