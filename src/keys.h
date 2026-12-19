//
// Created by teejip on 4/9/25.
//

#ifndef KEYS_H
#define KEYS_H
#include <cmath>
#include <cstdio>
#include <type_traits>
#include <string>
#include <cstdlib>
#include "../external/include/valkeymodule.h"
#include "art/art.h"
#include "conversion.h"
#include "plain_value.h"
#include "value_type.h"


int key_ok(const char *k, size_t klen);

int key_ok(art::value_type v);

struct caller;
/**
 * A blocking-pop timeout, judged before anything is locked.
 *
 * Shared by BLPOP, BRPOP, BLMPOP, BZMPOP and BLMOVE so the check exists in one
 * place - see DONE 56. False if the value was refused; the error is already on the caller.
 */
bool parse_block_timeout(caller& cc, art::value_type text, uint64_t& time_out);

/**
 * Will a key and value fit in one leaf?
 *
 * A leaf holds both and has to fit inside a page, so the pair is bounded by
 * maximum_allocation_size. The insert already refuses a pair that does not - it throws,
 * the art layer catches and logs it, and answers false - but most of the write commands
 * never looked at that answer. SET said OK, SETNX said 1, RPUSH said the list had grown
 * and LLEN agreed, and none of them had stored anything. A write that reports success and
 * loses the data is the worst way to be wrong, so every writer asks this first. See
 * DONE 63.
 */
bool fits_in_leaf(size_t key_bytes, size_t value_bytes);
/** what to answer when it does not - redis's wording for the same condition */
const char *too_large_message();

int key_check(ValkeyModuleCtx *ctx, const char *k, size_t klen);

int reply_encoded_key(ValkeyModuleCtx *ctx, art::value_type key);
int reply_variable(ValkeyModuleCtx *ctx, const Variable var) ;

Variable param_as_variant(art::value_type param);
Variable encoded_key_as_variant(art::value_type key, char sep = ' ');
/** the name as a reply: a bulk string, even when it is stored as a number - TODO 952 */
Variable encoded_key_as_reply(art::value_type key, char sep = ' ');

std::string encoded_key_as_string(art::value_type key, char sep = ' ');
/** the decoded name a container key belongs to, empty when the key is not a container's */
std::string encoded_container_name(art::value_type key);
/** true for a container's internal bookkeeping keys, which name nothing a caller wrote */
bool is_container_internal(art::value_type key);
/** the length of the lead plus the name component of a container key, 0 if not one */
unsigned encoded_container_name_len(art::value_type key);

unsigned log_encoded_key(art::value_type key, bool start = true);

/**
 * Why a numeric update did not produce a new leaf.
 *
 * It used to answer with a null node for all three reasons at once, and shard::update
 * reports a null the same way it reports a key that was not there. INCR then took the
 * miss branch and inserted, so `SET s abc` followed by `INCR s` replaced "abc" with 1 -
 * a type error that silently destroyed the value instead of being refused. The caller
 * needs to tell the three apart to answer the way redis does.
 */
/**
 * A number as it is stored and replied with.
 *
 * std::to_string on a double gives six decimal places whatever the value, so 3 came back
 * as "3.000000" and was stored that way. redis renders a float to seventeen significant
 * digits and drops a fraction that is not there, so 1.5 + 1.5 is "3", and it stores the
 * same text it answers with - a GET after an INCRBYFLOAT has to agree with the reply.
 */
template<typename NumT>
static std::string numeric_to_text(NumT v) {
    if constexpr (std::is_floating_point_v<NumT>) {
        char buf[64];
        int n = snprintf(buf, sizeof(buf), "%.17Lg", (long double) v);
        return std::string(buf, n > 0 ? (size_t) n : 0);
    } else {
        return std::to_string(v);
    }
}

enum class numeric_status {
    updated,        // a new leaf was produced
    not_numeric,    // the value that was there is not a number
    overflowed      // the arithmetic would wrap
};

template<typename UT>
static art::node_ptr leaf_numeric_update(UT &l, const art::node_ptr &old, UT by, numeric_status& why) {
    why = numeric_status::updated;
    const art::leaf *leaf = old.const_leaf();
    // a compressed number is read as plain text. The new value is stored plain -
    // TODO 1125
    if (conversion::convert_value(l, barch::plain_value(leaf, old))) {

        auto& alloc = const_cast<alloc_pair&>(old.logical.get_ap<alloc_pair>());

        auto old = l;
        l += by;
        if constexpr (std::is_floating_point_v<UT>) {
            // a double does not wrap, it goes to inf. The integer check below
            // cast the step to long long, which is undefined past 2^63 -
            // TODO 1131
            if (!std::isfinite(l)) {
                why = numeric_status::overflowed;
                return nullptr;
            }
        } else {
            // the cast is the point: UDECRBY passes its step to an unsigned
            // type as a wrapped negative
            if ((long long)by > 0ll && l < old) {
                why = numeric_status::overflowed;
                return nullptr;
            }
            if ((long long)by < 0ll && l > old) {
                why = numeric_status::overflowed;
                return nullptr;
            }
        }
        auto s = numeric_to_text(l);
        return make_leaf
        (  alloc
        ,  leaf->get_key()
        ,  conversion::to_value(s)
        ,  leaf->expiry_ms()
        ,  leaf->is_volatile()
        ,  false
        );
    }
    why = numeric_status::not_numeric;
    return nullptr;
}

#endif //KEYS_H
