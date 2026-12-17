//
// Created by teejip on 7/7/25.
//

#include "list_api.h"
#include "sharded_store.h"
#include <limits>
#include <cstdlib>
#include <cmath>
#include <cerrno>
#include <cctype>
#include <cstring>
#include <optional>
#include "key_type.h"
#include "value_type.h"
#include "conversion.h"
#include "../external/include/valkeymodule.h"
#include "art/art.h"
#include "caller.h"
#include "composite.h"
#include "module.h"
#include "keys.h"


static thread_local composite list_query;
template<typename T>
art::value_type vt(const T& t) {
    return {(const uint8_t*)&t,sizeof(t)};
}
struct list_key {

    conversion::byte_comparable<int64_t> parent = conversion::make_int64_bytes(0ll);
    conversion::byte_comparable<int64_t> item = conversion::make_int64_bytes(0ll);

    [[nodiscard]] art::value_type as_value() const {
        return {(const uint8_t*)&parent,sizeof(list_key)};
    }

};

static char id_key_prefix_[7] = "_@id__";

static art::value_type id_key_prefix = {(const uint8_t*)id_key_prefix_,sizeof(id_key_prefix_)};


struct list_header {

    conversion::byte_comparable<int64_t> id = conversion::make_int64_bytes(0ll);
    conversion::byte_comparable<int64_t> start = conversion::make_int64_bytes(0ll);
    conversion::byte_comparable<int64_t> end = conversion::make_int64_bytes(0ll);
    list_header() = default;
    explicit list_header(art::value_type v) {
        *this = v;
    }

    [[nodiscard]] uint64_t size() const {
        return conversion::dec_bytes_to_int(end) - conversion::dec_bytes_to_int(start);
    }

    [[nodiscard]] art::value_type as_value() const {
        return {(const uint8_t*)&id,sizeof(list_header)};
    }

    list_header& operator=(art::value_type vt) {
        if (vt.size != sizeof(list_header)) {
            abort_with("invalid header size");
        }
        memcpy(&id,vt.bytes,sizeof(list_header));
        return *this;
    }
};

static bool list_has_items(const barch::shard_ptr& t, art::value_type name) {
    composite q;
    auto container = conversion::convert(name);
    auto value = t->search(q.create(art::ts_list, {container}));
    if (value.null()) return false;
    return list_header{value.const_leaf()->get_value()}.size() != 0;
}

/*
 * A parked pop's look once its session is on the keys' lists of waiters - TODO 879.
 * The command looks, lets its shard go, and is only registered after. A push in
 * between found nobody to wake, and the pop waited with the value there. So a list
 * with something in it wakes its first waiter here, as the push would have. An empty
 * one wakes nobody, so a waiter that parks again can't spin.
 */
static std::function<void()> list_recheck(const barch::key_space_ptr& spc, const caller::keys_t& blocks) {
    heap::std_vector<std::string> names;
    for (const auto& b : blocks)
        names.push_back(b.key);
    return [spc, names]() {
        try {
            barch::sharded_store st(spc);
            for (const auto& n : names) {
                art::value_type name{n};
                auto one = st.write_locked(name);
                if (list_has_items(one.ptr(), name))
                    one.ptr()->call_unblock(n);
            }
        } catch (const std::exception&) {
            // a look it can't take wakes nobody. The next push still does
        }
    };
}

/**
 * Up to count entries from one end of a list already locked on t: their values,
 * copied, and what removing them takes. take_entries only copies. commit writes.
 *
 * A pop copies, replies, makes room for the reply (caller::reply_room), then
 * commits. Each step can run out of memory. A failure in the first three changes
 * nothing. commit writes the header first, and that insert is the only write that
 * can fail. The removes after it only free. So a pop that fails anywhere leaves the list whole and answers an
 * error. It used to remove as it went, then reply, then write the header: a
 * failure lost the values - TODO 1117, 1118.
 */
struct list_take {
    barch::shard_ptr t;
    heap::vector<uint8_t> key;
    heap::vector<uint8_t> name;   // ends in a NUL that name_value() leaves out

    /**
     * convert() reads one byte past the name, as command args carry a NUL there.
     * Without it the key took a stray byte and missed the entry - TODO 1119
     */
    [[nodiscard]] art::value_type name_value() const {
        return {name.data(), name.size() - 1};
    }
    list_header header;
    bool at_tail = false;
    int64_t first = 0, last = 0, start = 0, end = 0;
    heap::std_vector<std::string> values;

    void commit() {
        art::value_type k{key.data(), key.size()};
        if (start == end) {
            t->remove(k);
        } else {
            header.start = conversion::make_int64_bytes(start);
            header.end = conversion::make_int64_bytes(end);
            // todo: we can set the header directly but that change would not be replicated
            t->insert(k, header.as_value(), true);
        }
        composite li;
        li.create(art::ts_list, {conversion::convert(name_value())});
        for (int64_t at = at_tail ? end : first; at < (at_tail ? last : start); ++at) {
            li.push(conversion::comparable_key(at));
            t->remove(li.create());
            li.pop_back();
        }
    }

    /**
     * LMOVE on one list: put the one taken value back at the other end. The new
     * entry goes in first, then commit writes the header and frees the old entry.
     * A failed entry or header insert leaves the list as it was: an entry outside
     * the header's range is never read. Two headers, one for the pop and one for
     * the push, would undo each other - TODO 1119.
     */
    void rotate(bool to_tail) {
        composite li;
        li.create(art::ts_list, {conversion::convert(name_value())});
        li.push(conversion::comparable_key(to_tail ? end++ : --start));
        t->insert(li.create(), art::value_type{values.front()}, true);
        commit();
    }
};

/**
 * copy up to count entries of the list `name`. false when it is missing. An empty
 * list answers true with no values: its commit removes the header
 */
static bool take_entries(const barch::shard_ptr& t, art::value_type name,
                         bool at_tail, int64_t count, list_take& out) {
    auto container = conversion::convert(name);
    auto key = list_query.create(art::ts_list, {container});
    auto value = t->search(key);
    if (value.null()) return false;
    out.header = list_header{value.const_leaf()->get_value()};
    out.start = conversion::dec_bytes_to_int(out.header.start);
    out.end = conversion::dec_bytes_to_int(out.header.end);
    out.t = t;
    out.at_tail = at_tail;
    out.first = out.start;
    out.last = out.end;
    out.key.assign(key.bytes, key.bytes + key.size);
    out.name.assign(name.bytes, name.bytes + name.size);
    out.name.push_back(0);
    composite li;
    li.create(art::ts_list, {container});
    for (int64_t i = 0; i < count && out.start != out.end; ++i) {
        li.push(conversion::comparable_key(at_tail ? --out.end : out.start++));
        auto held = t->search(li.create());
        if (!held.null()) {
            auto vt = held.const_leaf()->get_value();
            out.values.emplace_back(vt.chars(), vt.size);
        }
        li.pop_back();
    }
    return true;
}


extern "C"{
    int bpop(caller& cc, const arg_t& args, bool tail, bool blocking = true, bool* popped_any = nullptr) {
        if (args.size() < 3) {
            return cc.wrong_arity();
        }
        if (blocking && cc.has_blocks()) {
            return cc.push_error("block already set");
        }
        uint64_t time_out = 0;
        if (blocking && !parse_block_timeout(cc, args.back(), time_out)) {
            return 0;
        }

        {
            // a name holding a string is a wrong type, and saying so matters more here
            // than elsewhere: without it `BLPOP notalist 0` waits for a list that can
            // never arrive, and 0 means forever
            barch::sharded_store wt(cc.kspace());
            for (size_t ki = 1; ki + 1 < args.size(); ++ki) {
                if (barch::kind_of(wt, args[ki]) == barch::key_kind::string) {
                    return cc.push_error(barch::wrong_type_message());
                }
            }
        }

        caller::keys_t blocks;
        auto spc = cc.kspace();
        barch::sharded_store store(spc);
        // a multi key pop has to hold every shard, a single key one only its own
        auto locks = args.size() > 3 ? store.lock_space_write()
                                     : store.lock_key_write(args[1]);
        // the array is not opened until there is something to put in it. A blocking pop
        // that finds nothing has no reply to give yet - the block callback answers later,
        // or the timeout does - and opening one here would have to be taken back, which
        // only the RESP builder can do. A reply builder that streams as it goes, as the
        // valkey module one does, cannot rewind a postponed length array it has already
        // begun, so it would send an empty one. Not starting it suits both.
        size_t popped = 0;
        auto open_reply = [&]() {
            if (popped == 0) cc.start_array();
        };
        // every key is copied, then the reply is made, then every key is written:
        // a failure before the writes changes nothing - see list_take
        heap::std_vector<list_take> takes;
        for (size_t ki = 1; ki < args.size() - 1; ++ki) {
            if (key_ok(args[ki]) != 0) {
                return cc.push_error("invalid key");
            }
            auto t = spc->get(args[ki]);
            // a name given twice is copied once: two copies would write one header twice
            bool again = false;
            for (auto& d : takes) {
                again = again || d.name_value() == args[ki];
            }
            if (again) continue;
            list_take take;
            if (!take_entries(t, args[ki], tail, 1, take) || take.values.empty()) {
                // missing, or empty with a header already registered for blocking:
                // no notification is sent for it
                if (blocking) blocks.emplace_back(args[ki].to_string(),t->get_shard_number());
                continue;
            }
            if (take.start == take.end) {
                // usually the entire key must go (but were blocking so ++blocks)
                if (blocking) blocks.emplace_back(args[ki].to_string(),t->get_shard_number());
            }
            takes.emplace_back(std::move(take));
        }
        for (auto& take : takes) {
            open_reply(); // first thing to say, so the array starts here
            cc.push_encoded_key(art::value_type{take.key.data(), take.key.size()});
            cc.push_vt(art::value_type{take.values.front()});
            ++popped;
        }
        if (popped > 0) {
            cc.end_array();
            cc.reply_room();
        }
        for (auto& take : takes) {
            take.commit();
        }
        if (popped_any) {
            *popped_any = popped > 0;
        }
        if (!blocks.empty() && popped == 0) {
            cc.add_block(blocks, time_out,[tail](caller& call, const caller::keys_t& keys) {
                // this gets called as soon as the key gets pushed
                // it happens on the same thread as the caller
                if (keys.empty()) {
                    // theres a timeout
                    call.push_null();
                    return;
                }
                // the first key with something answers, as the command does - TODO 879.
                // Every key was popped, so two filled keys made one reply of both
                for (auto& k: keys) {
                    bool popped_one = false;
                    bpop(call, {"bpop", k.key, "0"}, tail, false, &popped_one);
                    if (popped_one) return;
                }
                // woken with nothing left: parked again, and only the timeout answers
                // nil - TODO 879. It answered nil here, so a second waiter got one at once
                call.set_blocks_registered(list_recheck(call.kspace(), keys));
                call.retry_block();
            });
            cc.set_blocks_registered(list_recheck(spc, blocks));
        }

        return 0;
    }
    int BLPOP(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return bpop(cc, args, false);
    }
    int BRPOP(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return bpop(cc, args, true);
    }
    // `at_tail` means the high index end, which is what LBACK reads. It was called
    // `left`, which read as the head and is the opposite of what it selects
    int push(caller& cc, const arg_t& args, bool at_tail) {
        int64_t updated = 0;
        list_header header;
        auto fc = [&](const art::node_ptr &) -> void {
            ++updated;
        };
        if (args.size() < 3) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        // room for the element keys before the header is created - TODO 1104
        barch::work::need_for_args(args);
        barch::sharded_store store(cc.kspace());
        // a name already holding a plain value is not a list to be pushed onto, and
        // neither is one already holding a hash or an ordered set. Checked before the
        // lock: this routes to shards of its own - see key_type.h
        if (!barch::container_writable(store, args[1], barch::container_kind::list)) {
            return cc.push_error(barch::wrong_type_message());
        }
        auto t = store.write_locked(args[1]);
        composite li;
        auto container = conversion::convert(args[1]);
        auto key = list_query.create(art::ts_list, {container});
        li.create(art::ts_list, {container});
        auto added = t->insert(key, header.as_value(), false, fc);
        if (added) {
        } else {
            const art::leaf *dl = t->get_last_leaf_added().const_leaf();
            header = dl->get_value();
        }
        int64_t start = conversion::dec_bytes_to_int(header.start);
        int64_t end = conversion::dec_bytes_to_int(header.end);
        if (start == end) {
            t->call_unblock(args[1].to_string());
        }
        // every element has to fit in a leaf with its index. Checked before any of them is
        // written, so a push either happens or does not: it used to insert what fit, fail
        // the rest silently, and still advance the header - the list then reported a
        // length it did not have and LLEN agreed with it
        for (size_t n = 2; n < args.size(); n += 1) {
            if (!fits_in_leaf(key.size + numeric_key_size, args[n].size)) {
                return cc.push_error(too_large_message());
            }
        }
        for (size_t n = 2; n < args.size(); n += 1) {
            if (at_tail) {
                li.push(conversion::comparable_key(end));
                header.end = conversion::make_int64_bytes(++end);
                if (conversion::dec_bytes_to_int(header.end) != end) {
                    abort_with("end not updated");
                }
            }else {
                li.push(conversion::comparable_key(--start));
                header.start = conversion::make_int64_bytes(start);
                if (conversion::dec_bytes_to_int(header.start) != start) {
                    abort_with("end not updated");
                }
            }
            t->insert(li.create(), args[n], true, fc);
            t->insert(key, header.as_value(), true);
            li.pop_back();

        }
        // todo: we can set the header directly but that change would not be replicated - currently
        t->insert(key, header.as_value(), true);
        list_header h;
        const art::leaf *dl = t->get_last_leaf_added().const_leaf();
        h = dl->get_value();
        if (at_tail) {
            if (conversion::dec_bytes_to_int(h.end) != end) {
                abort_with("header not updated");
            }
        }else {
            if (conversion::dec_bytes_to_int(h.start) != start) {
                abort_with("header not updated");
            }
        }
        return cc.push_ll(end - start);
    }
    // L* work on the head, which is the low index end, and R* on the tail. These were
    // the other way round, so LPUSH appended and RPUSH prepended - the reverse of redis,
    // and the reason LFRONT appeared to answer with the most recently LPUSHed value.
    // The stored layout has not changed: a list saved before this reads back in the same
    // order, but the command that built it is now the other one. See TODO 38
    int LPUSH(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return push(cc, args, false);
    }
    int RPUSH(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return push(cc, args, true);
    }
    /**
     * LPUSHX and RPUSHX push only onto a list that is already there.
     *
     * A missing list is not created and nothing is written; the reply is 0, which is the
     * length a caller would have got had it existed and been empty - redis makes the same
     * choice, and it is what lets a caller append to a list without ever creating one.
     */
    static int pushx(caller& cc, const arg_t& args, bool at_tail) {
        if (args.size() < 3) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        barch::sharded_store store(cc.kspace());
        if (barch::kind_of(store, args[1]) == barch::key_kind::string) {
            return cc.push_error(barch::wrong_type_message());
        }
        {
            // exists is asked before the push so that a missing list is left missing
            auto t = store.read_locked(args[1]);
            composite q;
            auto key = q.create(art::ts_list, {conversion::convert(args[1])});
            if (t->search(key).null()) {
                return cc.push_ll(0);
            }
        }
        return push(cc, args, at_tail);
    }
    int LPUSHX(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return pushx(cc, args, false);
    }
    int RPUSHX(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return pushx(cc, args, true);
    }
    /**
     * The bytes a pop of up to count values copies out, reserved before it removes any -
     * TODO 1105. The pop loops copy and remove in one pass, so a refusal half way would
     * leave the list short. This walks the same entries first and only reads. It uses its
     * own composites: list_query holds the caller's header key.
     */
    static void need_for_pop(const barch::shard_ptr& t, const conversion::comparable_key& container,
                             bool at_tail, int64_t count) {
        if (!barch::work::checking()) [[likely]]
            return;
        composite q;
        auto value = t->search(q.create(art::ts_list, {container}));
        if (value.null()) return;
        list_header header {value.const_leaf()->get_value()};
        int64_t start = conversion::dec_bytes_to_int(header.start);
        int64_t end = conversion::dec_bytes_to_int(header.end);
        composite li;
        li.create(art::ts_list, {container});
        uint64_t bytes = 0;
        for (int64_t i = 0; i < count && start != end; ++i) {
            li.push(conversion::comparable_key(at_tail ? --end : start++));
            auto held = t->search(li.create());
            if (!held.null()) {
                bytes += sizeof(std::string) +
                         barch::work::string_bytes(held.const_leaf()->get_value().size);
            }
            li.pop_back();
        }
        barch::work::need(bytes);
    }

    /**
     * LPOP key [count] / RPOP key [count]
     *
     * The count is optional, as in redis, and the reply is what was removed rather than
     * the length left behind. It used to require the count and answer with the remaining
     * length, so a caller who wanted the values had to read them first and hope nothing
     * else popped in between. See TODO 38.
     *
     * Without a count the reply is one bulk string, or nil when there was nothing to
     * take. With a count it is an array of up to that many, which may be shorter than
     * asked for and may be empty.
     */
    int pop(caller& cc, const arg_t& args, bool at_tail) {
        if (args.size() < 2 || args.size() > 3) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        {
            // popping from a name that holds a string is a wrong type, not an empty list
            barch::sharded_store wt(cc.kspace());
            if (barch::kind_of(wt, args[1]) == barch::key_kind::string) {
                return cc.push_error(barch::wrong_type_message());
            }
        }
        const bool has_count = args.size() == 3;
        int64_t count = 1;
        if (has_count) {
            count = conversion::to_i64(conversion::as_variable(args[2]));
            if (count < 0) {
                return cc.push_error("value is out of range, must be positive");
            }
        }
        barch::sharded_store store(cc.kspace());
        auto t = store.write_locked(args[1]);
        need_for_pop(t.ptr(), conversion::convert(args[1]), at_tail, count);
        list_take take;
        if (!take_entries(t.ptr(), args[1], at_tail, count, take)) {
            return cc.push_null();
        }
        // the reply before the write: see list_take
        if (!has_count) {
            if (take.values.empty()) cc.push_null();
            else cc.push_vt(art::value_type{take.values.front()});
        } else {
            cc.start_array();
            for (auto& v : take.values) {
                cc.push_vt(art::value_type{v});
            }
            cc.end_array();
        }
        cc.reply_room();
        take.commit();
        return cc.ok();
    }
    int LPOP(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return pop(cc, args, false);
    }
    int RPOP(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return pop(cc, args, true);
    }

    /** copy up to count values from one list already locked on t. false when there were none */
    static bool take_some(const barch::shard_ptr& t, art::value_type name,
                          bool at_tail, int64_t count, list_take& out) {
        return take_entries(t, name, at_tail, count, out) && !out.values.empty();
    }

    /** the LMPOP reply: the name, then the values */
    static void reply_popped(caller& cc, art::value_type name, const list_take& take) {
        cc.start_array();
        cc.push_vt(name);
        cc.start_array();
        for (auto& v : take.values) {
            cc.push_vt(art::value_type{v});
        }
        cc.end_array();
        cc.end_array();
    }

    /**
     * LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT n]
     * BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT n]
     *
     * Pop from the first of several lists that has anything. The reply is the name and
     * the values, or null when none of them did. Multi-key takes the whole space, the
     * way BLPOP does; a single key takes only its shard. The blocking form uses the
     * same timeout reader as BLPOP - see parse_block_timeout.
     */
    int lmpop(caller& cc, const arg_t& args, bool blocking) {
        const size_t numkeys_idx = blocking ? 2 : 1;
        if (args.size() < numkeys_idx + 3) {
            return cc.wrong_arity();
        }
        if (blocking && cc.has_blocks()) {
            return cc.push_error("block already set");
        }
        uint64_t time_out = 0;
        if (blocking && !parse_block_timeout(cc, args[1], time_out)) {
            return 0;
        }
        long long numkeys = 0;
        if (!conversion::to_ll(args[numkeys_idx], numkeys) || numkeys < 1) {
            return cc.push_error("numkeys should be greater than 0");
        }
        const size_t where_idx = numkeys_idx + (size_t) numkeys + 1;
        if (where_idx >= args.size()) {
            return cc.syntax_error();
        }
        std::string where(args[where_idx].chars(), args[where_idx].size);
        for (char& ch : where) ch = (char) std::toupper((unsigned char) ch);
        bool at_tail = false;
        if (where == "RIGHT") {
            at_tail = true;
        } else if (where != "LEFT") {
            return cc.syntax_error();
        }
        long long count = 1;
        bool saw_count = false;
        for (size_t i = where_idx + 1; i < args.size(); ++i) {
            std::string opt(args[i].chars(), args[i].size);
            for (char& ch : opt) ch = (char) std::toupper((unsigned char) ch);
            if (!saw_count && opt == "COUNT" && i + 1 < args.size()) {
                ++i;
                if (!conversion::to_ll(args[i], count) || count < 1) {
                    return cc.push_error("count should be greater than 0");
                }
                saw_count = true;
            } else {
                return cc.syntax_error();
            }
        }

        barch::sharded_store store(cc.kspace());
        // type probes route to shards of their own, so they run before the write lock
        for (size_t i = 0; i < (size_t) numkeys; ++i) {
            auto name = args[numkeys_idx + 1 + i];
            if (barch::kind_of(store, name) == barch::key_kind::string) {
                return cc.push_error(barch::wrong_type_message());
            }
            auto held = barch::kind_of_container(store, name);
            if (held != barch::container_kind::none && held != barch::container_kind::list) {
                return cc.push_error(barch::wrong_type_message());
            }
        }

        auto spc = cc.kspace();
        std::optional<barch::sharded_store::write_guard> space_lock;
        if (numkeys > 1) {
            space_lock = store.lock_space_write();
        }
        caller::keys_t blocks;
        for (size_t i = 0; i < (size_t) numkeys; ++i) {
            auto name = args[numkeys_idx + 1 + i];
            if (key_ok(name) != 0) {
                return cc.push_error("invalid key");
            }
            // a single key uses write_locked, the same path LPOP takes. several keys
            // already hold the space, so get() is enough and must not take a shard lock
            barch::sharded_store::write_locked_shard one;
            barch::shard_ptr t;
            if (numkeys == 1) {
                one = store.write_locked(name);
                t = one.ptr();
            } else {
                t = spc->get(name);
            }
            need_for_pop(t, conversion::convert(name), at_tail, count);
            list_take take;
            if (take_some(t, name, at_tail, count, take)) {
                reply_popped(cc, name, take);   // the reply before the write: see list_take
                cc.reply_room();
                take.commit();
                return cc.ok();
            }
            if (blocking) {
                blocks.emplace_back(name.to_string(), t->get_shard_number());
            }
        }
        if (blocking && !blocks.empty()) {
            cc.add_block(blocks, time_out,
                [at_tail, count](caller& call, const caller::keys_t& keys) {
                    if (keys.empty()) {
                        call.push_null();
                        return;
                    }
                    barch::sharded_store st(call.kspace());
                    for (auto& k : keys) {
                        art::value_type name{k.key};
                        auto t = st.write_locked(name);
                        list_take take;
                        if (take_some(t, name, at_tail, count, take)) {
                            reply_popped(call, name, take);
                            call.reply_room();
                            take.commit();
                            return;
                        }
                    }
                    // woken with nothing left: parked again - TODO 879
                    call.set_blocks_registered(list_recheck(call.kspace(), keys));
                    call.retry_block();
                });
            cc.set_blocks_registered(list_recheck(spc, blocks));
            return 0;
        }
        return cc.push_null();
    }
    int LMPOP(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return lmpop(cc, args, false);
    }
    int BLMPOP(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        return lmpop(cc, args, true);
    }

    /** does a value fit in a leaf of the list `name`? Asked before anything is written */
    static bool list_entry_fits(art::value_type name, size_t bytes) {
        composite q;
        auto key = q.create(art::ts_list, {conversion::convert(name)});
        return fits_in_leaf(key.size + numeric_key_size, bytes);
    }

    /**
     * push one value at an end of the list `name`, made if missing. The entry goes
     * in before the header. A failed header insert leaves an entry outside the
     * header's range, which nothing reads. It used to make an empty header first,
     * and leave it behind when the value did not fit - TODO 1119.
     */
    static void list_push_one(const barch::shard_ptr& t, art::value_type name,
                              bool at_tail, art::value_type val) {
        auto container = conversion::convert(name);
        auto key = list_query.create(art::ts_list, {container});
        list_header header;
        auto existing = t->search(key);
        if (!existing.null()) {
            header = existing.const_leaf()->get_value();
        }
        int64_t start = conversion::dec_bytes_to_int(header.start);
        int64_t end = conversion::dec_bytes_to_int(header.end);
        if (start == end) {
            t->call_unblock(name.to_string());
        }
        composite li;
        if (at_tail) {
            li.create(art::ts_list, {container, conversion::comparable_key(end)});
            header.end = conversion::make_int64_bytes(++end);
        } else {
            li.create(art::ts_list, {container, conversion::comparable_key(--start)});
            header.start = conversion::make_int64_bytes(start);
        }
        t->insert(li.create(), val, true);
        t->insert(key, header.as_value(), true);
    }

    static bool parse_list_side(art::value_type text, bool& at_tail) {
        std::string where(text.chars(), text.size);
        for (char& ch : where) ch = (char) std::toupper((unsigned char) ch);
        if (where == "RIGHT") {
            at_tail = true;
            return true;
        }
        if (where == "LEFT") {
            at_tail = false;
            return true;
        }
        return false;
    }

    /**
     * LMOVE source destination LEFT|RIGHT LEFT|RIGHT
     * RPOPLPUSH source destination  - LMOVE src dst RIGHT LEFT
     * BLMOVE / BRPOPLPUSH add a timeout and wait on the source.
     *
     * Two keys, so the lock order is with_two_keys_write's - shard number, never
     * argument order. The value bytes are copied out before the dest is written,
     * because the same shard can free the leaf being read. Type probes run before
     * those locks; see DONE 42.
     *
     * A move copies, replies, makes room for the reply, then writes: the push, then
     * the pop's header, then the pop's removes, which only free. A failure before
     * the writes changes nothing. One in the pop's header insert leaves the value
     * in both lists, never in neither. It used to pop first, so a failed push or
     * reply lost the value - TODO 1119.
     */
    static int lmove(caller& cc, art::value_type src, art::value_type dst,
                     bool from_tail, bool to_tail, bool blocking, uint64_t time_out,
                     bool* nothing = nullptr) {
        if (key_ok(src) != 0 || key_ok(dst) != 0) {
            return cc.push_error("invalid key");
        }
        barch::sharded_store store(cc.kspace());
        if (barch::kind_of(store, src) == barch::key_kind::string) {
            return cc.push_error(barch::wrong_type_message());
        }
        {
            auto held = barch::kind_of_container(store, src);
            if (held != barch::container_kind::none && held != barch::container_kind::list) {
                return cc.push_error(barch::wrong_type_message());
            }
        }
        if (barch::kind_of(store, dst) == barch::key_kind::string) {
            return cc.push_error(barch::wrong_type_message());
        }
        {
            auto held = barch::kind_of_container(store, dst);
            if (held != barch::container_kind::none && held != barch::container_kind::list) {
                return cc.push_error(barch::wrong_type_message());
            }
        }

        bool had = false;
        bool too_large = false;
        store.with_two_keys_write(src, dst, [&](const barch::shard_ptr& sf,
                                                const barch::shard_ptr& st) {
            need_for_pop(sf, conversion::convert(src), from_tail, 1);
            list_take take;
            if (!take_some(sf, src, from_tail, 1, take)) return;
            const std::string& moved = take.values.front();
            // refused before the pop: it used to pop, then lose the value here
            if (!list_entry_fits(dst, moved.size())) {
                too_large = true;
                return;
            }
            cc.push_vt(art::value_type{moved});
            cc.reply_room();
            if (src == dst) {
                // a value moved to the end it came from stays where it is
                if (from_tail != to_tail) take.rotate(to_tail);
            } else {
                list_push_one(st, dst, to_tail, art::value_type{moved});
                take.commit();
            }
            had = true;
        });
        if (had) {
            return cc.ok();
        }
        if (too_large) {
            return cc.push_error(too_large_message());
        }
        if (blocking) {
            if (cc.has_blocks()) {
                return cc.push_error("block already set");
            }
            auto t = store.shard_for(src);
            caller::keys_t blocks;
            blocks.emplace_back(src.to_string(), t ? t->get_shard_number() : 0);
            std::string src_s = src.to_string();
            std::string dst_s = dst.to_string();
            cc.add_block(blocks, time_out,
                [from_tail, to_tail, src_s, dst_s](caller& call, const caller::keys_t& keys) {
                    if (keys.empty()) {
                        call.push_null();
                        return;
                    }
                    bool nothing = false;
                    lmove(call, art::value_type{src_s}, art::value_type{dst_s},
                          from_tail, to_tail, false, 0, &nothing);
                    if (nothing) {
                        // woken with nothing left: parked again - TODO 879
                        call.set_blocks_registered(list_recheck(call.kspace(), keys));
                        call.retry_block();
                    }
                });
            cc.set_blocks_registered(list_recheck(cc.kspace(), blocks));
            return 0;
        }
        // a woken waiter says so and parks again; it used to answer nil - TODO 879
        if (nothing) {
            *nothing = true;
            return 0;
        }
        return cc.push_null();
    }

    int LMOVE(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() != 5) {
            return cc.wrong_arity();
        }
        bool from_tail = false, to_tail = false;
        if (!parse_list_side(args[3], from_tail) || !parse_list_side(args[4], to_tail)) {
            return cc.syntax_error();
        }
        return lmove(cc, args[1], args[2], from_tail, to_tail, false, 0);
    }
    int RPOPLPUSH(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() != 3) {
            return cc.wrong_arity();
        }
        return lmove(cc, args[1], args[2], true, false, false, 0);
    }
    int BLMOVE(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() != 6) {
            return cc.wrong_arity();
        }
        bool from_tail = false, to_tail = false;
        if (!parse_list_side(args[3], from_tail) || !parse_list_side(args[4], to_tail)) {
            return cc.syntax_error();
        }
        uint64_t time_out = 0;
        if (!parse_block_timeout(cc, args[5], time_out)) {
            return 0;
        }
        return lmove(cc, args[1], args[2], from_tail, to_tail, true, time_out);
    }
    int BRPOPLPUSH(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() != 4) {
            return cc.wrong_arity();
        }
        uint64_t time_out = 0;
        if (!parse_block_timeout(cc, args[3], time_out)) {
            return 0;
        }
        return lmove(cc, args[1], args[2], true, false, true, time_out);
    }
    int LLEN(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() < 2) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        {
            // a name holding a string is not an empty list
            barch::sharded_store wt(cc.kspace());
            if (barch::kind_of(wt, args[1]) == barch::key_kind::string) {
                return cc.push_error(barch::wrong_type_message());
            }
        }
        barch::sharded_store store(cc.kspace());
        // read only: a shared lock is enough, as DONE 19 did for SIZE
        auto t = store.read_locked(args[1]);
        auto container = conversion::convert(args[1]);
        auto key = list_query.create(art::ts_list, {container});
        auto value = t->search(key);
        if (value.null()) {
            return cc.push_ll(0);

        }
        list_header header {value.const_leaf()->get_value()};
        int64_t start = conversion::dec_bytes_to_int(header.start);
        int64_t end = conversion::dec_bytes_to_int(header.end);

        return cc.push_ll(end - start);

    }
    /**
     * LINSERT key BEFORE|AFTER pivot value
     *
     * Find the first element equal to pivot and put value beside it. The list is
     * consecutive integer indices, so a middle insert moves everything after the hole
     * up by one - a gap would break LLEN and the pops, which assume density. Inserting
     * at an end is the same as LPUSH or RPUSH and does not move.
     *
     * Answers the new length, -1 when the pivot is not there, and 0 when the name holds
     * no list. A name holding something else is WRONGTYPE.
     */
    int LINSERT(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() != 5) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        std::string where(args[2].chars(), args[2].size);
        for (char& ch : where) ch = (char) std::toupper((unsigned char) ch);
        bool after = false;
        if (where == "AFTER") {
            after = true;
        } else if (where != "BEFORE") {
            return cc.syntax_error();
        }
        const art::value_type pivot = args[3];
        const art::value_type added = args[4];

        barch::sharded_store store(cc.kspace());
        // these probes route to shards of their own, so they run before the write lock -
        // see key_type.h and DONE 42
        if (barch::kind_of(store, args[1]) == barch::key_kind::string) {
            return cc.push_error(barch::wrong_type_message());
        }
        auto held = barch::kind_of_container(store, args[1]);
        if (held != barch::container_kind::none && held != barch::container_kind::list) {
            return cc.push_error(barch::wrong_type_message());
        }
        if (held == barch::container_kind::none) {
            return cc.push_ll(0);
        }

        auto t = store.write_locked(args[1]);
        auto container = conversion::convert(args[1]);
        auto header_key = list_query.create(art::ts_list, {container});
        auto header_node = t->search(header_key);
        if (header_node.null()) {
            return cc.push_ll(0);
        }
        list_header header {header_node.const_leaf()->get_value()};
        int64_t start = conversion::dec_bytes_to_int(header.start);
        int64_t end = conversion::dec_bytes_to_int(header.end);
        if (start == end) {
            return cc.push_ll(0);
        }

        int64_t found = end;
        for (int64_t i = start; i < end; ++i) {
            composite li;
            li.create(art::ts_list, {container, conversion::comparable_key(i)});
            auto e = t->search(li.create());
            if (e.null()) continue;
            auto v = e.const_leaf()->get_value();
            if (v.size == pivot.size &&
                (v.size == 0 || std::memcmp(v.bytes, pivot.bytes, v.size) == 0)) {
                found = i;
                break;
            }
        }
        if (found == end) {
            return cc.push_ll(-1);
        }
        int64_t at = after ? found + 1 : found;

        if (!fits_in_leaf(header_key.size + numeric_key_size, added.size)) {
            return cc.push_error(too_large_message());
        }

        int64_t dest = at;
        if (at == start) {
            dest = start - 1;
            header.start = conversion::make_int64_bytes(dest);
            start = dest;
        } else if (at == end) {
            dest = end;
            header.end = conversion::make_int64_bytes(end + 1);
            end = end + 1;
        } else {
            // the shift below copies one value at a time, so the largest one is the
            // room it needs, reserved before the first move - TODO 1105
            if (barch::work::checking()) {
                uint64_t largest = 0;
                for (int64_t i = at; i < end; ++i) {
                    composite probe;
                    probe.create(art::ts_list, {container, conversion::comparable_key(i)});
                    auto e = t->search(probe.create());
                    if (!e.null()) largest = std::max<uint64_t>(largest,
                        barch::work::string_bytes(e.const_leaf()->get_value().size));
                }
                barch::work::need(largest);
            }
            for (int64_t i = end - 1; i >= at; --i) {
                composite from;
                from.create(art::ts_list, {container, conversion::comparable_key(i)});
                auto e = t->search(from.create());
                if (e.null()) continue;
                // copied out before the write: the dest insert can free the leaf
                std::string moved(e.const_leaf()->get_value().chars(),
                                  e.const_leaf()->get_value().size);
                t->remove(from.create());
                composite to;
                to.create(art::ts_list, {container, conversion::comparable_key(i + 1)});
                t->insert(to.create(), art::value_type{moved}, true);
            }
            header.end = conversion::make_int64_bytes(end + 1);
            end = end + 1;
        }
        composite slot;
        slot.create(art::ts_list, {container, conversion::comparable_key(dest)});
        t->insert(slot.create(), added, true);
        t->insert(header_key, header.as_value(), true);
        return cc.push_ll(end - start);
    }
    /**
     * LRANGE key start stop - the elements between two positions, both ends inclusive.
     *
     * Positions are zero based and a negative counts back from the end, so 0 -1 is the
     * whole list. Out of range positions are clamped rather than refused and a start past
     * the end answers an empty array, which is what redis does and what ZRANGE was taught
     * to do in DONE 38.
     *
     * The elements are stored at consecutive indices between the header's start and end,
     * so this is a walk of exactly the span asked for rather than of the list.
     */
    int LRANGE(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() != 4) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        long long from = 0, to = 0;
        if (!conversion::to_ll(args[2], from) || !conversion::to_ll(args[3], to)) {
            return cc.push_error("value is not an integer or out of range");
        }
        barch::sharded_store store(cc.kspace());
        if (barch::kind_of(store, args[1]) == barch::key_kind::string) {
            return cc.push_error(barch::wrong_type_message());
        }
        auto t = store.read_locked(args[1]);
        auto container = conversion::convert(args[1]);
        auto key = list_query.create(art::ts_list, {container});
        auto value = t->search(key);
        if (value.null()) {
            cc.start_array();
            cc.end_array();
            return cc.ok();
        }
        list_header header {value.const_leaf()->get_value()};
        int64_t first = conversion::dec_bytes_to_int(header.start);
        int64_t last = conversion::dec_bytes_to_int(header.end);
        int64_t len = last - first;

        if (from < 0) from += len;
        if (to < 0) to += len;
        if (from < 0) from = 0;
        if (to >= len) to = len - 1;

        cc.start_sized_array(from <= to ? size_t(to - from) + 1 : 0);
        composite li;
        for (int64_t i = from; i <= to && i < len; ++i) {
            li.create(art::ts_list, {container, conversion::comparable_key(first + i)});
            auto e = t->search(li.create());
            if (e.null()) continue;
            cc.push_vt(e.const_leaf()->get_value());
        }
        cc.end_array();
        return cc.ok();
    }

    int LBACK(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() < 2) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        barch::sharded_store store(cc.kspace());
        // read only: a shared lock is enough, as DONE 19 did for SIZE
        auto t = store.read_locked(args[1]);
        auto container = conversion::convert(args[1]);
        auto key = list_query.create(art::ts_list, {container});
        auto value = t->search(key);
        if (value.null()) {
            return cc.push_null();

        }
        list_header header {value.const_leaf()->get_value()};
        int64_t end = conversion::dec_bytes_to_int(header.end);
        composite li;
        li.create(art::ts_list, {container,conversion::comparable_key(--end)});
        auto back = t->search(li.create());
        if (back.null()) {
            return cc.push_null();
        }
        return cc.push_vt(back.const_leaf()->get_value());
    }

    int LFRONT(caller& cc, const arg_t& args) {
        if (barch::containers_refused(cc.kspace()))
            return cc.push_error(barch::range_container_message());   // TODO 569
        if (args.size() < 2) {
            return cc.wrong_arity();
        }
        if (key_ok(args[1]) != 0) {
            return cc.push_null();
        }
        barch::sharded_store store(cc.kspace());
        // read only: a shared lock is enough, as DONE 19 did for SIZE
        auto t = store.read_locked(args[1]);
        auto container = conversion::convert(args[1]);
        auto key = list_query.create(art::ts_list, {container});
        auto value = t->search(key);
        if (value.null()) {
            return cc.push_null();
        }
        list_header header {value.const_leaf()->get_value()};
        int64_t start = conversion::dec_bytes_to_int(header.start);
        composite li;
        li.create(art::ts_list, {container,conversion::comparable_key(start)});
        auto front = t->search(li.create());
        if (front.null()) {
            return cc.push_null();
        }
        return cc.push_vt(front.const_leaf()->get_value());
    }
}

/* the list commands as a RESP client sees them */
void register_list_api(function_map& r) {
    r["LBACK"] = {::LBACK,{"read","list","data"}};
    r["LFRONT"] = {::LFRONT,{"read","list","data"}};
    r["LPUSH"] = {::LPUSH,{"write","list","data"}};
    r["LPUSHX"] = {::LPUSHX,{"write","list","data"}};
    r["RPUSHX"] = {::RPUSHX,{"write","list","data"}};
    r["RPUSH"] = {::RPUSH,{"write","list","data"}};
    r["RPOP"] = {::RPOP,{"write","list","data"}};
    r["LPOP"] = {::LPOP,{"write","list","data"}};
    r["BLPOP"] = {::BLPOP,{"write","list","data"}};
    r["BRPOP"] = {::BRPOP,{"write","list","data"}};
    r["LLEN"] = {::LLEN,{"read","list","data"}};
    r["LRANGE"] = {::LRANGE,{"read","list","data"}};
    r["LINSERT"] = {::LINSERT,{"write","list","data"}};
    r["LMPOP"] = {::LMPOP,{"write","list","data"}};
    r["BLMPOP"] = {::BLMPOP,{"write","list","data"}};
    r["LMOVE"] = {::LMOVE,{"write","list","data"}};
    r["RPOPLPUSH"] = {::RPOPLPUSH,{"write","list","data"}};
    r["BLMOVE"] = {::BLMOVE,{"write","list","data"}};
    r["BRPOPLPUSH"] = {::BRPOPLPUSH,{"write","list","data"}};
}
