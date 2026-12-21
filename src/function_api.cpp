//
// Created by teejip on 8/23/26.
//

#include "thread_safety.h"
#include "stream_backup.h"
#include <atomic>
#include <shared_mutex>

#include "function_api.h"
#include "http_api.h"
#include "raft_writes.h"
#include "key_range.h"
#include "foreign/foreign.h"
#include "repo_library.h"
#include "uuid_text.h"

#include <array>
#include <algorithm>
#include <cstring>
#include <limits>
#include <condition_variable>
#include <map>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>

#include "composite.h"
#include "conversion.h"
#include "foreign/driver.h"
#include "glob.h"
#include "keys.h"
#include "configuration.h"
#include "rpc_caller.h"
#include "tx_session.h"
#include "dictionary_compressor.h"
#include "sharded_store.h"
#include "art/key_options.h"
#include "key_type.h"
#include "function_sync.h"
#include "auth_api.h"
#include "cron.h"
#include "queue_service.h"

namespace {
    /*
     * The key a function is stored under: a one component composite led by
     * art::ts_function. SETF is SET with a different type byte - same name in, same
     * value - and the space is implied by wherever the command ran, so it is not part
     * of the key.
     *
     * The name is converted with noint set, so a function called "123" stays a string
     * rather than encoding as an integer and landing somewhere else in the order.
     * A function may share a name with a builtin; the dotted form is how you call it.
     */
    art::value_type function_key(composite& q, art::value_type name) {
        return q.create(art::ts_function, {conversion::convert(name, true)});
    }

    /*
     * A function name is a command name, so it is case insensitive, and the stored key
     * carries the folded form.
     *
     * The dispatcher upper-cases whatever arrived before it looks a command up, so a
     * name stored as it was typed could never be found by it - `SETF greet` then
     * `greet` looked for GREET and missed. Folding here makes the key canonical, which
     * also stops a space holding `greet` and `GREET` as two functions no client could
     * tell apart. The space half of a dotted name is not folded: space names are case
     * sensitive, as they are in the `space:CMD` prefix.
     */
    std::string upper_name(art::value_type name) {
        std::string r(name.chars(), name.size);
        for (auto& ch : r) {
            ch = (char) toupper((unsigned char) ch);
        }
        return r;
    }

    /** the whole tfunction span, for walking every function in a space */
    art::value_type function_lo(composite& q) {
        return q.create(art::ts_function, {}, false);
    }

    art::value_type function_hi(composite& q) {
        return q.create(art::ts_function, {art::ts_end});
    }

}

namespace barch {
namespace functions {

    namespace {
        thread_local gathered_sources* gathered = nullptr;
        thread_local stand_in* standing = nullptr;
    }
    stand_in::stand_in(const key_space_ptr& target, const key_space_ptr& scratch)
        : outer(standing), target(target), scratch(scratch) { standing = this; }
    stand_in::~stand_in() { standing = outer; }
    key_space_ptr stand_in::find(const std::string& canonical) {
        for (auto* s = standing; s; s = s->outer) {
            if (s->target->canonical() == canonical)
                return s->scratch;
        }
        return nullptr;
    }
    key_space_ptr stand_in::target_of(const key_space_ptr& space) {
        for (auto* s = standing; s; s = s->outer) {
            if (s->scratch == space)
                return s->target;
        }
        return space;
    }
    gathered_sources::gathered_sources() : outer(gathered) { gathered = this; }
    gathered_sources::~gathered_sources() { gathered = outer; }
    void gathered_sources::set(const key_space_ptr& space, const std::string& name,
                               const std::string& source) {
        sources[{space->canonical(), upper_name(art::value_type{name.data(), name.size()})}] = source;
    }
    void gathered_sources::remove(const key_space_ptr& space, const std::string& name) {
        sources[{space->canonical(), upper_name(art::value_type{name.data(), name.size()})}] = std::nullopt;
    }
    const std::optional<std::string>* gathered_sources::find(const std::string& canonical_space,
                                                             const std::string& folded) const {
        const auto i = sources.find({canonical_space, folded});
        if (i != sources.end())
            return &i->second;
        return outer ? outer->find(canonical_space, folded) : nullptr;
    }

    /** the source stored for `name` in `space`, if there is one */
    static bool read_source(const key_space_ptr& space, art::value_type name,
                            std::string& source) {
        if (!space)
            return false;
        auto folded = upper_name(name);
        // a batch being gathered isn't in the store yet - TODO 665
        if (gathered) {
            if (const auto* g = gathered->find(space->canonical(), folded)) {
                if (!*g)
                    return false;
                source = **g;
                return true;
            }
        }
        composite q;
        auto key = function_key(q, art::value_type{folded.data(), folded.size()});
        barch::sharded_store store(space);
        return store.search(key, [&](const art::node_ptr& n) {
            auto v = n.const_leaf()->get_value();
            source.assign(v.chars(), v.size);
        });
    }

    /**
     * where a global function lives: the default key space.
     *
     * It was `configuration` at first, which is the wrong home now that functions are
     * ordinary keys - configuration holds `<name>.foreign` settings and is a store
     * with a job of its own. The default space is where an unqualified client already
     * works, so a function written there being callable everywhere reads as defining
     * something at the top level rather than as a special case.
     *
     * The consequence, which is symmetrical rather than a gap: there is no way to
     * write a function that is *only* in the default space, because the default space
     * is the global namespace.
     */
    static key_space_ptr global_space() {
        return get_default_ks();
    }



    /**
     * how the driver asks for a source.
     *
     * Unqualified (`space_name` empty): this space, then the default space, the
     * same order a bare command name uses. A nested `require("helpers")` inside
     * `require("HNSW.graph")` passes HNSW so helpers are found there first.
     *
     * Dotted (`exact`): that space only. An unknown name is not a key space and
     * must not become one, and a miss must not pick up a global of the same name.
     */
    barch::foreign::source_loader loader_for(const key_space_ptr& current) {
        return [current](const std::string& space_name, const std::string& want, bool exact,
                         std::string& source) -> bool {
            key_space_ptr space = current;
            if (!space_name.empty() && current->canonical() != space_name) {
                // a scratch used by function sync is not in the space map. An
                // unqualified require still means *this* store, not "no such space".
                if (auto s = stand_in::find(space_name)) {
                    space = s;
                } else if (!barch::keyspace_exists(space_name)) {
                    if (exact)
                        return false;
                } else {
                    space = barch::get_keyspace(space_name);
                    // the name as written may not be the canonical one
                    if (auto s = stand_in::find(space->canonical()))
                        space = s;
                }
            }
            art::value_type n{want.data(), want.size()};
            if (read_source(space, n, source))
                return true;
            if (exact)
                return false;
            auto global = global_space();
            if (auto s = stand_in::find(global->canonical()))
                global = s;
            if (global == space)
                return false;
            return read_source(global, n, source);
        };
    }

    bool source_of(const key_space_ptr& space, const std::string& name, std::string& out) {
        auto folded = upper_name(art::value_type{name.data(), name.size()});
        return loader_for(space)("", folded, false, out);
    }

    /** does this user hold every category the command asks for? */
    static bool allowed(const heap::vector<bool>& needs, const heap::vector<bool>& has) {
        if (has.size() < needs.size())
            return false;
        for (size_t i = 0; i < needs.size(); ++i) {
            if (needs[i] && !has[i])
                return false;
        }
        return true;
    }

    /**
     * What `barch.call` does. Runs an ordinary command on a caller of its own and
     * hands the reply back, refusing the kinds a script has no way to survive.
     *
     * The sub-caller is the point: `rpc_caller::call` clears results, errors and args
     * on the way in, so handing a script the caller that is answering the client would
     * destroy the reply being built. `finish_call_buffer` solves the same problem the
     * same way for EXEC.
     */
    /**
     * What one connection reuses across every `barch.call` its scripts make.
     *
     * The sub caller used to be built per command, and an `rpc_caller` is not a cheap
     * thing to build: `update_routes()`, then a real AUTH through the auth shard, plus
     * a function state holder and a copy of the global ACL vector. Since `call()`
     * clears args, errors, results and temp at its head, one caller serves any number
     * of commands - so it is built once, on the first call that needs it, and lives as
     * long as the interface does. See TODO 140.
     *
     * `busy` is for re-entrancy. CALLF is an ordinary built-in, so a script can reach a
     * script, and the inner call would otherwise clear the results the outer is still
     * in the middle of producing. Nesting is rare, so it just builds a fresh caller for
     * the duration rather than keeping a stack of them.
     */
    struct sub_caller_state {
        rpc_caller sub{};
        bool busy = false;
        /** the command table, held rather than re-fetched: a shared_ptr copy per call */
        std::shared_ptr<function_map> table{functions_by_name()};
        /** names already resolved, keyed as the script wrote them so no case folding */
        heap::string_map<const barch_info*> known{};
    };

    /*
     * Where a script's command goes: the function's own space when `name` is empty,
     * otherwise the named one - `sp:call(...)`, TODO 378. The name has to be a key
     * space already; naming one here must not make it, the same rule barch.space
     * keeps.
     */
    static key_space_ptr command_target(const key_space_ptr& own, const std::string& name,
                                        std::string& err) {
        if (name.empty())
            return own;
        if (!barch::keyspace_exists(name)) {
            err = "FUNCTION no key space called " + name;
            return nullptr;
        }
        auto s = barch::get_keyspace(name);
        if (!s)
            err = "FUNCTION no key space called " + name;
        return s;
    }

    /*
     * A script parked on a key lock - TODO 731. It waits on the lock's shard under the
     * lock's wake name (tx_lock_wake_key), the way a parked client does, so the lock let
     * go of wakes it, and it passes the turn on once it gets in. Or the wait's time is
     * up first, and the timer wakes it to answer TXLOCKTIMEOUT. Whichever is first wakes
     * it, once.
     */
    struct script_lock_park final : barch::abstract_session, barch::foreign::lock_parking,
                                    std::enable_shared_from_this<script_lock_park> {
        key_space_ptr space;
        std::string lock;                       // tx_locks::key_of form
        std::string owner;                      // the transaction's id, empty for a plain write
        std::shared_ptr<barch::tx_status> status;
        std::string command;
        barch::tx_lock_busy busy;
        std::chrono::steady_clock::time_point until;

        barch::mutex m;
        std::function<void()> wake BARCH_GUARDED_BY(m);
        bool fired BARCH_GUARDED_BY(m){false};
        bool by_lock BARCH_GUARDED_BY(m){false};

        [[nodiscard]] const std::string& key() const override { return lock; }
        [[nodiscard]] bool behind_parked() const override { return busy.behind_parked; }

        // the one it parked on, which a range sharded space may route the key away
        // from by the time its time is up - TODO 771
        shard_ptr parked_on;

        [[nodiscard]] shard_ptr shard() {
            if (!parked_on)
                parked_on = space->get(space->get_shard_index(art::value_type(lock.data(), lock.size())));
            return parked_on;
        }

        void park(std::function<void()> w) override;

        // the lock was let go of, under the shard's latch
        void do_block_continue(const std::string&) override { fire(true); }

        void time_up() {
            {
                barch::lock_guard l(m);
                if (fired)
                    return;
            }
            if (auto t = shard()) {
                std::unique_lock latch(t->get_latch());
                t->erase_rpc_block(barch::tx_lock_wake_key(lock), shared_from_this());
            }
            fire(false);
        }

        void fire(bool woken_by_lock) {
            std::function<void()> w;
            {
                barch::lock_guard l(m);
                if (fired)
                    return;
                fired = true;
                by_lock = woken_by_lock;
                w = std::move(wake);
            }
            barch::tx_lock_waiting(status.get(), command, nullptr);
            if (w)
                w();
        }

        void went_on() override {
            bool pass = false;
            {
                barch::lock_guard l(m);
                std::swap(pass, by_lock);
            }
            if (pass)
                barch::tx_lock_wake(space, {lock});
        }
    };

    /*
     * Wakes a parked script when its wait is up - TODO 731. One thread for all of them,
     * started the first time one parks. Never torn down: it only ever waits on its own
     * condition, and a waiter that's gone by the time it's due is skipped.
     */
    class lock_wait_timer {
        barch::mutex m;
        std::condition_variable cv;
        std::multimap<std::chrono::steady_clock::time_point, std::weak_ptr<script_lock_park>> due BARCH_GUARDED_BY(m);
        bool started BARCH_GUARDED_BY(m){false};

        void run() {
            barch::unique_lock l(m);
            for (;;) {
                if (due.empty()) {
                    cv.wait(l.std_lock());
                    continue;
                }
                const auto first = due.begin()->first;
                if (std::chrono::steady_clock::now() < first) {
                    cv.wait_until(l.std_lock(), first);
                    continue;
                }
                auto w = due.begin()->second;
                due.erase(due.begin());
                l.unlock();
                if (auto p = w.lock())
                    p->time_up();
                l.lock();
            }
        }

    public:
        void add(std::chrono::steady_clock::time_point at, std::weak_ptr<script_lock_park> p) {
            barch::lock_guard l(m);
            due.emplace(at, std::move(p));
            if (!started) {
                started = true;
                std::thread([this] { run(); }).detach();
            }
            cv.notify_one();
        }
    };

    static lock_wait_timer& lock_timer() {
        static auto* t = new lock_wait_timer();
        return *t;
    }

    void script_lock_park::park(std::function<void()> w) {
        {
            barch::lock_guard l(m);
            wake = std::move(w);
        }
        barch::tx_lock_waiting(status.get(), command, &busy);
        auto t = shard();
        if (!t) {
            fire(false);
            return;
        }
        {
            std::unique_lock latch(t->get_latch());
            t->add_rpc_block(barch::tx_lock_wake_key(lock), shared_from_this());
        }
        lock_timer().add(until, weak_from_this());
        // let go of just before it was on the list: nothing would wake it
        barch::tx_lock_recheck(space, owner, lock);
    }

    /*
     * A lock a script's call found held where the call can park - TODO 731, 987:
     * recorded in `w.pending` for the driver to park the call on (returning empty),
     * or, once the wait is up, why it can't go on, for the call to fail with. `t`
     * is the transaction it runs in, null for a plain write.
     */
    static std::string script_lock_busy(barch::foreign::lock_wait& w, const key_space_ptr& space,
                                        const std::shared_ptr<barch::tx_session>& t, barch::tx_lock_busy busy,
                                        std::string command) {
        const auto now = std::chrono::steady_clock::now();
        if (w.until == std::chrono::steady_clock::time_point{})
            w.until = now + std::chrono::milliseconds(barch::get_tx_lock_wait_ms());
        if (now >= w.until)
            return t ? barch::tx_lock_timed_out(*t, busy) : barch::tx_plain_timed_out(busy);
        auto p = std::make_shared<script_lock_park>();
        p->space = space;
        p->lock = busy.key;
        p->owner = t ? t->id : std::string();
        p->status = t ? t->status : nullptr;
        p->command = std::move(command);
        p->busy = std::move(busy);
        p->until = w.until;
        w.pending = std::move(p);
        return {};
    }

    static barch::foreign::command_runner runner_for(caller& outer) {
        auto held = std::make_shared<std::shared_ptr<sub_caller_state>>();
        // the guard, not `outer` itself: a parked call can outlive its caller - see
        // caller::guard, TODO 559
        return [g = outer.guard(), held](const std::string& space, const heap::vector<std::string>& argv,
                                         Variable& out, std::string& err) -> bool {
            if (argv.empty()) {
                err = "barch.call needs a command name";
                return false;
            }
            if (!*held)
                *held = std::make_shared<sub_caller_state>();
            auto& st = **held;

            /*
             * The name as the script wrote it is the cache key, so a loop calling the
             * same command pays for the case folding and the table lookup once. What
             * is cached is only that the name resolves and to what - every check that
             * can change between calls stays below.
             */
            const barch_info* fn = nullptr;
            auto seen = st.known.find(argv[0]);
            if (seen != st.known.end()) {
                fn = seen->second;
            } else {
                std::string name = argv[0];
                for (auto& ch : name) {
                    ch = (char) toupper((unsigned char) ch);
                }
                // a transaction is the connection's, not the script's. MULTI on a caller
                // nobody is going to EXEC just swallows everything after it
                if (name == "MULTI" || name == "EXEC" || name == "DISCARD" || name == "WATCH"
                    || name == "UNWATCH") {
                    err = "FUNCTION cannot call " + name;
                    return false;
                }
                auto f = st.table->find(name);
                if (f == st.table->end()) {
                    err = "FUNCTION unknown command '" + name + "'";
                    return false;
                }
                // an asynchronous command expects to own a worker and answer later; there
                // is nowhere for that answer to go from inside a script
                if (f->second.is_asynch) {
                    err = "FUNCTION cannot call '" + name + "', it is asynchronous";
                    return false;
                }
                fn = &f->second;
                st.known.emplace(argv[0], fn);
            }
            // what's needed from the caller, read under its guard and copied, so the
            // command below runs without holding it
            barch::key_space_ptr target;
            heap::vector<bool> rights;
            int outer_depth = 0;
            // the connection's transaction, which the script's commands share - TODO 705
            std::shared_ptr<barch::tx_session> outer_tx;
            {
                barch::lock_guard lock(g->mu);
                if (!g->c) {
                    err = "FUNCTION the connection that started this call has closed";
                    return false;
                }
                caller& outer = *g->c;
                target = command_target(outer.kspace(), space, err);
                if (!target)
                    return false;
                // the script runs as whoever called it, so this is the check that stops a
                // function being a way round the one the connection would have failed. It
                // is asked every call, never cached: the rights can change under a session.
                // It's the caller's rights in the space the command lands in, overrides
                // and all - the global ones let a script started as `repository:...`
                // write a space nobody may - TODO 594
                rights = space.empty() ? outer.get_space_acl()
                                       : outer.acl_for(target->get_canonical_name());
                outer_depth = outer.script_depth();
                outer_tx = outer.shared_transaction();
            }
            if (!allowed(fn->cats_for(argv.size() > 1 ? std::string_view(argv[1])
                                                      : std::string_view()), rights)) {
                err = "FUNCTION not authorized to call '" + argv[0] + "'";
                return false;
            }

            /*
             * How deep this chain has gone. CALLF is an ordinary built-in, so a script
             * reaches another script through here, and each level used to start with a
             * deadline of its own - which meant the deadline bounded one call and not
             * a tree of them. Depth is carried on the caller, so it survives a nested
             * call parking and coming back on another thread. See TODO 98 E.
             */
            int depth = outer_depth + 1;
            if (depth > (int) barch::get_function_max_depth()) {
                err = std::string("FUNCTION ") + barch::foreign::too_deep_marker
                    + ", stopped at " + std::to_string(depth)
                    + " - raise function_max_depth if this is meant to recurse";
                return false;
            }

            // nested calls get their own, see sub_caller_state
            std::unique_ptr<rpc_caller> nested;
            if (st.busy)
                nested = std::make_unique<rpc_caller>();
            rpc_caller& sub = nested ? *nested : st.sub;
            bool mine = !nested;
            if (mine)
                st.busy = true;
            struct release {
                sub_caller_state& s; bool mine; rpc_caller& c;
                // the sub caller outlives the call, so the depth has to be put back or
                // a connection would climb towards the limit one command at a time. And
                // it lets go of the connection's transaction, so it never keeps one of
                // its own between calls - TODO 705
                ~release() {
                    if (mine) s.busy = false;
                    c.set_script_depth(0);
                    c.use_transaction(nullptr);
                    c.lock_mode = rpc_caller::lock_wait::here;
                    c.lock_busy = {};
                }
            } rel{st, mine, sub};

            // a transaction covers one space: barch.call to another isn't in it - TODO 708
            if (outer_tx && outer_tx->open && outer_tx->space && target != outer_tx->space) {
                err = "FUNCTION barch.call: a transaction is open on " + outer_tx->space->get_canonical_name()
                      + ", and a transaction covers one space (TODO 708)";
                return false;
            }
            sub.set_kspace(target);
            sub.set_script_depth(depth);
            sub.use_transaction(outer_tx);
            // a key lock that's held is only tried, where the script can park on it
            // instead of waiting here - TODO 731
            auto* lock_wait = barch::foreign::script_lock_wait();
            const bool parks = lock_wait && lock_wait->can_park();
            sub.lock_mode = parks ? rpc_caller::lock_wait::retry : rpc_caller::lock_wait::here;
            // argv goes straight in - `call` only indexes and iterates it, and copying
            // every argument into a std::vector first was pure cost
            out = sub.callv(argv, fn->call, Variable(nullptr));
            if (parks && sub.lock_busy) {
                auto busy = std::move(sub.lock_busy);
                sub.lock_busy = {};
                const bool in_tx = sub.lock_busy_in_tx;
                std::string name = argv[0];
                for (auto& ch : name)
                    ch = (char) toupper((unsigned char) ch);
                // records w.pending to park, unless the wait is up
                const auto why = script_lock_busy(*lock_wait, target, in_tx ? outer_tx : nullptr,
                                                  std::move(busy), name);
                if (lock_wait->pending)
                    return false;
                err = in_tx ? why + ": ABORTTX or COMMITTX ends it" : why;
                return false;
            }
            if (sub.has_blocks()) {
                // it parked. Nothing is going to service those blocks, and a parked
                // command has not done anything yet, so refusing here is safe
                sub.clear_blocks();
                err = "FUNCTION cannot call '" + argv[0] + "', it blocks";
                return false;
            }
            if (out.index() == var_error) {
                err = std::get<error>(out).what();
                // the refusal from further down comes back whole rather than wrapped
                // again, so the reason survives the trip up
                if (err.find(barch::foreign::too_deep_marker) != std::string::npos) {
                    auto at = err.find("FUNCTION ");
                    if (at != std::string::npos)
                        err = err.substr(at);
                }
                return false;
            }
            return true;
        };
    }

    http_ident*& http_ident_tls() {
        thread_local http_ident* p = nullptr;
        return p;
    }

    barch::foreign::command_runner runner_for_http(const key_space_ptr& space) {
        auto held = std::make_shared<std::shared_ptr<sub_caller_state>>();
        return [space, held](const std::string& in, const heap::vector<std::string>& argv,
                             Variable& out, std::string& err) -> bool {
            auto* id = http_ident_tls();
            if (!id) {
                err = "FUNCTION no HTTP user";
                return false;
            }
            if (argv.empty()) {
                err = "barch.call needs a command name";
                return false;
            }
            if (!*held)
                *held = std::make_shared<sub_caller_state>();
            auto& st = **held;
            const barch_info* fn = nullptr;
            auto seen = st.known.find(argv[0]);
            if (seen != st.known.end()) {
                fn = seen->second;
            } else {
                std::string name = argv[0];
                for (auto& ch : name)
                    ch = (char) toupper((unsigned char) ch);
                if (name == "MULTI" || name == "EXEC" || name == "DISCARD" || name == "WATCH"
                    || name == "UNWATCH") {
                    err = "FUNCTION cannot call " + name;
                    return false;
                }
                auto f = st.table->find(name);
                if (f == st.table->end()) {
                    err = "FUNCTION unknown command '" + name + "'";
                    return false;
                }
                if (f->second.is_asynch) {
                    err = "FUNCTION cannot call '" + name + "', it is asynchronous";
                    return false;
                }
                fn = &f->second;
                st.known.emplace(argv[0], fn);
            }
            auto target = command_target(space, in, err);
            if (!target)
                return false;
            // the route user's rights in the space the command lands in - the same
            // overrides barch.space asks for when a route opens one, and the route's
            // own space too, which can be one only the server writes - TODO 594
            const heap::vector<bool> there = barch::rights_in(
                target->get_canonical_name(), id->acl, barch::read_space_overrides(id->user));
            if (!allowed(fn->cats_for(argv.size() > 1 ? std::string_view(argv[1])
                                                      : std::string_view()), there)) {
                err = "FUNCTION not authorized to call '" + argv[0] + "'";
                return false;
            }
            int depth = 1;
            if (depth > (int) barch::get_function_max_depth()) {
                err = std::string("FUNCTION ") + barch::foreign::too_deep_marker;
                return false;
            }
            std::unique_ptr<rpc_caller> nested;
            if (st.busy)
                nested = std::make_unique<rpc_caller>();
            rpc_caller& sub = nested ? *nested : st.sub;
            bool mine = !nested;
            if (mine)
                st.busy = true;
            struct release {
                sub_caller_state& s; bool mine; rpc_caller& c;
                ~release() { if (mine) s.busy = false; c.set_script_depth(0); c.use_transaction(nullptr); }
            } rel{st, mine, sub};
            // the request's own session: no client is behind it - TODO 709
            if (!id->tx) {
                id->tx = std::make_shared<barch::tx_session>();
                id->tx->who = "http";       // as INFO transactions names it - TODO 720
            }
            if (id->tx->open && id->tx->space && target != id->tx->space) {
                err = "FUNCTION barch.call: a transaction is open on " + id->tx->space->get_canonical_name()
                      + ", and a transaction covers one space (TODO 708)";
                return false;
            }
            sub.set_kspace(target);
            sub.set_acl(id->user, id->acl);
            sub.set_script_depth(depth);
            sub.use_transaction(id->tx);
            out = sub.callv(argv, fn->call, Variable(nullptr));
            if (sub.has_blocks()) {
                sub.clear_blocks();
                err = "FUNCTION cannot call '" + argv[0] + "', it blocks";
                return false;
            }
            if (out.index() == var_error) {
                err = std::get<error>(out).what();
                return false;
            }
            return true;
        };
    }

    /**
     * What `barch.store` reaches. Bound to the space the function runs against.
     *
     * The one rule: each of these takes its lock, copies what it needs and lets the
     * lock go before anything is handed back. `sharded_store::range` calls its
     * callback under a shared lock, so the callback here fills a vector and the Luau
     * table is built afterwards - calling into the script from in there would be
     * script code running under a lock, which is what TODO 98 F forbids.
     */
    /**
     * the character a composite key's components are joined back with.
     *
     * A key holding the space's split is stored as several components, so rendering
     * it has to put the split back or the caller gets a key it never wrote. This is
     * the rule `push_encoded_key` uses, which is what KEYS and MIN answer with, and
     * the two have to agree or a script and a client disagree about the same key.
     *
     * A regex split has no single character to rejoin with and falls back to a space,
     * so a space configured that way cannot round trip its keys exactly. That is true
     * of KEYS today and is not made worse here.
     */
    /** what a stored function called in `space` may use - TODO 434 */
    static barch::foreign::call_limits limits_of(const key_space_ptr& space) {
        barch::foreign::call_limits l;
        l.slice_insns = space->function_slice();
        l.deadline_ms = space->function_deadline();
        l.slice_max_insns = space->function_slice_max();
        l.deadline_max_ms = space->function_deadline_max();
        l.wall_factor = barch::get_function_wall_factor();
        return l;
    }

    static char split_char(const key_space_ptr& space) {
        if (space && space->key_split.size() == 1)
            return space->key_split[0];
        return ' ';
    }

    /*
     * The category vectors below are built on first use and kept. store_for asks
     * for them from any thread - a RESP call, a queue handler, and every HTTP
     * request at once - so the map is locked, and it's node based, so a vector
     * already handed out stays where it is when another is added. It used to be a
     * dense map with no lock: two requests filling it at once corrupted the heap
     * - TODO 559.
     */
    static barch::mutex cats_mu;
    static std::unordered_map<std::string, heap::vector<bool>> cats_built BARCH_GUARDED_BY(cats_mu);

    /** one category on its own, for a right that is not about a key at all */
    static const heap::vector<bool>& cat_of(const char* a) {
        barch::lock_guard lock(cats_mu);
        auto it = cats_built.find(a);
        if (it != cats_built.end())
            return it->second;
        catmap m;
        m[a] = true;
        return cats_built.emplace(a, cats2vec(m)).first->second;
    }

    /** the categories an equivalent command would ask for */
    static const heap::vector<bool>& cats_of(const char* a, const char* b) {
        std::string k = std::string(a) + "|" + b;
        barch::lock_guard lock(cats_mu);
        auto it = cats_built.find(k);
        if (it != cats_built.end())
            return it->second;
        catmap m;
        m[a] = true;
        m[b] = true;
        m["data"] = true;
        return cats_built.emplace(k, cats2vec(m)).first->second;
    }

    /*
     * Keys in `configuration` whose name ends in "password" - `mail.password`,
     * `<space>.foreign_password` - are for barch's own C++ to read, not scripts.
     *
     * `barch.space.configuration` opens with the owner's rights like any other
     * space, so without this any stored function could read the SMTP password or a
     * foreign database's straight out of the store. To a script such a key simply
     * isn't there: get and the byte reads say absent, and a walk skips it. Writing
     * one is still allowed, since that reveals nothing. RESP is not affected - a
     * connection with the rights to USE configuration can read what it likes, and
     * barch.call runs with exactly those rights. See TODO 368.
     */
    static bool is_secret_key(const std::string& key) {
        static const char tail[] = "password";
        const size_t n = sizeof(tail) - 1;
        if (key.size() < n)
            return false;
        for (size_t i = 0; i < n; ++i) {
            if (tolower((unsigned char) key[key.size() - n + i]) != tail[i])
                return false;
        }
        return true;
    }

    /*
     * Every shard's transaction state, taken before a walk starts - TODO 416. A walk
     * over a space reaches its shards one after another, and a COMMIT between two of
     * them used to go unnoticed: the shards before it came from BEGIN and the ones
     * after it were live. Each shard is checked against this as the walk gets to it.
     */
    static heap::vector<std::pair<bool, uint64_t>> tx_states(
            const heap::vector<barch::shard_ptr>& shards) {
        heap::vector<std::pair<bool, uint64_t>> out(shards.size(), {false, 0});
        for (size_t i = 0; i < shards.size(); ++i)
            if (shards[i])
                shards[i]->tx_state(out[i].first, out[i].second);
        return out;
    }
    static const char* tx_ended = "the transaction ended during the page walk";

    /** A leaf's value from `offset`, decompressed. False when that's past the end */
    static inline bool value_from(const art::node_ptr& n, size_t offset, art::value_type& out) {
        auto cl = n.const_leaf();
        auto v = cl->get_value();
        if (cl->is_compressed())
            v = dictionary::decompress(art::space_of(n), v);
        if (offset > v.size)
            return false;
        out = {v.bytes + offset, v.size - offset};
        return true;
    }

    static barch::foreign::store_access::read_state as_store_state(barch::sharded_store::read_state st) {
        using read_state = barch::foreign::store_access::read_state;
        switch (st) {
            case barch::sharded_store::read_state::present: return read_state::present;
            case barch::sharded_store::read_state::tombed: return read_state::tombed;
            default: return read_state::absent;
        }
    }

    /*
     * A key's bytes from `offset`, handed to `cb` under the read lock - getBufferAt.
     * Past the end is absent. `cb` may throw, so the lock must unwind - TODO 961.
     */
    static barch::foreign::store_access::read_state buffer_at(
            const key_space_ptr& space, const std::string& key, size_t offset,
            const std::function<void(const void*, size_t)>& cb) {
        auto converted = space->encode_key(art::value_type{key.data(), key.size()});
        barch::sharded_store store(space);
        bool handed = false;
        auto st = store.search_state(converted.get_value(), [&](const art::node_ptr& n) {
            art::value_type v;
            if (!value_from(n, offset, v))
                return;
            cb(v.bytes, v.size);
            handed = true;
        });
        if (st == barch::sharded_store::read_state::present && !handed)
            return barch::foreign::store_access::read_state::absent;
        return as_store_state(st);
    }

    /** A run's encoded keys. Only the ones used are constructed */
    class encoded_run {
    public:
        enum { most = 32 }; // with_keys_read's run
    private:
        using key = conversion::comparable_key;
        alignas(key) unsigned char room[most][sizeof(key)];
        size_t made = 0;
    public:
        encoded_run() {} // not `= default`, which lets `{}` zero the room
        encoded_run(const encoded_run&) = delete;
        encoded_run& operator=(const encoded_run&) = delete;
        ~encoded_run() {
            while (made) std::launder(reinterpret_cast<key*>(room[--made]))->~key();
        }
        art::value_type add(const key_space& space, const std::string& k) {
            auto* at = new (room[made]) key(space.encode_key(art::value_type{k.data(), k.size()}));
            ++made;
            return at->get_value();
        }
    };

    /*
     * buffer_at for many keys - getBuffers, TODO 910. Each run of 32 takes each of its
     * shards' locks once - TODO 960.
     */
    static void buffers_at(
            const key_space_ptr& space, const std::vector<std::string>& asked, size_t offset,
            const std::function<void(size_t, barch::foreign::store_access::read_state,
                                     const void*, size_t)>& cb) {
        using read_state = barch::foreign::store_access::read_state;
        barch::sharded_store store(space, barch::sharded_store::borrow);
        // a run at a time, on the stack. with_keys_read takes the same size of run
        for (size_t first = 0; first < asked.size(); first += encoded_run::most) {
            const size_t n = std::min<size_t>(encoded_run::most, asked.size() - first);
            encoded_run converted;
            art::value_type keys[encoded_run::most];
            for (size_t i = 0; i < n; ++i)
                keys[i] = converted.add(*space, asked[first + i]);
            auto each = [&](size_t i, barch::sharded_store::read_state st,
                            const art::node_ptr& node) {
                if (st != barch::sharded_store::read_state::present) {
                    cb(first + i, as_store_state(st), nullptr, 0);
                    return;
                }
                art::value_type v;
                if (value_from(node, offset, v))
                    cb(first + i, read_state::present, v.bytes, v.size);
                else
                    cb(first + i, read_state::absent, nullptr, 0);
            };
            store.search_states(keys, n, std::ref(each));
        }
    }

    static bool cursor_at(const key_space_ptr& space, const barch::key_filter& keep, const std::string& key,
                          const barch::foreign::store_access::cursor_range& range,
                          barch::foreign::store_access::read_state& state,
                          const std::function<void(const void*, size_t)>& cb) {
        state = barch::foreign::store_access::read_state::absent;
        auto converted = space->encode_key(art::value_type{key.data(), key.size()});
        std::string kbuf;
        const auto stored = art::s_filter_key(kbuf, converted.get_value());
        // compared as a walk of the range compares them
        const bool inside = std::any_of(range.spans.begin(), range.spans.end(), [&](const auto& span) {
            return !(stored < art::value_type{span.first.data(), span.first.size()})
                   && stored < art::value_type{span.second.data(), span.second.size()};
        });
        if (!inside)
            return false;
        if (keep && !keep(stored))
            return true;
        barch::sharded_store store(space, barch::sharded_store::borrow);
        auto lent = [&cb](art::value_type v) { cb(v.bytes, v.size); };
        state = as_store_state(store.read_through(converted.get_value(), std::ref(lent)));
        return true;
    }

    static void hide_secrets(barch::foreign::store_access& s) {
        using read_state = barch::foreign::store_access::read_state;
        if (s.cursor_read) {
            s.cursor_read = [inner = std::move(s.cursor_read)](
                    const std::string& key, const barch::foreign::store_access::cursor_range& range,
                    read_state& state, const std::function<void(const void*, size_t)>& cb) {
                if (!is_secret_key(key))
                    return inner(key, range, state, cb);
                // still refused outside the range
                const bool inside = inner(key, range, state, [](const void*, size_t) {});
                state = read_state::absent;
                return inside;
            };
        }
        // a raw page has every key on it, secrets included, and there is no
        // filtering bytes that haven't been parsed - TODO 416
        s.pages = nullptr;
        s.shard_state = nullptr;
        // the same pages, whole: a save would carry the secrets out and a load
        // would put arbitrary ones in - TODO 418
        s.save_stream = nullptr;
        s.load_stream = nullptr;
        if (s.get) {
            s.get = [inner = std::move(s.get)](const std::string& key, std::string& value) {
                if (is_secret_key(key))
                    return read_state::absent;
                return inner(key, value);
            };
        }
        if (s.fetch) {
            s.fetch = [inner = std::move(s.fetch)](const std::string& key, std::string& value,
                                                   std::string& err) {
                if (is_secret_key(key))
                    return read_state::absent;
                return inner(key, value, err);
            };
        }
        if (s.getBufferAt) {
            s.getBufferAt = [inner = std::move(s.getBufferAt)](
                    const std::string& key, size_t offset,
                    const std::function<void(const void*, size_t)>& cb) {
                if (is_secret_key(key))
                    return read_state::absent;
                return inner(key, offset, cb);
            };
        }
        if (s.getBuffers) {
            // the secret keys aren't asked for at all, so a transaction doesn't log them
            s.getBuffers = [inner = std::move(s.getBuffers)](
                    const std::vector<std::string>& keys, size_t offset,
                    const std::function<void(size_t, read_state, const void*, size_t)>& cb) {
                if (std::none_of(keys.begin(), keys.end(), is_secret_key)) {
                    inner(keys, offset, cb);
                    return;
                }
                std::vector<std::string> asked;
                std::vector<size_t> at;
                for (size_t i = 0; i < keys.size(); ++i) {
                    if (is_secret_key(keys[i])) {
                        cb(i, read_state::absent, nullptr, 0);
                        continue;
                    }
                    asked.push_back(keys[i]);
                    at.push_back(i);
                }
                inner(asked, offset, [&](size_t i, read_state st, const void* p, size_t n) {
                    cb(at[i], st, p, n);
                });
            };
        }
        if (s.incrIntAt) {
            // the sum gives the old value away, so this is a read as much as a write
            s.incrIntAt = [inner = std::move(s.incrIntAt)](
                    const std::string& key, size_t offset, int width, int64_t by,
                    int64_t init, int64_t& out, std::string& err) {
                if (is_secret_key(key)) {
                    err = "FUNCTION write refused";
                    return false;
                }
                return inner(key, offset, width, by, init, out, err);
            };
        }
        if (s.range_values) {
            // left out whole, value and name: a pair is what get would answer, and get
            // says absent. So a page here can come back short, and only a walk that goes
            // on from its last key, not from an offset, sees every other pair
            s.range_values = [inner = std::move(s.range_values)](
                    const std::string& lo, const std::string& hi, int64_t limit, int64_t offset,
                    heap::vector<std::pair<std::string, std::string>>& out) {
                inner(lo, hi, limit, offset, out);
                out.erase(std::remove_if(out.begin(), out.end(), [](const auto& kv) {
                    return is_secret_key(kv.first);
                }), out.end());
            };
        }
        if (s.page) {
            s.page = [inner = std::move(s.page)](const std::string& after, size_t want,
                                                 heap::vector<barch::foreign::store_access::row>& out,
                                                 std::string& next) {
                // an empty page means the end of the walk, so a page that held only
                // secrets must not be handed back empty while there is more to read
                std::string from = after;
                for (;;) {
                    out.clear();
                    next.clear();
                    inner(from, want, out, next);
                    out.erase(std::remove_if(out.begin(), out.end(), [](const auto& r) {
                        return r.container.empty() && is_secret_key(r.key);
                    }), out.end());
                    if (!out.empty() || next.empty())
                        return;
                    from = next;
                }
            };
        }
    }

    barch::foreign::store_access store_for(const key_space_ptr& space,
                                           const heap::vector<bool>& acl,
                                           bool owner) {
        barch::foreign::store_access s;
        // what GET and SET ask for. Reading through barch.store is reading, whatever
        // route it took, so it answers to the same categories
        s.may_read = owner || allowed(cats_of("read", "keys"), acl);
        // never in a space only the server writes, however the rights were worked
        // out: every script's store comes through here - TODO 594
        s.may_write = owner || (allowed(cats_of("write", "keys"), acl) &&
                                !barch::server_written(space->get_canonical_name()));
        s.may_see_functions = owner || allowed(cats_of("read", "function"), acl);
        // outbound is asked for on its own: it is not a read, not a write and not
        // about a key, so pairing it with "data" the way cats_of does would make it
        // answer to something it has nothing to do with. See TODO 304
        s.may_reach_out = owner || allowed(cat_of("outbound"), acl);
        const char sep = split_char(space);
        // functions are the top of the key order - tfunction is 12 and sorts after
        // every other lead - so hiding them is a bound rather than a filter: stop the
        // walk where the range begins. Held by value because the composite that built
        // it does not outlive this function.
        //
        // As things stand this clamp cannot fire: a caller's bounds go through
        // encode_key, which produces tstring, tinteger and the rest but never
        // tfunction, so every bound a script can name already sorts below the range.
        // It is here for the day something hands these bounds that were not built
        // from a client's string - min and max are the two that reach the range
        // today, and they filter their single answer below
        composite fq;
        const bool hide = !s.may_see_functions;
        s.get = [space](const std::string& key,
                        std::string& value) -> barch::foreign::store_access::read_state {
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            barch::sharded_store store(space);
            // through search_state rather than search, so a cached source miss is not
            // reported as though nothing had ever been looked for - TODO 148
            auto st = store.search_state(converted.get_value(), [&](const art::node_ptr& n) {
                auto cl = n.const_leaf();
                auto v = cl->get_value();
                if (cl->is_compressed()) {
                    auto d = dictionary::decompress(art::space_of(n), v);
                    value.assign(d.chars(), d.size);
                } else {
                    value.assign(v.chars(), v.size);
                }
            });
            switch (st) {
                case barch::sharded_store::read_state::present:
                    return barch::foreign::store_access::read_state::present;
                case barch::sharded_store::read_state::tombed:
                    return barch::foreign::store_access::read_state::tombed;
                default:
                    return barch::foreign::store_access::read_state::absent;
            }
        };
        if (space->opt_foreign != barch::key_space::foreign_kind::off) {
            s.fetch = [space, get = s.get](const std::string& key, std::string& value,
                              std::string& err) -> barch::foreign::store_access::read_state {
                auto state = get(key, value);
                if (state != barch::foreign::store_access::read_state::absent)
                    return state;
                auto converted = space->encode_key(art::value_type{key.data(), key.size()});
                if (!barch::foreign::fetch_now(space, converted.get_value(), err))
                    return barch::foreign::store_access::read_state::absent;
                return get(key, value);
            };
        }
        s.exists = [space](const std::string& key) -> bool {
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            barch::sharded_store store(space);
            return store.exists(converted.get_value());
        };
        /*
         * Stored functions stay hidden from a caller without the `function`
         * category. That used to be a clamp on the encoded upper bound, and cannot
         * be now: a text range bounds two regions and a function key is in a third.
         * It is a filter on the key instead, which is what min and max already do.
         */
        // Meta keys need no filter here - TODO 527. They sort above functions, and a
        // script's bounds all encode below functions (see above), so no range it can
        // name reaches one. A filter would also cost the node count skip, which only
        // runs without one - TODO 369, 372. min and max aren't bounded, so they check.
        auto keep = hide ? barch::key_filter([](art::value_type k) {
            return !(k.size && k.bytes[0] == art::tfunction);
        }) : barch::key_filter();
        s.count = [space, keep](const std::string& lo, const std::string& hi) -> int64_t {
            return barch::text_count(space, art::value_type{lo.data(), lo.size()},
                                     art::value_type{hi.data(), hi.size()}, keep);
        };
        s.loose_count = s.count;    // tx_aware keeps it out of a transaction - TODO 810
        s.range_from = [space, sep, keep](const std::string& lo, const std::string& hi,
                                          int64_t limit, int64_t offset,
                                          heap::vector<std::string>& out) {
            // the callback runs under the lock, so it only copies - no Luau here.
            // text_range rather than the store's own: a key holding the split
            // character is a composite in another part of the tree, and a scan of
            // one region cannot see the other - TODO 260. It also takes the offset
            // down to the node count skip - TODO 369 and 372
            barch::text_range(space, art::value_type{lo.data(), lo.size()},
                              art::value_type{hi.data(), hi.size()}, limit,
                              [&](art::value_type key) {
                out.push_back(encoded_key_as_string(key, sep));
            }, keep, offset);
        };
        s.range_values = [space, sep, keep](const std::string& lo, const std::string& hi,
                                            int64_t limit, int64_t offset,
                                            heap::vector<std::pair<std::string, std::string>>& out) {
            barch::text_entries(space, art::value_type{lo.data(), lo.size()},
                                art::value_type{hi.data(), hi.size()}, limit,
                                [&](art::value_type key, art::value_type value) {
                out.emplace_back(encoded_key_as_string(key, sep), std::string(value.chars(), value.size));
            }, keep, offset);
        };
        s.range = [from = s.range_from](const std::string& lo, const std::string& hi,
                                        int64_t limit, heap::vector<std::string>& out) {
            from(lo, hi, limit, 0, out);
        };
        s.min = [space, sep, hide](std::string& key) -> bool {
            barch::sharded_store store(space);
            bool found = false;
            store.minimum([&](art::value_type k) {
                // functions sort last, so the smallest key is only ever one of them in
                // a space that holds nothing else
                if (k.size && (art::is_meta_lead(k.bytes[0])
                               || (hide && k.bytes[0] == art::tfunction)))
                    return;
                key = encoded_key_as_string(k, sep);
                found = true;
            });
            return found;
        };
        s.max = [space, sep, hide](std::string& key) -> bool {
            barch::sharded_store store(space);
            bool found = false;
            store.maximum([&](art::value_type k) {
                if (k.size && (art::is_meta_lead(k.bytes[0])
                               || (hide && k.bytes[0] == art::tfunction)))
                    return;
                key = encoded_key_as_string(k, sep);
                found = true;
            });
            return found;
        };
        s.set = [space, sep, may_write = s.may_write](const std::string& key,
                                                        const std::string& value,
                                                        std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            auto k = converted.get_value();
            art::value_type v{value.data(), value.size()};
            if (!fits_in_leaf(k.size, v.size)) {
                err = too_large_message();
                return false;
            }
            auto fc = [](const art::node_ptr&) -> void {};
            barch::sharded_store store(space);
            store.with_key_write(k, [&](const barch::shard_ptr& t) {
                art::key_options opts;
                // a whole new value, so it drops the key's deadline as SET does - TODO 769
                opts.set_keep_ttl(false);
                t->opt_insert(opts, k, v, true, fc);
            });
            return true;
        };
        s.remove = [space](const std::string& key) -> bool {
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            barch::sharded_store store(space);
            auto fc = [](art::node_ptr) -> void {};
            return store.remove(converted.get_value(), fc);
        };
        /*
         * One page of the walk. The lock is held for the copy and nothing else, so no
         * Luau runs while a shard is held and a key erased behind the walk cannot
         * matter - what is being read is a copy. See TODO 98 F2.
         */
        s.page = [space, sep, hide](const std::string& after, size_t want,
                                    heap::vector<barch::foreign::store_access::row>& out,
                                    std::string& next) {
            /*
             * The first page starts below every key there is.
             *
             * It has to be a *valid* encoded key, not just a low byte: the iterators
             * are positioned with a lower bound, and a one byte tinteger lead is not
             * a key any comparison can place - it finds nothing and the walk comes
             * back empty. The smallest int64 is the smallest key, since tinteger is
             * the lowest lead and everything else sorts above it.
             */
            conversion::comparable_key from{std::numeric_limits<int64_t>::min()};
            art::value_type lo = after.empty()
                ? from.get_value()
                : art::value_type{after.data(), after.size()};
            composite fq;
            auto fn_end = fq.create(art::ts_function, {art::ts_end});
            barch::sharded_store store(space);
            store.range(lo, fn_end, (int64_t) want + 1, [&](art::value_type k) {
                if (!k.size)
                    return;
                barch::foreign::store_access::row r;
                if (art::is_container_lead(*k.bytes)) {
                    switch (*k.bytes) {
                        case art::tcomposite_list: r.type = "list"; break;
                        case art::tcomposite_hash: r.type = "hash"; break;
                        case art::tcomposite_ordered_map: r.type = "orderedset"; break;
                        default: return;          // the bookkeeping keys name nothing
                    }
                    r.container = encoded_container_name(k);
                    if (r.container.empty())
                        return;                   // an ordered set's member index
                    unsigned nl = encoded_container_name_len(k);
                    if (nl && k.size > nl)
                        r.key = encoded_key_as_string(k.sub(nl), sep);
                } else if (*k.bytes == art::tfunction) {
                    if (hide)
                        return;                   // not this user's business - F4
                    r.type = "function";
                    r.key = encoded_key_as_string(k.sub(composite_key_size), sep);
                } else {
                    r.type = "key";
                    r.key = encoded_key_as_string(k, sep);
                }
                // the range starts *at* the key the last page ended on, so it comes
                // back first and has to go. Without this a final page holding only
                // that key would hand back the same row for ever
                std::string encoded(k.chars(), k.size);
                if (encoded == after)
                    return;
                next = encoded;
                out.push_back(std::move(r));
            });
            // deliberately no values here. Reading one per row would be a store
            // lookup for every key the walk passes, which is exactly what the lazy
            // row object exists to avoid: a filter that looks at keys and wants the
            // value of a few should pay for those few. The row reads it when asked
        };
        /*
         * Containers. One lead per kind, so the kind is looked up once and the same
         * key shape serves a list, a hash and an ordered set - see key_type.h.
         */
        auto lead_of = [](barch::container_kind k) -> art::composite_type {
            switch (k) {
                case barch::container_kind::list: return art::ts_list;
                case barch::container_kind::hash: return art::ts_hash;
                default: return art::ts_ordered_map;
            }
        };
        /*
         * An ordered set's member entry does not hold the score. It holds the key of the
         * score index - the container's prefix, then the encoded score, then the member -
         * because that is what ZADD writes so it can find and unlink the old index entry
         * when a score changes. So a reader has to cut the score back out; handing Luau
         * the raw bytes would give it something tonumber() cannot read. See ordered_api.
         */
        auto value_text = [](barch::container_kind kind, art::value_type n,
                             art::value_type raw, std::string& out) -> void {
            if (kind != barch::container_kind::ordered_map
                || raw.size < numeric_key_size) {
                out.assign(raw.chars(), raw.size);
                return;
            }
            composite pfxq;
            auto prefix = pfxq.create(art::ts_ordered_map, {conversion::convert(n)}, false);
            if (raw.size < prefix.size + numeric_key_size) {
                out.assign(raw.chars(), raw.size);
                return;
            }
            double d = conversion::enc_bytes_to_dbl(raw.sub(prefix.size, numeric_key_size));
            char buf[40];
            auto len = snprintf(buf, sizeof(buf), "%.17g", d);
            out.assign(buf, len > 0 ? (size_t) len : 0);
        };
        /*
         * An ordered set keeps two families of key under its name: the member index,
         * {IX_MEMBER, name, member}, and the score index, {name, score, member}. Only
         * the first is one entry per member, so that is the one to read and walk - a
         * walk of the plain {name, ...} prefix lands on the score index and hands back
         * the score where the member belongs. A list and a hash have the one shape.
         */
        auto member_key = [lead_of](composite& q, barch::container_kind kind,
                                    art::value_type n, art::value_type member) {
            if (kind == barch::container_kind::ordered_map)
                return q.create(art::ts_ordered_map, {conversion::empty_component(),
                                conversion::convert(n), conversion::convert(member)});
            return q.create(lead_of(kind), {conversion::convert(n),
                            conversion::convert(member)});
        };
        auto member_prefix = [lead_of](composite& q, barch::container_kind kind,
                                       art::value_type n, bool terminate) {
            if (kind == barch::container_kind::ordered_map)
                return terminate
                    ? q.create(art::ts_ordered_map, {conversion::empty_component(),
                               conversion::convert(n), art::ts_end})
                    : q.create(art::ts_ordered_map, {conversion::empty_component(),
                               conversion::convert(n)}, false);
            return terminate
                ? q.create(lead_of(kind), {conversion::convert(n), art::ts_end})
                : q.create(lead_of(kind), {conversion::convert(n)}, false);
        };
        s.container_kind = [space](const std::string& name) -> std::string {
            barch::sharded_store store(space);
            // logged: in a transaction this is a read COMMITTX checks - TODO 713
            auto k = barch::kind_of_container(store, art::value_type{name.data(), name.size()}, true);
            switch (k) {
                case barch::container_kind::list: return "list";
                case barch::container_kind::hash: return "hash";
                case barch::container_kind::ordered_map: return "orderedset";
                default: return "";
            }
        };
        s.container_get = [space, may_read = s.may_read, member_key, value_text](
                const std::string& name, const std::string& member,
                std::string& value) -> bool {
            if (!may_read)
                return false;
            barch::sharded_store store(space);
            art::value_type n{name.data(), name.size()};
            auto kind = barch::kind_of_container(store, n, true);
            if (kind == barch::container_kind::none)
                return false;
            composite q;
            auto key = member_key(q, kind, n,
                                  art::value_type{member.data(), member.size()});
            // a container's keys all live on the shard its *name* routes to, so the
            // lookup has to go there rather than wherever the whole key hashes -
            // which is why hash_api uses these scopes and not a plain search. On a
            // shard over a source, search reads through to it and logs the read in a
            // transaction, and a tomb in the overlay answers nothing - TODO 713
            bool found = false;
            store.with_container_read(n, [&](const barch::shard_ptr& t) {
                auto node = t->search(key);
                if (node.null() || !node.is_leaf)
                    return;
                value_text(kind, n, node.const_leaf()->get_value(), value);
                found = true;
            });
            return found;
        };
        s.container_set = [space, may_write = s.may_write, member_key](
                const std::string& name, const std::string& member,
                const std::string& value, std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            barch::sharded_store store(space);
            art::value_type n{name.data(), name.size()};
            auto kind = barch::kind_of_container(store, n);
            if (kind == barch::container_kind::none) {
                err = "no such container";
                return false;
            }
            if (kind == barch::container_kind::ordered_map) {
                // a member of an ordered set is two keys that have to agree, and the old
                // score index entry has to be unlinked as well. Writing just the member
                // index here would leave the set readable but wrong, so send the caller
                // to the command that does it properly
                err = "FUNCTION cannot write an ordered set member directly, use ZADD";
                return false;
            }
            composite q;
            auto key = member_key(q, kind, n,
                                  art::value_type{member.data(), member.size()});
            art::value_type v{value.data(), value.size()};
            if (!fits_in_leaf(key.size, v.size)) {
                err = too_large_message();
                return false;
            }
            auto fc = [](const art::node_ptr&) -> void {};
            store.with_container_write(n, [&](const barch::shard_ptr& t) {
                art::key_options opts;
                t->insert(opts, key, v, true, fc);
            });
            return true;
        };
        s.container_del = [space, may_write = s.may_write, member_key](
                const std::string& name, const std::string& member) -> bool {
            if (!may_write)
                return false;
            barch::sharded_store store(space);
            art::value_type n{name.data(), name.size()};
            auto kind = barch::kind_of_container(store, n);
            if (kind == barch::container_kind::none)
                return false;
            if (kind == barch::container_kind::ordered_map)
                return false;               // two keys to unlink - ZREM does it, see above
            composite q;
            auto key = member_key(q, kind, n,
                                  art::value_type{member.data(), member.size()});
            auto fc = [](art::node_ptr) -> void {};
            bool gone = false;
            store.with_container_write(n, [&](const barch::shard_ptr& t) {
                gone = t->remove(key, fc);
            });
            return gone;
        };
        s.container_page = [space, sep, may_read = s.may_read, member_prefix, value_text](
                const std::string& name, const std::string& after, size_t want,
                heap::vector<std::pair<std::string, std::string>>& out,
                std::string& next) {
            if (!may_read)
                return;
            barch::sharded_store store(space);
            art::value_type n{name.data(), name.size()};
            auto kind = barch::kind_of_container(store, n);
            if (kind == barch::container_kind::none)
                return;
            composite qpfx, qlo, qhi;
            auto pfx = member_prefix(qpfx, kind, n, false);
            auto lo = after.empty() ? pfx : art::value_type{after.data(), after.size()};
            auto hi = member_prefix(qhi, kind, n, true);
            (void) qlo;
            // every member is on the one shard the name routes to, so this walks
            // that shard rather than ranging over the space
            store.with_container_read(n, [&](const barch::shard_ptr& t) {
                size_t taken = 0;
                for (art::raw_iterator i(t, lo); i.ok() && taken < want; i.next()) {
                    auto k = i.key();
                    if (!(k < hi))
                        break;
                    std::string encoded(k.chars(), k.size);
                    if (encoded == after)
                        continue;                 // the key the last page ended on
                    // the name slice is known from the prefix that was built, and an
                    // ordered set's differs from what encoded_container_name_len measures
                    unsigned plen = pfx.size;
                    if (k.size <= plen)
                        continue;                 // the container's own bookkeeping
                    std::string value;
                    value_text(kind, n, i.value(), value);
                    out.emplace_back(encoded_key_as_string(k.sub(plen), sep),
                                     std::move(value));
                    next = encoded;
                    ++taken;
                }
            });
        };
        s.config = [space](heap::vector<std::pair<std::string, std::string>>& out) {
            out.emplace_back("name", space->get_canonical_name());
            out.emplace_back("shards", std::to_string(space->get_shard_count()));
            out.emplace_back("ordered", space->opt_ordered_keys ? "1" : "0");
            out.emplace_back("hybrid", space->opt_hybrid_keys ? "1" : "0");
            out.emplace_back("range_sharded", space->opt_range_sharded ? "1" : "0");
            out.emplace_back("foreign", space->foreign_kind_name());
            out.emplace_back("key_split", space->key_split);
        };
        /*
         * The locked region - TODO 98 F6.
         *
         * A write lock, not a read one, because the point is read-modify-write and
         * because a write lock also stops a rebalance moving the key out from under
         * the hold. One shard when a key is named, every shard in shard order when one
         * is not - never an arbitrary subset, which is what the ordering has to defend
         * against, since a fan out holding one at a time cannot form a cycle with it.
         *
         * The thread local hold is set only while the guards are alive, so every
         * acquire inside the body finds its shard already held and skips its own -
         * the shard mutex is not recursive, so that is correctness, not economy.
         */
        s.locked = [space, may_write = s.may_write](
                const std::string& key, const std::function<bool()>& body,
                std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            auto& held = barch::shard_hold::current();
            if (held.space) {
                // a region inside a region: the inner one is already covered by the
                // outer hold, and re-entering would clear the hold when it left
                err = "FUNCTION already inside a locked region";
                return false;
            }
            barch::sharded_store store(space);
            /** puts the hold back however the body leaves */
            struct release {
                ~release() { barch::shard_hold::current() = {}; }
            } rel;

            bool ran = false;
            if (key.empty()) {
                // the whole space. Taken in shard order, which is the only ordering
                // that matters here - see F6
                heap::vector<storage_release> all;
                store.each_shard([&](const barch::shard_ptr& t) {
                    all.emplace_back(t);
                });
                // the body may write to any of them as one - TODO 519
                space->note_cross_shard_write();
                held.space = space.get();
                held.all = true;
                ran = body();
            } else {
                // routed exactly the way a read of the same key is, or the region
                // would lock a shard the body then does not use
                auto converted = space->encode_key(art::value_type{key.data(), key.size()});
                barch::shard_ptr t;
                std::optional<storage_release> one;
                for (;;) {
                    t = store.shard_for(converted.get_value());
                    if (!t) {
                        err = "FUNCTION no shard for that key";
                        return false;
                    }
                    one.emplace(t);
                    // a rebalance between routing and locking leaves the lock on a
                    // shard the key has left, so route again under it - TODO 497
                    if (!space->route_moved(converted.get_value(), t))
                        break;
                    one.reset();
                }
                held.space = space.get();
                held.shard = t.get();
                ran = body();
            }
            return ran;
        };
        /*
         * A lock on a name - TODO 1018.
         *
         * A fixed table of mutexes, picked by a hash of the space and the name. Two
         * names may share one; they then wait on each other, which is slower but not
         * wrong, since a body takes no second one. No shard is held, so the body's
         * store calls lock their shards as they would outside, one at a time.
         */
        s.mutex = [space, may_write = s.may_write](
                const std::string& name, const std::function<bool()>& body,
                std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            static thread_local bool inside = false;
            if (barch::shard_hold::current().space) {
                // a shard holder must never wait here, or two threads can each wait
                // on what the other holds
                err = "FUNCTION a mutex inside a locked region";
                return false;
            }
            if (inside) {
                err = "FUNCTION already inside a mutex";
                return false;
            }
            static std::array<std::mutex, 4096> table;
            size_t h = std::hash<std::string_view>{}(name) ^
                       (std::hash<const void*>{}(space.get()) * 0x9e3779b97f4a7c15ull);
            // Spin a while before sleeping - TODO 1019. A body holds the lock for a
            // few microseconds. Sleeping on it costs a futex wake and a context
            // switch per hand off, so one busy name kept 2.6 of 8 cores busy.
            auto& m = table[h % table.size()];
            constexpr int spins = 2000;
            bool got = false;
            for (int i = 0; i < spins && !(got = m.try_lock()); ++i) {
#if defined(__x86_64__) || defined(__i386__)
                __builtin_ia32_pause();
#elif defined(__aarch64__)
                __asm__ __volatile__("yield");
#endif
            }
            if (!got)
                m.lock();
            std::lock_guard guard(m, std::adopt_lock);
            inside = true;
            struct release {
                ~release() { inside = false; }
            } rel;
            return body();
        };
        s.shard_number = [space](const std::string& key) -> int64_t {
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            return (int64_t) space->get_shard_index(converted.get_value());
        };
        s.has_lock = [space](const std::string& key) -> bool {
            barch::sharded_store store(space);
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            auto t = store.shard_for(converted.get_value());
            if (!t)
                return false;
            return barch::shard_hold::current().covers(space.get(), t.get());
        };
        s.ws_send = [space](const std::string& id, const std::string& data, bool binary,
                            std::string& err) {
            return barch::ws_send(space, id, data, binary, err);
        };
        s.ws_close = [space](const std::string& id, int code, const std::string& reason,
                             std::string& err) {
            return barch::ws_close(space, id, code, reason, err);
        };
        s.getBufferAt = [space](const std::string& key, size_t offset,
                                const std::function<void(const void*, size_t)>& cb) {
            return buffer_at(space, key, offset, cb);
        };
        s.getBuffers = [space](const std::vector<std::string>& keys, size_t offset,
                               const std::function<void(size_t, barch::foreign::store_access::read_state,
                                                        const void*, size_t)>& cb) {
            buffers_at(space, keys, offset, cb);
        };
        s.cursor_open = [space](const std::string& lo, const std::string& hi,
                                barch::foreign::store_access::cursor_range& out) {
            out.spans.clear();
            auto* log = barch::tx_reading();
            for (auto& [from, to] : barch::text_bounds(space, art::value_type{lo.data(), lo.size()},
                                                       art::value_type{hi.data(), hi.size()})) {
                const art::value_type first{from.data(), from.size()}, last{to.data(), to.size()};
                // an empty span holds no key. The log would take an empty end as no end
                if (!(first < last))
                    continue;
                if (log)
                    log->saw_range(space.get(), first, last);
                out.spans.emplace_back(std::move(from), std::move(to));
            }
        };
        s.cursor_read = [space, keep](const std::string& key, const barch::foreign::store_access::cursor_range& range,
                                      barch::foreign::store_access::read_state& state,
                                      const std::function<void(const void*, size_t)>& cb) {
            return cursor_at(space, keep, key, range, state, cb);
        };
        s.setBufferAt = [space, may_write = s.may_write](const std::string& key, size_t offset,
                                                         const void* data, size_t len,
                                                         std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            auto k = converted.get_value();
            if (k.size + offset + len > (size_t) maximum_allocation_size) {
                err = too_large_message();
                return false;
            }
            art::value_type buf{static_cast<const unsigned char*>(data), len};
            bool ok = true;
            barch::sharded_store store(space);
            store.with_key_write(k, [&](const barch::shard_ptr& t) {
                if (!t->setBufferAt(k, buf, offset)) {
                    err = too_large_message();
                    ok = false;
                }
            });
            return ok;
        };
        s.incrIntAt = [space, may_read = s.may_read, may_write = s.may_write](
                const std::string& key, size_t offset, int width, int64_t by, int64_t init,
                int64_t& out, std::string& err) -> bool {
            if (!may_read || !may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            auto converted = space->encode_key(art::value_type{key.data(), key.size()});
            auto k = converted.get_value();
            if (k.size + offset + (size_t) width > (size_t) maximum_allocation_size) {
                err = too_large_message();
                return false;
            }
            using incr_result = barch::abstract_shard::incr_result;
            auto r = incr_result::ok;
            barch::sharded_store store(space);
            store.with_key_write(k, [&](const barch::shard_ptr& t) {
                r = t->incrIntAt(k, offset, width, by, init, out);
            });
            if (r == incr_result::overflow)
                err = "FUNCTION increment or decrement would overflow";
            else if (r == incr_result::too_large)
                err = too_large_message();
            return r == incr_result::ok;
        };
        // DBSIZE's count, read the same way. Adding up get_size() with no lock
        // caught writes halfway and came back hundreds of keys short while
        // other clients only overwrote, and it counted meta keys DBSIZE leaves
        // out - TODO 602
        s.size = [space]() -> int64_t {
            barch::sharded_store store(space);
            return store.visible_size();
        };
        s.pages = [space, may_read = s.may_read](bool nodes,
                const std::function<bool(size_t, size_t, const void*, size_t)>& f,
                std::string& err) -> bool {
            if (!may_read) {
                err = "FUNCTION not authorized to read there";
                return false;
            }
            auto shards = space->get_shards();
            auto at_start = tx_states(shards);
            for (size_t i = 0; i < shards.size(); ++i) {
                if (!shards[i])
                    continue;
                barch::abstract_shard::page_walk w;
                shards[i]->start_page_walk(nodes, w);
                if (w.in_tx != at_start[i].first || w.generation != at_start[i].second) {
                    err = tx_ended;
                    return false;
                }
                for (size_t page : w.pages) {
                    heap::buffer<uint8_t> b;
                    int got = shards[i]->read_walk_page(w, page, b, err);
                    if (got < 0)
                        return false;
                    if (got == 0)
                        continue;
                    if (!f(i, page, b.data(), b.size()))
                        return true;
                }
            }
            return true;
        };
        s.shard_state = [space, may_read = s.may_read](bool free_lists, bool stats,
                const std::function<bool(size_t, const std::string&, const std::string&,
                                         const std::string&)>& f,
                std::string& err) -> bool {
            if (!may_read) {
                err = "FUNCTION not authorized to read there";
                return false;
            }
            auto shards = space->get_shards();
            auto at_start = tx_states(shards);
            for (size_t i = 0; i < shards.size(); ++i) {
                if (!shards[i])
                    continue;
                std::string leaves, nodes, block;
                bool in_tx = false;
                uint64_t gen = 0;
                bool same = true;
                if (free_lists) {
                    shards[i]->free_list_bytes(false, leaves, in_tx, gen);
                    same = same && in_tx == at_start[i].first && gen == at_start[i].second;
                    shards[i]->free_list_bytes(true, nodes, in_tx, gen);
                    same = same && in_tx == at_start[i].first && gen == at_start[i].second;
                }
                if (stats) {
                    shards[i]->stats_bytes(block, in_tx, gen);
                    same = same && in_tx == at_start[i].first && gen == at_start[i].second;
                }
                if (!same) {
                    err = tx_ended;
                    return false;
                }
                if (!f(i, leaves, nodes, block))
                    return true;
            }
            return true;
        };
        s.save_stream = [space, may_read = s.may_read](
                const std::function<bool(const char*, size_t, uint64_t, size_t)>& emit,
                std::string& err) -> bool {
            if (!may_read) {
                err = "FUNCTION not authorized to read there";
                return false;
            }
            return barch::stream_save_space(space, emit, err);
        };
        s.load_stream = [space, may_write = s.may_write](
                const std::function<bool(uint64_t, size_t, std::string&)>& next,
                std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            // the stream goes into this node's copy only - TODO 663
            if (space->has_raft()) {
                err = "load_stream changes this node's copy only, so a space replicated with Raft refuses it";
                return false;
            }
            return barch::stream_load_space(space, next, err);
        };
        /*
         * The space's zstd dictionary, the same pair DICTIONARY reads and writes,
         * so a backup taken from a script can carry it - TODO 458. Gated on the
         * same rights as a key read and write, and answering false when
         * compression is off, which the script sees as nil rather than an error.
         */
        s.get_dictionary = [space, may_read = s.may_read](heap::vector<uint8_t>& out) -> bool {
            if (!may_read || !barch::get_compression_enabled())
                return false;
            return dictionary::get(space->get_name(), out);
        };
        s.set_dictionary = [space, may_write = s.may_write](const std::string& data,
                                                            std::string& err) -> bool {
            if (!may_write) {
                err = "FUNCTION not authorized to write there";
                return false;
            }
            if (!barch::get_compression_enabled()) {
                err = "compression is off";
                return false;
            }
            return dictionary::set(space, art::value_type{data.data(), data.size()}, err);
        };
        if (space->canonical() == "configuration")
            hide_secrets(s);
        return s;
    }

    barch::foreign::store_access store_for(const key_space_ptr& space,
                                           const heap::vector<bool>& acl) {
        return store_for(space, acl, false);
    }

    barch::foreign::store_access store_for_owner(const key_space_ptr& space) {
        heap::vector<bool> none;
        return store_for(space, none, true);
    }

    /*
     * barch.store through the session's transaction - TODO 707.
     *
     * A connection's script interface, and the store in it, is built once and kept
     * (TODO 98 F5), against the space. So a script in a transaction read and wrote that
     * space straight past it. This wraps the store: every call asks the session's
     * transaction, at the time of the call, where to go.
     * - None open: the space, as before.
     * - Open on this store's space: the transaction's overlay, through a store built for
     *   it the same way (once per overlay), with the read log open so reads are checked
     *   at COMMITTX, as a transaction command's are.
     * - Open on another space: refused. A transaction covers one space.
     * The range reads (range, count, min, max and the page walk) go through the overlay
     * too, as RANGE and COUNT do: they read the snapshot, and each is logged for the
     * phantom check at COMMITTX (TODO 701). So do the in-place writes (setBufferAt and
     * incrIntAt), which copy the whole value into the overlay first (TODO 737). Inside a
     * transaction some calls are refused, saying why: the ones that would reach past the
     * overlay (locked regions, a collection's member walk, writes to collections, raw
     * pages and streams, the dictionary). A few always go to the space: its
     * configuration, which lock a region holds, and its dictionary.
     */
    namespace {
        struct store_route {
            barch::foreign::store_access plain;
            key_space_ptr space;
            heap::vector<bool> acl;
            // the session's transaction at the time of a call: asked each time, since a
            // script's sub caller takes its connection's for one call at a time (TODO 705)
            std::function<std::shared_ptr<barch::tx_session>()> session;
            // the store over the transaction's overlay, which the transaction keeps
            // (kept_with_overlay), so this doesn't hold the overlay past it - TODO 771
            struct over_store {
                key_space_ptr overlay;
                barch::foreign::store_access over;
            };
            std::weak_ptr<over_store> over;
            bool owner{false};      // a run the server makes, with no ACL - TODO 709
            bool checked{false};    // a client's call, whose plain writes meet the key locks
        };
        using store_route_ptr = std::shared_ptr<store_route>;
        /*
         * Where a call goes in a transaction. Most are named as the command that does the
         * same instead (see route): taken if a client's command is, and locked like one.
         * `optimistic` is taken on the overlay, but refused in a pessimistic transaction:
         * it reads a collection, and the locks cover keys and ranges, not collections.
         */
        enum class in_tx { overlay, optimistic, refused, plain };

        template<typename... A>
        std::pair<const std::string*, const std::string*> span_of_args(const std::string& lo, const std::string& hi,
                                                                       A&&...) { return {&lo, &hi}; }
        template<typename... A>
        std::pair<const std::string*, const std::string*> span_of_args(A&&...) { return {nullptr, nullptr}; }

        template<typename... A>
        const std::string* key_of_args(const std::string& key, A&&...) { return &key; }
        template<typename... A>
        const std::string* key_of_args(A&&...) { return nullptr; }

        template<typename... A>
        const std::vector<std::string>* keys_of_args(const std::vector<std::string>& keys, A&&...) { return &keys; }
        template<typename... A>
        const std::vector<std::string>* keys_of_args(A&&...) { return nullptr; }

        /*
         * A call as the command a client would send for it - TODO 757: get(key) is GET key,
         * range(lo, hi, ...) is RANGE lo hi, size is KEYS. tx_lock takes the locks from that,
         * the same as for the client's command (TODO 732, 749). Empty when it locks nothing.
         */
        template<typename... A>
        std::vector<std::string> as_command(const char* as, A&... a) {
            const std::string name(as);
            if (name == "KEYS")
                return {name};
            if (barch::tx_walks(name)) {
                const auto [lo, hi] = span_of_args(a...);
                if (lo && hi)
                    return {name, *lo, *hi};
                return {"KEYS"};
            }
            if (const std::string* key = key_of_args(a...))
                return {name, *key};
            // getBuffers: MGET k1 k2 ... - TODO 910
            if (const std::vector<std::string>* keys = keys_of_args(a...)) {
                if (keys->empty())
                    return {};
                std::vector<std::string> command{name};
                command.insert(command.end(), keys->begin(), keys->end());
                return command;
            }
            return {};
        }

        // the locks a pessimistic transaction needs for `command`, taken, or why not.
        // Returns false when a lock is held and `w->pending` was set to park on it.
        bool lock_as(const std::shared_ptr<barch::tx_session>& t, const std::vector<std::string>& command,
                     const char* what) {
            if (command.empty())
                return true;
            std::string why;
            // only tried where the script can park on it instead - TODO 731
            auto* w = barch::foreign::script_lock_wait();
            if (w && w->can_park()) {
                barch::tx_lock_busy busy;
                why = barch::tx_lock(*t, command[0], command, &busy);
                if (why.empty() && busy) {
                    why = script_lock_busy(*w, t->space, t, std::move(busy), std::string("barch.store.") + what);
                    if (w->pending)
                        return false;
                }
            } else {
                why = barch::tx_lock(*t, command[0], command);
            }
            if (!why.empty())
                throw std::runtime_error(why);  // as it is, so a retry can tell TXDEADLOCK
            return true;
        }

        template<typename T> struct routed;
        template<typename R, typename... A> struct routed<std::function<R(A...)>> {
            using fn = std::function<R(A...)>;
            static fn make(const store_route_ptr& r, fn barch::foreign::store_access::* m, const char* what,
                           in_tx how, const char* as) {
                if (!(r->plain.*m))
                    return {};
                return [r, m, what, how, as](A... a) -> R {
                    auto t = r->session ? r->session() : nullptr;
                    if (!t || !t->open || how == in_tx::plain) {
                        /*
                         * The shards refuse a client's write a key another transaction
                         * holds. CALLF's first slice runs inside that check. A slice
                         * after a park runs on a pool thread, outside it, and wrote
                         * through the lock - TODO 869.
                         */
                        std::optional<barch::tx_locks::guard_scope> lock_checked;
                        if (r->checked)
                            lock_checked.emplace(true);
                        return (r->plain.*m)(std::forward<A>(a)...);
                    }
                    if (t->space != r->space)
                        throw std::runtime_error(std::string("FUNCTION barch.store.") + what +
                                                 ": a transaction is open on another space, and a transaction "
                                                 "covers one space (TODO 707)");
                    if (how == in_tx::refused)
                        throw std::runtime_error(std::string("FUNCTION barch.store.") + what +
                                                 " isn't taken in a transaction yet (TODO 707)");
                    // past a limit, or open too long: it can only be ended - TODO 701
                    if (const auto& why = barch::tx_before(*t); !why.empty())
                        throw std::runtime_error(std::string("FUNCTION barch.store.") + what + ": " + why);
                    if (t->pessimistic) {
                        if (how == in_tx::optimistic)
                            throw std::runtime_error(std::string("FUNCTION barch.store.") + what +
                                                     " isn't taken in a pessimistic transaction: it locks keys and"
                                                     " ranges, not collections, so what it reads could change"
                                                     " (TODO 732)");
                        if (as && !lock_as(t, as_command(as, a...), what)) {
                            if constexpr (std::is_void_v<R>)
                                return;
                            else
                                return R{};
                        }
                    }
                    auto kept = r->over.lock();
                    if (!kept || kept->overlay != t->overlay) {
                        kept = std::make_shared<store_route::over_store>();
                        kept->overlay = t->overlay;
                        kept->over = store_for(t->overlay, r->acl, r->owner);
                        // the overlay isn't named configuration, so store_for didn't
                        // hide them - TODO 963
                        if (r->space->canonical() == "configuration")
                            hide_secrets(kept->over);
                        t->kept_with_overlay.push_back(kept);
                        r->over = kept;
                    }
                    auto& over = kept->over;
                    if (!(over.*m))
                        throw std::runtime_error(std::string("FUNCTION barch.store.") + what +
                                                 " isn't available in a transaction");
                    // on the overlay, the way a client's command runs there - TODO 757
                    if constexpr (std::is_void_v<R>) {
                        const auto& why = barch::tx_step(*t, [&](const key_space_ptr&) {
                            (over.*m)(std::forward<A>(a)...);
                        });
                        if (!why.empty())
                            throw std::runtime_error(std::string("FUNCTION barch.store.") + what + ": " + why);
                    } else {
                        std::optional<R> answer;
                        const auto& why = barch::tx_step(*t, [&](const key_space_ptr&) {
                            answer.emplace((over.*m)(std::forward<A>(a)...));
                        });
                        if (!why.empty())
                            throw std::runtime_error(std::string("FUNCTION barch.store.") + what + ": " + why);
                        return std::move(*answer);
                    }
                };
            }
        };
        // a call with no command of its own: `how` says where it goes, and it locks nothing
        template<typename F>
        void route(barch::foreign::store_access& out, const store_route_ptr& r,
                   F barch::foreign::store_access::* m, const char* what, in_tx how) {
            out.*m = routed<F>::make(r, m, what, how, nullptr);
        }
        /*
         * A call that does what the command `as` does - TODO 757: taken in a transaction if
         * that command is (tx_takes, tx_walks), and locked as it is in a pessimistic one.
         * So what a transaction takes and locks is decided in one place for both.
         */
        template<typename F>
        void route(barch::foreign::store_access& out, const store_route_ptr& r,
                   F barch::foreign::store_access::* m, const char* what, const char* as) {
            const bool taken = barch::tx_takes(as) || barch::tx_walks(as);
            out.*m = routed<F>::make(r, m, what, taken ? in_tx::overlay : in_tx::refused, as);
        }
    }

    barch::foreign::store_access tx_aware(barch::foreign::store_access plain, const key_space_ptr& space,
                                          const heap::vector<bool>& acl,
                                          std::function<std::shared_ptr<barch::tx_session>()> session,
                                          bool owner, bool checked) {
        auto r = std::make_shared<store_route>();
        r->plain = std::move(plain);
        r->space = space;
        r->acl = acl;
        r->session = std::move(session);
        r->owner = owner;
        r->checked = checked;
        barch::foreign::store_access out;
        out.may_read = r->plain.may_read;
        out.may_write = r->plain.may_write;
        out.may_see_functions = r->plain.may_see_functions;
        out.may_reach_out = r->plain.may_reach_out;
        using sa = barch::foreign::store_access;
        route(out, r, &sa::get, "get", "GET");
        route(out, r, &sa::fetch, "fetch", "GET");
        route(out, r, &sa::exists, "exists", "EXISTS");
        route(out, r, &sa::size, "size", "KEYS");
        route(out, r, &sa::set, "set", "SET");
        route(out, r, &sa::remove, "remove", "DEL");
        route(out, r, &sa::container_kind, "type", in_tx::optimistic);
        route(out, r, &sa::container_get, "get", in_tx::optimistic);
        route(out, r, &sa::getBufferAt, "getBufferAt", "GET");
        route(out, r, &sa::getBuffers, "getBuffers", "MGET");
        route(out, r, &sa::shard_number, "shardNumber", in_tx::overlay);
        // the range is locked and recorded at the open, so a read does neither - TODO 962
        route(out, r, &sa::cursor_open, "cursor", "RANGE");
        route(out, r, &sa::cursor_read, "cursor", in_tx::overlay);
        route(out, r, &sa::count, "count", "COUNT");
        route(out, r, &sa::loose_count, "looseCount", in_tx::plain);
        route(out, r, &sa::range, "range", "RANGE");
        route(out, r, &sa::range_from, "range", "RANGE");
        route(out, r, &sa::range_values, "rangeValues", "RANGE");
        route(out, r, &sa::min, "min", "KEYS");
        route(out, r, &sa::max, "max", "KEYS");
        route(out, r, &sa::page, "page", "KEYS");
        route(out, r, &sa::container_set, "set", in_tx::refused);
        route(out, r, &sa::container_del, "remove", in_tx::refused);
        route(out, r, &sa::container_page, "range", in_tx::refused);
        route(out, r, &sa::locked, "locked", in_tx::refused);
        route(out, r, &sa::mutex, "mutex", in_tx::refused);
        // the whole value is copied into the overlay first, its read logged - TODO 737
        route(out, r, &sa::setBufferAt, "setBufferAt", "SET");
        route(out, r, &sa::incrIntAt, "incrIntAt", "SET");
        route(out, r, &sa::pages, "leaves", in_tx::refused);
        route(out, r, &sa::shard_state, "stats", in_tx::refused);
        route(out, r, &sa::save_stream, "save", in_tx::refused);
        route(out, r, &sa::load_stream, "load", in_tx::refused);
        route(out, r, &sa::set_dictionary, "setDictionary", in_tx::refused);
        route(out, r, &sa::config, "config", in_tx::plain);
        route(out, r, &sa::has_lock, "hasLock", in_tx::plain);
        route(out, r, &sa::get_dictionary, "getDictionary", in_tx::plain);
        out.in_transaction = [r]() {
            auto t = r->session ? r->session() : nullptr;
            return t && t->open;
        };
        out.transaction = [r](std::string& id) {
            auto t = r->session ? r->session() : nullptr;
            if (!t) {
                id.clear();
                return false;
            }
            id.assign(t->id);
            return t->open;
        };
        out.mark_run = [r](bool next) {
            auto t = r->session ? r->session() : nullptr;
            if (t)
                t->run_next = next;
        };
        out.savepoint_open = [r]() -> size_t {
            auto t = r->session ? r->session() : nullptr;
            if (!t || !t->open || !t->reads || !t->failed.empty())
                return 0;
            return t->reads->savepoint_open();
        };
        out.savepoint_close = [r](size_t depth, bool keep, std::string& err) {
            auto t = r->session ? r->session() : nullptr;
            // ended inside it (fn aborted, say): a new one doesn't have it
            if (!t || !t->open || !t->reads || t->reads->savepoint_depth() != depth)
                return true;
            if (keep) {
                t->reads->savepoint_keep();
                return true;
            }
            try {
                t->reads->savepoint_undo();
                return true;
            } catch (const std::exception& e) {
                // part of it may be back and part not, so it can't be committed now
                t->failed = std::string("ERR a savepoint could not be taken back: ") + e.what();
                err = t->failed;
                return false;
            }
        };
        out.for_update = [r](const std::string& key) {
            auto t = r->session ? r->session() : nullptr;
            if (!t || !t->open || !t->pessimistic || t->space != r->space)
                return;             // the read that follows says what's wrong, if anything
            lock_as(t, {"GETFORUPDATE", key}, "get");
        };
        // pushes aren't transactional, so they pass straight through
        out.ws_send = r->plain.ws_send;
        out.ws_close = r->plain.ws_close;
        return out;
    }

    /*
     * Commands a `transport()` of kind "resp" exposes - TODO 188.
     *
     * A stored function key used to be exactly one command, named by the key. A
     * resp transport lets one key expose several under names of its own, so a
     * name that is not a key may still be a command, and finding out means asking
     * the functions in the space what they expose.
     *
     * That answer is cached per space and thrown away whenever a function in it is
     * written or removed, which is the only thing that can change it. Building it
     * compiles every function in the space once - the price of a name that turns
     * out not to be a command at all, paid once rather than per call.
     */
    struct exposed_command {
        /** the function key that defines it */
        std::string key;
        /** the exposed name, which is also the entry passed to the driver */
        std::string method;
        heap::vector<bool> cats;
        /** the names as the script wrote them, for FUNCTIONS COMMANDS to show */
        std::vector<std::string> cat_names;
        bool is_write{false};
        bool is_data{false};
    };

    typedef heap::string_map<exposed_command> exposed_map;

    static barch::mutex& exposed_mu() {
        static barch::mutex m;
        return m;
    }

    static heap::string_map<std::shared_ptr<exposed_map>>& exposed_cache() BARCH_REQUIRES(exposed_mu()) {
        static heap::string_map<std::shared_ptr<exposed_map>> c;
        return c;
    }

    /** see function_api.h - one counter, relaxed, for the whole process */
    static std::atomic<uint64_t> the_compile_epoch{1};

    uint64_t compile_epoch() {
        return the_compile_epoch.load(std::memory_order_relaxed);
    }

    void bump_compile_epoch() {
        the_compile_epoch.fetch_add(1, std::memory_order_relaxed);
    }

    /** name -> the epoch at which it was last published. See function_api.h */
    static barch::shared_mutex published_mu;
    static heap::string_map<uint64_t> published_names BARCH_GUARDED_BY(published_mu);

    uint64_t published_at(const std::string& key) {
        barch::shared_lock lock(published_mu);
        auto it = published_names.find(key);
        return it == published_names.end() ? 0 : it->second;
    }

    void publish_compiled(const std::string& key) {
        auto now = the_compile_epoch.fetch_add(1, std::memory_order_relaxed) + 1;
        barch::lock_guard lock(published_mu);
        published_names[key] = now;
    }

    std::string compiled_key(const std::string& space, const std::string& folded_name) {
        std::string q;
        q.reserve(space.size() + folded_name.size() + 1);
        q.append(space);
        q.push_back('\0');
        q.append(folded_name);
        return q;
    }

    std::string compiled_path_key(const std::string& space, const std::string& path) {
        std::string q;
        q.reserve(space.size() + path.size() + 2);
        q.append(space);
        q.push_back('\0');
        q.push_back('\x01');
        q.append(path);
        return q;
    }

    /** see function_api.h - the SETF ... AOT set. Plain mutex: touched on
     *  write and on cold compile only, never on a warm call. */
    static barch::mutex aot_mu;
    static heap::string_map<char> aot_names BARCH_GUARDED_BY(aot_mu);

    bool wants_aot(const std::string& qualified_key) {
        barch::lock_guard lock(aot_mu);
        return aot_names.find(qualified_key) != aot_names.end();
    }

    void set_aot(const std::string& qualified_key, bool on) {
        barch::lock_guard lock(aot_mu);
        if (on)
            aot_names[qualified_key] = 1;
        else
            aot_names.erase(qualified_key);
    }

    void clear_aot(const std::string& qualified_key) {
        barch::lock_guard lock(aot_mu);
        aot_names.erase(qualified_key);
    }

    /**
     * bumped by every definition change, which all come through forget_exposed. The
     * server's own kept states drop what they compiled when it moves, so a queue,
     * cron or fs handler sees a plain SETF the way it did when each call compiled
     * afresh - TODO 437
     */
    static std::atomic<uint64_t> definitions_changed{0};

    void forget_exposed(const std::string& space) {
        definitions_changed.fetch_add(1, std::memory_order_acq_rel);
        barch::lock_guard lk(exposed_mu());
        exposed_cache().erase(space);
    }

    /** every category a resp transport names has to be one that exists */
    static bool check_resp_spec(const barch::foreign::resp_spec& spec, std::string& err) {
        auto& valid = get_category_map();
        for (const auto& m : spec.methods) {
            if (m.name.find('.') != std::string::npos) {
                err = "a '.' not allowed in an exposed command name";
                return false;
            }
            for (const auto& c : m.categories) {
                if (c == "all")
                    continue;
                if (!valid.count(c)) {
                    err = "unknown category '" + c + "' for '" + m.name + "'";
                    return false;
                }
            }
        }
        return true;
    }

    static heap::vector<bool> cats_of(const std::vector<std::string>& names) {
        catmap m;
        for (const auto& c : names)
            m[c] = true;
        return cats2vec(m);
    }

    /*
     * A cron transport() only makes sense stored where the scheduler looks for it,
     * and its schedule has to be a schedule - both are checked at SETF time rather
     * than left for the scheduler to discover on its next tick. See TODO 249.
     */
    static bool check_cron_spec(const key_space_ptr& space, const std::string& folded,
                                const barch::foreign::cron_spec& spec, std::string& err) {
        if (space->canonical() != "configuration" || folded.rfind("CRON/JOBS/", 0) != 0) {
            err = "a cron service() belongs under configuration:cron/jobs/<name>";
            return false;
        }
        uint64_t ms;
        if (!spec.every.empty() && !barch::cron::parse_duration(spec.every, ms, err))
            return false;
        if (!spec.cron.empty()) {
            barch::cron::expr e;
            if (!barch::cron::parse_expr(spec.cron, e, err))
                return false;
        }
        if (!spec.jitter.empty() && !barch::cron::parse_duration(spec.jitter, ms, err))
            return false;
        if (!barch::keyspace_exists(spec.space)) {
            // not fatal - a target that is not loaded yet is exactly what a
            // scheduled tick already knows how to skip, see cron.cpp run_job -
            // but a name that could never be a key space at all is a typo worth
            // catching now rather than on every tick from here on
            if (!check_ks_name(spec.space)) {
                err = "'" + spec.space + "' is not a key space name";
                return false;
            }
        }
        return true;
    }

    /*
     * A queue declaration, checked when it is stored rather than on a tick -
     * TODO 366. Same argument as check_cron_spec: a consumer that has to
     * rediscover a bad declaration every time it looks is a log line a minute,
     * and the person who typed it has gone.
     *
     * What is checked here and not in the luau reader is everything that needs
     * something outside the transport table: where the key lives, whether the
     * durability and the poll are things the configuration parsers understand,
     * and whether the name could be a file.
     */
    static bool check_queue_spec(const key_space_ptr& space, const std::string& folded,
                                 const barch::foreign::queue_spec& spec, std::string& err) {
        if (space->canonical() != "configuration" || folded.rfind("QUEUES/", 0) != 0) {
            err = "a queue service() belongs under configuration:queues/<name>";
            return false;
        }
        /*
         * The name becomes a file name, so it is an allow list rather than a
         * list of things to forbid. A queue called "../../etc/passwd" would
         * otherwise be a way of choosing where barch writes, which is not what
         * naming a destination is for - and the allow list covers the slash, the
         * backslash and the nul without needing a check each.
         */
        for (unsigned char c : spec.name) {
            if (!isalnum(c) && c != '_' && c != '-' && c != '.') {
                err = "a queue name takes letters, digits, '_', '-' and '.' - '"
                      + spec.name + "' does not";
                return false;
            }
        }
        // these two pass the allow list and are still not names
        if (spec.name == "." || spec.name == "..") {
            err = "'" + spec.name + "' is not a queue name";
            return false;
        }
        barch::sync_policy sync;
        if (!barch::mq::parse_durability(spec.durability, sync)) {
            err = "queue service() durability is none, timer, each, checkpoint or a size like 512kb - '"
                  + spec.durability + "' is none of those";
            return false;
        }
        uint64_t ms = 0;
        if (!barch::cron::parse_duration(spec.poll, ms, err))
            return false;
        if (!barch::keyspace_exists(spec.space)) {
            // not fatal - a target that is not loaded yet is what the consumer
            // already has to cope with - but a name that could never be a key
            // space is a typo worth catching now
            if (!check_ks_name(spec.space)) {
                err = "'" + spec.space + "' is not a key space name";
                return false;
            }
        }
        return true;
    }

    static std::shared_ptr<exposed_map> exposed_in(const key_space_ptr& space) {
        if (!space)
            return nullptr;
        const std::string canon = space->canonical();
        {
            barch::lock_guard lk(exposed_mu());
            auto it = exposed_cache().find(canon);
            if (it != exposed_cache().end())
                return it->second;
        }
        auto built = std::make_shared<exposed_map>();
        auto& catm = get_category_map();
        const size_t wr = catm.at("write");
        const size_t dp = catm.at("data");
        for (const auto& fname : names(space)) {
            std::string source;
            if (!source_in(space, fname, source))
                continue;
            barch::foreign::resp_spec spec;
            std::string err;
            if (!barch::foreign::compile_function(space->get_canonical_name(), fname,
                                                  source, loader_for(space), err, &spec))
                continue; // a function that will not compile exposes nothing
            if (!spec.is_resp)
                continue;
            for (const auto& m : spec.methods) {
                exposed_command e;
                e.key = fname;
                e.method = m.name;
                e.cats = cats_of(m.categories);
                e.cat_names = m.categories;
                e.is_write = e.cats.size() > wr && e.cats[wr];
                e.is_data = e.cats.size() > dp && e.cats[dp];
                // first definition wins, so two keys claiming one name is not a
                // silent coin toss that changes with iteration order
                built->emplace(m.name, std::move(e));
            }
        }
        barch::lock_guard lk(exposed_mu());
        auto it = exposed_cache().find(canon);
        if (it != exposed_cache().end())
            return it->second;
        return exposed_cache().emplace(canon, std::move(built)).first->second;
    }

    heap::vector<exposed_info> exposed_commands(const key_space_ptr& space) {
        heap::vector<exposed_info> out;
        auto index = exposed_in(space);
        if (!index)
            return out;
        for (const auto& e : *index) {
            exposed_info i;
            i.name = e.first;
            i.key = e.second.key;
            i.categories = e.second.cat_names;
            out.push_back(std::move(i));
        }
        std::sort(out.begin(), out.end(),
                  [](const exposed_info& a, const exposed_info& b) { return a.name < b.name; });
        return out;
    }

    /*
     * Every `kind = "cron"` transport() under configuration:cron/jobs/ - TODO 249.
     *
     * Not cached the way exposed_in is: the scheduler already rescans on its own
     * clock (see cron.cpp), so a second cache here would only be a second place to
     * remember to invalidate. Compiling a handful of small schedule declarations
     * once every scheduler tick is not the cost exposed_in was built to avoid -
     * that one is paid on every call into a space, this is paid once a tick.
     */
    heap::vector<cron_entry> cron_jobs() {
        heap::vector<cron_entry> out;
        if (!barch::is_keyspace("configuration"))
            return out;
        auto space = barch::get_keyspace("configuration");
        /*
         * Folded, because a function key is: SETF upper-cases the name before it
         * stores it, so what is on disk is CRON/JOBS/TICKER whatever was typed.
         * A job name is reported back in lower case for the same reason - the case
         * it was written in is not kept, so picking one is the honest thing.
         */
        static const char* PREFIX = "CRON/JOBS/";
        for (const auto& fname : names(space)) {
            if (fname.rfind(PREFIX, 0) != 0)
                continue;
            auto job_name = fname.substr(strlen(PREFIX));
            if (job_name.empty() || job_name.find('/') != std::string::npos)
                continue; // one level of job names, no nesting
            for (auto& ch : job_name)
                ch = (char) tolower((unsigned char) ch);
            std::string source;
            if (!source_in(space, fname, source))
                continue;
            cron_entry e;
            e.name = job_name;
            e.key = fname;
            std::string err;
            if (!barch::foreign::compile_function(space->get_canonical_name(), fname, source,
                                                  loader_for(space), err, nullptr, &e.spec)) {
                e.parse_err = err;
                out.push_back(std::move(e));
                continue;
            }
            if (!e.spec.is_cron)
                continue; // an ordinary function parked under cron/jobs/, not an entry
            out.push_back(std::move(e));
        }
        return out;
    }

    /*
     * Every `kind = "queue"` transport() under configuration:queues/ - TODO 366.
     *
     * Not cached, the same reasoning as cron_jobs: the consumer rescans on its
     * own clock, and a cache here would be a second place to remember to
     * invalidate. This is paid once a rescan, not once a call.
     */
    heap::vector<queue_entry> queue_declarations() {
        heap::vector<queue_entry> out;
        if (!barch::is_keyspace("configuration"))
            return out;
        auto space = barch::get_keyspace("configuration");
        // folded, because SETF upper-cases a name before storing it, so what is
        // on disk is QUEUES/MAIL whatever was typed. Reported back lower case
        // for the same reason: the case it was written in is not kept
        static const char* PREFIX = "QUEUES/";
        for (const auto& fname : names(space)) {
            if (fname.rfind(PREFIX, 0) != 0)
                continue;
            auto qname = fname.substr(strlen(PREFIX));
            if (qname.empty() || qname.find('/') != std::string::npos)
                continue; // one level of names, no nesting
            for (auto& ch : qname)
                ch = (char) tolower((unsigned char) ch);
            std::string source;
            if (!source_in(space, fname, source))
                continue;
            queue_entry e;
            e.name = qname;
            e.key = fname;
            std::string err;
            if (!barch::foreign::compile_function(space->get_canonical_name(), fname, source,
                                                  loader_for(space), err, nullptr, nullptr,
                                                  &e.spec)) {
                e.parse_err = err;
                out.push_back(std::move(e));
                continue;
            }
            if (!e.spec.is_queue)
                continue; // an ordinary function parked under queues/, not a declaration
            out.push_back(std::move(e));
        }
        return out;
    }

    static void start_stored(const barch::key_space_ptr& space, const std::string& name,
                             const std::vector<std::string>& args, const std::string& user,
                             call_done done);
    static bool wait_for(const barch::key_space_ptr& space, const std::string& what,
                         const std::function<void(call_done)>& start, Variable& out,
                         std::string& err);

    /** what calling a stored function at all needs, as asio_resp_session gates it */
    static const heap::vector<bool>& stored_function_cats() {
        static heap::vector<bool> cats = [] {
            catmap m;
            m["function"] = true;
            m["data"] = true;
            return cats2vec(m);
        }();
        return cats;
    }

    /*
     * The C++ side of a cron tick's call: CALLF with no connection behind it, run
     * as `user` rather than as whoever is asking, because nobody is. This is
     * deliberately not call_named - that one runs with owner rights because the
     * server itself is asking, which is exactly wrong here: a cron entry's whole
     * point is that scheduling it and doing what it does are two different rights,
     * see TODO 249 and 250, so this checks the named user's own categories the
     * way CALLF checks the connection's.
     */
    bool may_call(const barch::key_space_ptr& space, const std::string& user,
                  const std::string& call, const std::string& first_arg, std::string& err) {
        if (!space) {
            err = "no key space";
            return false;
        }
        std::string name = call;
        for (auto& ch : name)
            ch = (char) toupper((unsigned char) ch);
        // in the space it runs in: a schedule or a hook pointed at a space only the
        // server writes gets no write there - TODO 594
        auto acl = barch::rights_in(space->get_canonical_name(), acl_for_user(user),
                                    barch::read_space_overrides(user));
        auto table = functions_by_name();
        auto f = table->find(name);
        if (f != table->end()) {
            if (!allowed(f->second.cats_for(first_arg), acl)) {
                err = "'" + user + "' is not authorized to call '" + call + "'";
                return false;
            }
            return true;
        }
        /*
         * Not a builtin, so a stored function - which is the interesting case
         * and the one a schedule is usually for. Two authorizations, the same
         * two the RESP session makes: calling a stored function at all needs
         * `{function,data}`, and a name a resp transport() exposes then carries
         * its own categories on top - see TODO 188.
         */
        if (!allowed(stored_function_cats(), acl)) {
            err = "'" + user + "' is not authorized to call functions";
            return false;
        }
        auto index = exposed_in(space);
        if (index) {
            auto e = index->find(name);
            if (e != index->end() && !allowed(e->second.cats, acl)) {
                err = "'" + user + "' is not authorized to call '" + call + "'";
                return false;
            }
        }
        return true;
    }

    void call_as_async(const barch::key_space_ptr& space, const std::string& user,
                       const std::string& call, const heap::vector<std::string>& args,
                       call_done done) {
        auto fail = [&done](std::string e) { done(false, Variable(nullptr), std::move(e)); };
        std::string refused;
        if (!may_call(space, user, call, args.empty() ? std::string() : args[0], refused)) {
            fail(refused);
            return;
        }
        std::string name = call;
        for (auto& ch : name)
            ch = (char) toupper((unsigned char) ch);
        auto acl = barch::rights_in(space->get_canonical_name(), acl_for_user(user),
                                    barch::read_space_overrides(user));
        auto table = functions_by_name();
        auto f = table->find(name);
        if (f == table->end()) {
            auto index = exposed_in(space);
            if (index) {
                auto e = index->find(name);
                if (e != index->end()) {
                    // the key that exposes the name, not the name: that is what the
                    // function pool loads, and the two differ by design
                    std::vector<std::string> argv;
                    argv.push_back(e->second.method);
                    for (const auto& a : args)
                        argv.push_back(a);
                    start_stored(space, e->second.key, argv, user, std::move(done));
                    return;
                }
            }
            std::vector<std::string> argv;
            for (const auto& a : args)
                argv.push_back(a);
            start_stored(space, name, argv, user,
                         [call, done = std::move(done)](bool ok, Variable v, std::string e) {
                             if (!ok && e.empty())
                                 e = "no such command '" + call + "'";
                             done(ok, std::move(v), std::move(e));
                         });
            return;
        }
        if (f->second.is_asynch) {
            fail("cron cannot call '" + call + "', it is asynchronous");
            return;
        }
        heap::vector<std::string> argv;
        argv.push_back(call);
        for (const auto& a : args)
            argv.push_back(a);
        rpc_caller sub;
        sub.set_kspace(space);
        sub.set_acl(user, acl);
        Variable out = sub.callv(argv, f->second.call, Variable(nullptr));
        if (sub.has_blocks()) {
            sub.clear_blocks();
            fail("cron cannot call '" + call + "', it blocks");
            return;
        }
        if (out.index() == var_error) {
            fail(std::get<error>(out).what());
            return;
        }
        done(true, std::move(out), std::string{});
    }

    bool call_as_logged(const barch::key_space_ptr& space, const std::string& user, const std::string& call,
                        const heap::vector<std::string>& args, Variable& out, std::string& err) {
        if (!space || !space->has_raft() || replication_of(space, call) != replication::log)
            return call_as(space, user, call, args, out, err);
        // the same rights call_as asks for, before anything goes in the log
        const auto acl = barch::rights_in(space->get_canonical_name(), acl_for_user(user),
                                          barch::read_space_overrides(user));
        if (!allowed(stored_function_cats(), acl)) {
            err = "'" + user + "' is not authorized to call functions";
            return false;
        }
        rpc_caller sc;
        sc.set_kspace(space);
        sc.set_acl(user, acl_for_user(user));
        const caller::resolved* fn = resolve(sc, "", call);
        if (!fn) {
            err = "no function " + call;
            return false;
        }
        if (!fn->cats.empty() && !allowed(fn->cats, acl)) {
            err = "'" + user + "' is not authorized to call '" + call + "'";
            return false;
        }
        // through rpc_caller's gate, which sends it to the log as this user
        std::vector<std::string> params{call};
        params.insert(params.end(), args.begin(), args.end());
        const int code = sc.call(params, fn->call);
        if (code != 0 || !sc.errors.empty()) {
            err = sc.errors.empty() ? std::string("the call failed") : sc.errors.front();
            return false;
        }
        out = sc.results.empty() ? Variable(nullptr) : sc.results.front();
        return true;
    }

    bool call_as(const barch::key_space_ptr& space, const std::string& user,
                const std::string& call, const heap::vector<std::string>& args,
                Variable& out, std::string& err) {
        return wait_for(space, call, [&](call_done done) {
            call_as_async(space, user, call, args, std::move(done));
        }, out, err);
    }


    /*
     * The body of call_named, with who the script runs as as an argument.
     *
     * A foreign fill is the server asking, so it runs as the owner and `user` is
     * empty. A cron tick is not: the entry names a user and what the job may do
     * comes from that user's own rights, which is what makes "who may schedule"
     * and "what the job may do" two different things - TODO 249.
     */
    /*
     * Luau states for the calls the server makes itself - TODO 437.
     *
     * Queue handlers, cron ticks and fs sources used to build a state per call and
     * compile the function into it, then throw both away. A state runs one call at
     * a time, and a call can be parked for as long as its I/O takes, so rather than
     * one shared cache this is a pool: a call takes a state, and gives it back from
     * its completion, which is the last thing the driver does with it. A function
     * redefined since is recompiled on the next call the same way a connection's
     * cache does it (published_since). Only `kept_states` idle ones per user are
     * held on to; a burst beyond that builds extra ones and lets them go afterwards.
     *
     * Kept per user, the way a connection's states belong to whoever logged in: a
     * chunk's top level locals live as long as the state, so two users sharing one
     * would see each other's.
     *
     * Unlike a connection's, these don't wait for RELOAD. Each call used to compile
     * afresh and so always ran the latest source, and a handler's author expects a
     * SETF to be what runs next. So any definition change (definitions_changed)
     * drops the idle states, and one taken before the change isn't kept when it
     * comes back.
     */
    struct state_pool {
        barch::mutex mu;
        uint64_t generation BARCH_GUARDED_BY(mu){0};
        heap::string_map<std::vector<barch::foreign::function_states_ptr>> idle BARCH_GUARDED_BY(mu);
    };
    struct taken_states {
        barch::foreign::function_states_ptr states;
        uint64_t generation{0};
    };
    static constexpr size_t kept_states = 16;

    static state_pool& server_states() {
        static auto* p = new state_pool(); // never freed: completions can land at exit
        return *p;
    }

    static taken_states take_states(const std::string& user) {
        auto& p = server_states();
        const uint64_t now = definitions_changed.load(std::memory_order_acquire);
        {
            barch::lock_guard lock(p.mu);
            if (p.generation != now) {
                p.idle.clear();
                p.generation = now;
            }
            auto it = p.idle.find(user);
            if (it != p.idle.end() && !it->second.empty()) {
                auto s = std::move(it->second.back());
                it->second.pop_back();
                return {std::move(s), now};
            }
        }
        return {barch::foreign::make_function_states(), now};
    }

    static void give_states(const std::string& user, taken_states t) {
        if (!t.states)
            return;
        auto& p = server_states();
        barch::lock_guard lock(p.mu);
        // compiled before a definition changed: let it go rather than keep it
        if (t.generation != definitions_changed.load(std::memory_order_acquire)
            || t.generation != p.generation)
            return;
        auto& idle = p.idle[user];
        if (idle.size() < kept_states)
            idle.push_back(std::move(t.states));
    }

    static void start_stored(const barch::key_space_ptr& space, const std::string& name,
                             const std::vector<std::string>& args, const std::string& user,
                             call_done done) {
        if (!space) {
            done(false, Variable(nullptr), "no key space");
            return;
        }
        /*
         * Folded, because a stored function's key is: the dispatcher upper-cases
         * whatever arrived before it looks one up, so a name written as it was typed
         * never matches.
         */
        std::string folded = name;
        for (auto& ch : folded)
            ch = (char) toupper((unsigned char) ch);

        /*
         * Run the way the foreign fill runs one, and not through a caller.
         *
         * The obvious version - an rpc_caller and `callv` - refuses anything that
         * parks, because nothing would service the blocks. And a file source is
         * exactly the thing that parks: `http.request` suspends the coroutine so the
         * pool thread goes back to other work, which is the whole point of it. So
         * this starts the function on the function pool and waits for the completion,
         * which is what `foreign::fetch_now` does one layer down. See TODO 263.
         */
        auto iface = std::make_shared<barch::foreign::call_interface>();
        iface->running_in = space->canonical();
        iface->defined_in = space->canonical();
        // the real loader, not a stored-function-only one: a source is as likely to
        // `require` a module out of the file store as anything else is
        iface->load = loader_for(space);
        /*
         * The run's own session - TODO 709. Cron, a queue, an fs source or a sync hook
         * has no client behind it, so a transaction the script begins is held here,
         * shared by its barch.call and barch.store calls, and goes when the run does.
         */
        auto run_tx = std::make_shared<barch::tx_session>();
        run_tx->who = "run";                // as INFO transactions names it - TODO 720
        auto session = [run_tx] { return run_tx; };
        iface->store = tx_aware(store_for_owner(space), space, {}, session, true);
        /*
         * `barch.call` has to work too. Without this the interface holds an empty
         * std::function and a source that counts what it did dies with
         * `bad_function_call`, which says nothing about what is wrong.
         */
        iface->run_command = [space, user, run_tx](const std::string& in,
                                           const heap::vector<std::string>& argv, Variable& out,
                                           std::string& err) -> bool {
            if (argv.empty()) {
                err = "barch.call needs a command name";
                return false;
            }
            std::string name = argv[0];
            for (auto& ch : name)
                ch = (char) toupper((unsigned char) ch);
            if (name == "MULTI" || name == "EXEC" || name == "DISCARD" || name == "WATCH"
                || name == "UNWATCH") {
                err = "FUNCTION cannot call " + name;
                return false;
            }
            auto table = functions_by_name();
            auto found = table->find(name);
            if (found == table->end()) {
                err = "FUNCTION unknown command '" + name + "'";
                return false;
            }
            if (found->second.is_asynch) {
                err = "FUNCTION cannot call '" + name + "', it is asynchronous";
                return false;
            }
            auto target = command_target(space, in, err);
            if (!target)
                return false;
            rpc_caller sub;
            sub.use_transaction(run_tx);
            sub.set_kspace(target);
            if (user.empty())
                sub.set_acl("default", get_all_acl());
            else
                sub.set_acl(user, acl_for_user(user));
            // its own space is what this source was set up to work in; another one is
            // asked about with that user's rights there - TODO 378. So is a space only
            // the server writes, its own or not - TODO 594
            if ((!in.empty() || barch::server_written(target->get_canonical_name())) &&
                !allowed(found->second.cats_for(argv.size() > 1 ? std::string_view(argv[1])
                                                                : std::string_view()),
                         sub.acl_for(target->get_canonical_name()))) {
                err = "FUNCTION not authorized to call '" + argv[0] + "'";
                return false;
            }
            sub.set_script_depth(1);
            out = sub.callv(argv, found->second.call, Variable(nullptr));
            if (sub.has_blocks()) {
                sub.clear_blocks();
                err = "FUNCTION cannot call '" + argv[0] + "', it blocks";
                return false;
            }
            if (out.index() == var_error) {
                err = std::get<error>(out).what();
                return false;
            }
            return true;
        };
        iface->open_space = [session](const std::string& other,
                                      barch::foreign::store_access& opened) -> bool {
            if (!barch::keyspace_exists(other))
                return false;
            auto s = barch::get_keyspace(other);
            if (!s)
                return false;
            opened = tx_aware(store_for_owner(s), s, {}, session, true);
            return true;
        };

        /*
         * The arguments alone. `start_function` is told the name separately and
         * hands these straight to the script's `call(...)`, unlike a command, whose
         * argv[0] is the command itself - which is what the first version passed,
         * so a source saw its own name where it expected a path.
         */
        heap::vector<std::string> argv;
        argv.reserve(args.size());
        for (const auto& a : args)
            argv.push_back(a);

        auto taken = take_states(user);
        auto states = taken.states;
        // `done` answers on whichever pool thread the call ends on - TODO 436. The
        // driver is finished with the state by then, so it goes back first - 437
        barch::foreign::start_function(
            space->canonical(), folded, iface, argv, limits_of(space), states,
            [folded, user, taken, run_tx, done = std::move(done)](bool ok, Variable value,
                                                                   std::string failed) {
                give_states(user, taken);
                if (!ok && failed.empty())
                    failed = folded + " failed";
                // a transaction the run left open has nobody to commit it - TODO 709
                if (run_tx->abort_open()) {
                    const std::string left = folded + " returned with a transaction open, so it was aborted";
                    failed = ok ? left : failed + "; " + left;
                    ok = false;
                    value = Variable(nullptr);
                }
                done(ok, std::move(value), std::move(failed));
            });
    }

    /*
     * Start something that answers through a call_done and wait for it. Cron,
     * call_named and the fs sources wait this way; the queue doesn't, since a
     * handler waiting on I/O would hold one of its threads the whole time - TODO 436.
     */
    static bool wait_for(const barch::key_space_ptr& space, const std::string& what,
                         const std::function<void(call_done)>& start, Variable& out,
                         std::string& err) {
        struct waiting {
            barch::mutex mu;
            std::condition_variable cv;
            bool done BARCH_GUARDED_BY(mu){false};
            bool ok BARCH_GUARDED_BY(mu){false};
            Variable value BARCH_GUARDED_BY(mu);
            std::string error BARCH_GUARDED_BY(mu);
        };
        auto slot = std::make_shared<waiting>();
        start([slot](bool ok, Variable value, std::string failed) {
            barch::lock_guard lock(slot->mu);
            slot->ok = ok;
            slot->value = std::move(value);
            slot->error = std::move(failed);
            slot->done = true;
            slot->cv.notify_all();
        });

        barch::unique_lock lock(slot->mu);
        // as long as the call can run: its longest deadline, times the wall ceiling,
        // which is what ends one that keeps waiting - TODO 434
        uint64_t wait_ms = 30000;
        if (space) {
            const auto lim = limits_of(space);
            const uint64_t longest = std::max(lim.deadline_ms, lim.deadline_max_ms);
            if (longest)
                wait_ms = longest * std::max<uint64_t>(lim.wall_factor, 1) + 1000;
        }
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
        while (!slot->done && slot->cv.wait_until(lock.std_lock(), until) == std::cv_status::no_timeout) {}
        if (!slot->done) {
            err = what + " did not finish";
            return false;
        }
        if (!slot->ok) {
            err = slot->error;
            return false;
        }
        out = std::move(slot->value);
        return true;
    }

    static bool call_stored(const barch::key_space_ptr& space, const std::string& name,
                            const std::vector<std::string>& args, const std::string& user,
                            Variable& out, std::string& err) {
        std::string folded = name;
        for (auto& ch : folded)
            ch = (char) toupper((unsigned char) ch);
        return wait_for(space, folded, [&](call_done done) {
            start_stored(space, name, args, user, std::move(done));
        }, out, err);
    }

    bool call_named(const barch::key_space_ptr& space, const std::string& name,
                    const std::vector<std::string>& args, Variable& out, std::string& err) {
        return call_stored(space, name, args, std::string{}, out, err);
    }

    bool install(const key_space_ptr& space, const std::string& name,
                 const std::string& source, std::string& err, bool aot) {
        if (!space) {
            err = "no key space";
            return false;
        }
        art::value_type raw{name.data(), name.size()};
        if (key_ok(raw) != 0 || name.empty()) {
            err = "a function needs a name";
            return false;
        }
        if (memchr(name.data(),'.',name.size()) != nullptr) {
            err = "a '.' not allowed in function names";
            return false;
        }
        // a stored SET does not overload SET. The dotted form HNSW.SET is how you
        // call it; HNSW:SET and a bare SET stay the builtin. See TODO 160.
        auto folded = upper_name(raw);
        barch::foreign::resp_spec spec;
        barch::foreign::cron_spec cspec;
        barch::foreign::queue_spec qspec;
        // a function sync scratch compiles and is checked as the space it fills - TODO 908
        const auto as = stand_in::target_of(space);
        if (!barch::foreign::compile_function(as->get_canonical_name(), folded, source,
                                              loader_for(space), err, &spec, &cspec, &qspec, aot))
            return false;
        // the function's own deadline and slice may be lowered freely, and raised only
        // as far as this space lets a function raise them - TODO 434
        {
            barch::foreign::function_meta meta;
            if (!barch::foreign::read_function_meta(source, meta, err))
                return false;
            const uint64_t d = space->function_deadline(), dmax = space->function_deadline_max();
            if (meta.deadline_ms > d && meta.deadline_ms > dmax) {
                err = "the --@barch header asks for a " + std::to_string(meta.deadline_ms) +
                      "ms deadline, over this space's function_deadline_max_ms of " +
                      std::to_string(std::max(d, dmax));
                return false;
            }
            const uint64_t sl = space->function_slice(), smax = space->function_slice_max();
            if (meta.slice_insns > sl && meta.slice_insns > smax) {
                err = "the --@barch header asks for a slice of " + std::to_string(meta.slice_insns) +
                      " instructions, over this space's function_slice_max_insns of " +
                      std::to_string(std::max(sl, smax));
                return false;
            }
        }
        // a resp transport() names commands and the rights they need. An unknown
        // category is refused here rather than quietly dropped, because a category
        // that does not exist would otherwise read as "needs nothing" - TODO 188
        if (spec.is_resp && !check_resp_spec(spec, err))
            return false;
        if (cspec.is_cron && !check_cron_spec(as, folded, cspec, err))
            return false;
        if (qspec.is_queue && !check_queue_spec(as, folded, qspec, err))
            return false;
        composite q;
        auto key = function_key(q, art::value_type{folded.data(), folded.size()});
        if (!fits_in_leaf(key.size, source.size())) {
            err = too_large_message();
            return false;
        }
        auto fc = [](const art::node_ptr&) -> void {};
        barch::sharded_store store(space);
        store.with_key_write(key, [&](const barch::shard_ptr& t) {
            art::key_options opts;
            t->opt_insert(opts, key, art::value_type{source.data(), source.size()}, true, fc);
        });
        forget_exposed(space->canonical());
        // the AOT flag lives beside the source, not in it - see function_api.h
        set_aot(compiled_key(space->canonical(), folded), aot);
        if (cspec.is_cron)
            barch::cron::request_rescan();
        // under queues/ whatever it is now: overwriting a declaration with
        // something that isn't one takes the queue away too - TODO 516
        if (qspec.is_queue
            || (space->canonical() == "configuration" && folded.rfind("QUEUES/", 0) == 0))
            barch::mq::request_rescan();
        // no bump here: a write is quiet unless the caller asked for it with
        // RELOAD - see TODO 245 and DONE 236
        return true;
    }

    bool remove(const key_space_ptr& space, const std::string& name) {
        if (!space) return false;
        auto folded = upper_name(art::value_type{name.data(), name.size()});
        clear_aot(compiled_key(space->canonical(), folded));
        composite q;
        auto key = function_key(q, art::value_type{folded.data(), folded.size()});
        barch::sharded_store store(space);
        auto fc = [](art::node_ptr) -> void {};
        bool gone = store.remove(key, fc);
        if (gone) {
            forget_exposed(space->canonical());
            // a removed job stops firing next tick rather than the scheduler
            // discovering it up to a minute late - cheap to always ask, since a
            // rescan that finds nothing due costs one extra cron_jobs() walk
            if (space->canonical() == "configuration" && folded.rfind("CRON/JOBS/", 0) == 0)
                barch::cron::request_rescan();
            if (space->canonical() == "configuration" && folded.rfind("QUEUES/", 0) == 0)
                barch::mq::request_rescan();
        }
        return gone;
    }

    heap::vector<std::string> names(const key_space_ptr& space) {
        heap::vector<std::string> out;
        if (!space) return out;
        composite qlo, qhi;
        auto lo = function_lo(qlo);
        auto hi = function_hi(qhi);
        barch::sharded_store store(space);
        store.range(lo, hi, -1, [&](art::value_type key) {
            if (key.size <= composite_key_size)
                return;
            out.push_back(encoded_key_as_string(key.sub(composite_key_size)));
        });
        std::sort(out.begin(), out.end());
        return out;
    }

    bool source_in(const key_space_ptr& space, const std::string& name, std::string& out) {
        return read_source(space, art::value_type{name.data(), name.size()}, out);
    }

    /**
     * Run the function `name` out of `from` (the caller's space when it is null), with
     * argv from `first` onwards as its arguments.
     */
    /**
     * A call has ended: a transaction the failed call's barch.tx.run began is aborted -
     * see run, TODO 743. And a BEGINTX run was about to make, which a timeout stopped,
     * doesn't mark the client's next one as run's - TODO 758.
     */
    static void call_ended(caller& call, bool was_open, bool ok) {
        auto* tx = call.transaction();
        if (!tx)
            return;
        tx->run_next = false;
        if (!ok && !was_open && tx->open && tx->by_run)
            tx->abort_open();
    }

    static int run(caller& call, const key_space_ptr& from, art::value_type name,
                   const arg_t& argv, size_t first, const std::string& entry = {}) {
        auto space = from ? from : call.kspace();
        auto folded = upper_name(name);
        // only asked when the function is not already compiled on this connection, so
        // a warm call does not touch the store at all


        heap::vector<std::string> args;
        args.reserve(argv.size() > first ? argv.size() - first : 0);
        for (size_t i = first; i < argv.size(); ++i) {
            args.emplace_back(argv[i].chars(), argv[i].size);
        }

        // the function runs against the caller's space, which is not always the space
        // it was loaded from - see TODO 98 B
        // the state is cached per space the function was *loaded* from, since that is
        // where its requires will resolve. What it runs against is the caller's space
        const std::string& defined_in = space->canonical();
        // parked, not run here: the script goes on the foreign pool in slices and the
        // connection waits, so a long function owns no thread while it runs.
        //
        // The wake goes through a key nobody writes, on this space's shard 0, because
        // that is the machinery there is - `call_unblock` wakes whoever is registered
        // under a key. A stray write to that name would wake us early, which is what
        // the `finished` check in the callback is for: an unfinished job re-parks.
        // See TODO 98 H.
        struct parked {
            std::atomic<bool> finished{false};
            bool ok{false};
            Variable out{nullptr};
            std::string err{};
            /*
             * Filled only if the call actually parks. Most do not - a script that
             * finishes inside its first slice never registers a waiter - and naming
             * a key nobody will wait on cost a string and a shard lookup on every
             * call. Empty means there is nobody to wake. See TODO 98 H.
             */
            std::string wake_key{};
            key_space_ptr wake_space{};
            /*
             * Published after the key is written, and read before it. The job can
             * finish on the pool while this thread is still filling the key in, and
             * a reader that took a half written string would be a data race. A wake
             * that arrives too early does nothing; `after_blocks_registered` then
             * sees the job finished and wakes again, which is what it is for.
             */
            std::atomic<bool> can_wake{false};
            /** what tells the job to stop, once the wait has run out - TODO 874 */
            std::shared_ptr<std::atomic<bool>> stop{std::make_shared<std::atomic<bool>>(false)};
        };
        auto slot = std::make_shared<parked>();
        auto wake = [slot]() {
            if (!slot->can_wake.load(std::memory_order_acquire))
                return;                       // not parked, or not published yet
            auto shard = slot->wake_space->get((size_t) 0);
            if (shard) {
                /*
                 * blocked_sessions is the shard's, and every other caller of
                 * call_unblock is inside a write when it wakes somebody - see
                 * defer_wakes::~defer_wakes. This one is not: it runs on the
                 * foreign pool when a job finishes, so two of them on one shard
                 * were erasing from that map at the same time a third was
                 * looking in it. Nothing holds the latch on either path here -
                 * transfer_rpc_blocks drops it per shard before
                 * after_blocks_registered runs - so taking it is safe.
                 * See TODO 223.
                 */
                std::unique_lock lock(shard->get_latch());
                shard->call_unblock(slot->wake_key);
            }
        };

        /*
         * The interface a script reaches is built once and kept on the connection.
         * It depends on the key space and the user's rights there, not on the script
         * or its arguments, and rebuilding it per call was most of the 1.8us an empty
         * function cost. See TODO 98 F5.
         */
        const std::string& running_in = call.kspace()->canonical();
        auto& held = call.script_interface(running_in, defined_in);
        if (!held || held->running_in != running_in || held->defined_in != defined_in) {
            auto built = std::make_shared<barch::foreign::call_interface>();
            built->running_in = running_in;
            built->defined_in = defined_in;
            built->load = loader_for(space);
            built->run_command = runner_for(call);
            // reads go against the space the call runs in, not the one it was defined
            // in - a function is written against an interface, not a space
            // through the session's transaction while one is open - TODO 707
            // the caller's transaction, asked through its guard at each call. A call
            // parked when its connection closed has lost it, and its writes would go in
            // plain, outside the transaction it ran in - TODO 869
            auto session_of = [g = call.guard()]() -> std::shared_ptr<barch::tx_session> {
                barch::lock_guard lock(g->mu);
                if (!g->c)
                    throw std::runtime_error("FUNCTION the connection that started this call has closed");
                return g->c->shared_transaction();
            };
            built->store = tx_aware(store_for(call.kspace(), call.get_space_acl()), call.kspace(),
                                    call.get_space_acl(), session_of, false, true);
            /*
             * `barch.space.other.k` reaches a space the call did not start in, so the
             * rights are asked for again *there* rather than inherited - which is what
             * per space ACLs are for, TODO 135. An unknown name is refused and must
             * never build a space as a side effect of being mentioned.
             */
            //
            // Through the caller's guard, not a reference: a parked call can outlive
            // the connection - see caller::guard, TODO 559. With the caller gone there
            // is no one to answer, so the call just stops finding spaces.
            built->open_space =
                [g = call.guard(), session_of](const std::string& name,
                                                barch::foreign::store_access& out) -> bool {
                    if (!barch::keyspace_exists(name))
                        return false;
                    auto other = barch::get_keyspace(name);
                    if (!other)
                        return false;
                    heap::vector<bool> rights;
                    {
                        barch::lock_guard lock(g->mu);
                        if (!g->c)
                            return false;
                        rights = g->c->acl_for(other->get_canonical_name());
                    }
                    out = tx_aware(store_for(other, rights), other, rights, session_of, false, true);
                    return true;
                };
            held = built;
        }

        // a slice and a deadline of the function's own, not foreign's - see 98 I.2 -
        // and the caps its own header is held to - TODO 434
        auto limits = limits_of(call.kspace());
        limits.stop = slot->stop;   // TODO 874
        // called from another script (CALLF through barch.call): that script waits
        // for the answer on this thread, so this runs to the end here - TODO 552.
        // Inside EXEC too - TODO 874. EXEC runs its queue in one go, so a call that
        // parked there left its job on the pool, and the next queued CALLF ran on the
        // same Luau state with it. Two in one EXEC killed the server
        limits.inline_only = call.script_depth() > 0 || call.is_collecting_exec();
        /*
         * Run from a Raft log, by every member as the entry commits - TODO 673. It
         * runs to the end on the commit thread, and stops at the same point on every
         * member: an interrupt count rather than a clock.
         */
        if (const auto* logged = running_from_log()) {
            limits.inline_only = true;
            limits.deadline_ms = 0;
            limits.deadline_max_ms = 0;
            limits.wall_factor = 0;
            limits.from_log = true;
            limits.log_seed = logged->seed;
            limits.log_insns = barch::get_function_log_insns();
        }
        /*
         * A call that fails with a transaction its barch.tx.run began still open aborts
         * it - TODO 743. run aborts on an error itself, but a timeout fires again at the
         * next interrupt, outside run's pcall, so its ABORTTX never ran. The client only
         * got the error, and in a pessimistic one the locks stayed held. A transaction
         * the script began with BEGINTX itself is still left open for the client (TODO
         * 705), and one the client began is still the client's.
         */
        const auto* at_start = call.transaction();
        const bool tx_was_open = at_start && at_start->open;
        barch::foreign::start_function(
            defined_in, folded, held, args, limits, call.function_states(),
            [slot, wake](bool ok, Variable value, std::string failed) {
                slot->ok = ok;
                slot->out = std::move(value);
                slot->err = std::move(failed);
                slot->finished.store(true);
                wake();
            },
            entry);

        // a script that finished on this thread answers here, with none of the parking
        // machinery touched. That is most of them: a one line function costs about
        // 20us to park and microseconds to run
        if (slot->finished.load()) {
            call_ended(call, tx_was_open, slot->ok);
            if (!slot->ok) {
                return call.push_error(slot->err.empty() ? "FUNCTION failed"
                                                         : slot->err.c_str());
            }
            return call.push_variable(slot->out);
        }

        // it yielded, so it is on the pool now and this connection waits for it.
        // Only here does a wake key exist to wait on
        static std::atomic<uint64_t> ticket{0};
        slot->wake_space = call.kspace();
        // two literals: "\x01f" is one escape, 0x1f, and the key lost its \x01 - TODO 944
        slot->wake_key = std::string("\x01") + "function.wake." + std::to_string(++ticket);
        slot->can_wake.store(true, std::memory_order_release);
        caller::keys_t blocks;
        blocks.emplace_back(slot->wake_key, 0);
        call.add_block(blocks, slot->wake_space->waiter_timeout_ms(),
                       [slot, tx_was_open, wake](caller& c, const caller::keys_t& woken) {
                           if (!slot->finished.load()) {
                               if (woken.empty()) {
                                   /*
                                    * The wait ran out, and the job still owns this
                                    * session's Luau state - TODO 874. Answering now
                                    * let the next command run on that state while the
                                    * job did, from another thread. So the job is told
                                    * to stop, and the session waits for it to end,
                                    * with no timer: the stop comes at its next
                                    * interrupt, or when a park it is in comes back.
                                    * It answers the stop's error.
                                    */
                                   if (!slot->stop->exchange(true))
                                       ++statistics::function_stopped;
                                   caller::keys_t again;
                                   again.emplace_back(slot->wake_key, 0);
                                   again.back().space = slot->wake_space;
                                   c.block_again(again, 0);
                                   // it may have ended while this ran, before the
                                   // waiter was back on the key
                                   c.set_blocks_registered([slot, wake]() {
                                       if (slot->finished.load())
                                           wake();
                                   });
                               }
                               c.retry_block();   // woken by something else; stay parked
                               return;
                           }
                           call_ended(c, tx_was_open, slot->ok);
                           if (!slot->ok) {
                               c.push_error(slot->err.empty() ? "FUNCTION failed"
                                                              : slot->err.c_str());
                               return;
                           }
                           c.push_variable(slot->out);
                       });
        // the session puts the waiter on its shard only after this command returns, so
        // a job that finishes in the meantime would wake nothing. This is that re-check
        call.set_blocks_registered([slot, wake]() {
            if (slot->finished.load())
                wake();
        });
        return call.ok();
    }





    /** is there a function of this name to run? */
    static bool exists_in(const key_space_ptr& space, art::value_type name) {
        if (!space)
            return false;
        auto folded = upper_name(name);
        composite q;
        auto key = function_key(q, art::value_type{folded.data(), folded.size()});
        barch::sharded_store store(space);
        return store.exists(key);
    }

    /** build the callable, remember it on the connection when there is somewhere to */
    static const caller::resolved* keep(caller& unused(call),
                                        heap::string_map<caller::resolved>* known,
                                        std::string key, const key_space_ptr& from,
                                        const std::string& fname, const std::string& entry,
                                        heap::vector<bool> cats, bool is_write,
                                        bool is_data) {
        caller::resolved built;
        built.call = [from, fname, entry](caller& c, const arg_t& argv) -> int {
            return run(c, from, art::value_type{fname.data(), fname.size()}, argv, 1, entry);
        };
        built.cats = std::move(cats);
        built.is_write = is_write;
        built.is_data = is_data;
        if (!known) {
            // nowhere to keep it - the swig and module paths - so it lives for this
            // call only
            static thread_local caller::resolved scratch;
            scratch = std::move(built);
            return &scratch;
        }
        return &known->emplace(std::move(key), std::move(built)).first->second;
    }

    namespace {
        thread_local from_log* in_log_run = nullptr;

        /** what a function's header says about writing; a header it can't read counts as the default */
        replication replication_in(const std::string& source) {
            barch::foreign::function_meta meta;
            std::string err;
            if (!barch::foreign::read_function_meta(source, meta, err))
                return replication::log;
            if (meta.read_only)
                return replication::read_only;
            return meta.replicate_effects ? replication::effects : replication::log;
        }
    }
    from_log::from_log(uint64_t seed, int64_t ms) : seed(seed), ms(ms), outer(in_log_run) { in_log_run = this; }
    bool from_log::uuid_bytes(uint8_t out[16]) const {
        if (ms < 0)
            return false;
        // splitmix64 over the entry's index and a count, the same on every member
        const auto draw = [this] {
            uint64_t z = seed * 0x9e3779b97f4a7c15ull + ++draws * 0xbf58476d1ce4e5b9ull;
            z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
            z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
            return z ^ (z >> 31);
        };
        const uint64_t r1 = draw(), r2 = draw();
        barch::next_uuid_bytes(uuids, (uint64_t) ms, r1, r2, out);
        return true;
    }
    std::string from_log::uuid() const {
        uint8_t raw[16];
        if (!uuid_bytes(raw))
            return {};
        char buf[36];
        barch::uuid_format(buf, raw);
        return {buf, 36};
    }
    from_log::~from_log() { in_log_run = outer; }
    const from_log* running_from_log() { return in_log_run; }

    bool may_write(const key_space_ptr& current, const std::string& name) {
        return replication_of(current, name) != replication::read_only;
    }

    replication replication_of(const key_space_ptr& current, const std::string& name) {
        std::string from_space, fname = name;
        if (const auto dot = name.find('.'); dot != std::string::npos) {
            from_space = name.substr(0, dot);
            fname = name.substr(dot + 1);
        }
        heap::vector<key_space_ptr> look;
        if (!from_space.empty()) {
            if (!barch::keyspace_exists(from_space))
                return replication::log;
            look.push_back(barch::get_keyspace(from_space));
        } else {
            if (current)
                look.push_back(current);
            if (auto global = global_space(); global && global != current)
                look.push_back(global);
        }
        const art::value_type n{fname.data(), fname.size()};
        for (const auto& space : look) {
            std::string source;
            if (!read_source(space, n, source))
                continue;
            return replication_in(source);
        }
        // a command a resp transport() exposes says what it needs - TODO 188
        for (const auto& space : look) {
            auto index = exposed_in(space);
            if (!index)
                continue;
            auto hit = index->find(fname);
            if (hit == index->end())
                hit = index->find(upper_name(n));
            if (hit == index->end())
                continue;
            if (!hit->second.is_write)
                return replication::read_only;
            // the function that defines it says how it's replicated
            std::string source;
            const std::string& key = hit->second.key;
            if (read_source(space, art::value_type{key.data(), key.size()}, source))
                return replication_in(source);
            return replication::log;
        }
        return replication::log;
    }

    std::string refused_from_log(const key_space_ptr& current, const std::vector<std::string>& argv) {
        if (argv.empty())
            return {};
        std::string name = argv[0];
        if (const auto colon = name.find_last_of(':'); colon != std::string::npos && colon + 1 < name.size())
            name = name.substr(colon + 1);
        std::string upper = name;
        for (auto& c : upper) c = (char) toupper((unsigned char) c);
        auto word = [&](size_t i) {
            std::string w = argv.size() > i ? argv[i] : std::string();
            for (auto& c : w) c = (char) toupper((unsigned char) c);
            return w;
        };
        auto fi = name.find('.') == std::string::npos ? barch::barch_functions->find(upper)
                                                      : barch::barch_functions->end();
        std::string fname = name;
        if (fi != barch::barch_functions->end()) {
            if (upper == "SAVE" || upper == "SAVEALL")
                return upper + " freezes the space this run is in";
            if (barch::raft_writes::reaches_every_space(upper))
                return upper + " clears every space, and the run reaches only its own";
            // run where the space is led and copied to the rest; in a run, every
            // member would put back its own files - TODO 681
            if (barch::raft_writes::replaced_on_leader(upper))
                return upper + " replaces the space on the leader only";
            // fetches from outside, and every member would - TODO 683
            if (upper == "FUNCTIONS" && word(1) == "SYNC")
                return "FUNCTIONS SYNC fetches repositories from outside the data";
            if (upper == "CALLF") {
                if (argv.size() < 2)
                    return {};
                fname = argv[1];
            } else {
                if (!fi->second.is_write())
                    return {};
                const auto k = barch::raft_writes::of(upper, word(1), word(2));
                // a read of the space reads this member's copy at its point in the log - TODO 937
                if (k == barch::raft_writes::kind::replicated || k == barch::raft_writes::kind::logged
                    || k == barch::raft_writes::kind::reads)
                    return {};
                return upper + " changes " + (k == barch::raft_writes::kind::server ? "the server" : "one node's copy");
            }
        }
        if (replication_of(current, fname) == replication::effects)
            return fname + " says \"replicate\": \"effects\", so it reaches outside the data";
        return {};
    }

    bool is_function_key(art::value_type key) {
        composite lq, hq;
        const auto lo = function_lo(lq), hi = function_hi(hq);
        return key.compare(lo) >= 0 && key.compare(hi) < 0;
    }

    void function_keys_changed(const key_space_ptr& space) {
        if (!space)
            return;
        forget_exposed(space->canonical());
        // cheap when nothing is due: each looks again on its next tick
        barch::cron::request_rescan();
        barch::mq::request_rescan();
    }

    void publish_everywhere(const key_space_ptr& space, const std::vector<std::string>& keys) {
        if (keys.empty())
            return;
        if (space && space->has_raft() && !running_from_log() && !barch::repl::applying_now()) {
            const auto groups = space->raft_groups();
            if (!groups.empty()) {
                // the runner knows this word: every member publishes as it commits
                std::vector<std::string> argv{"", "", publish_word};
                argv.insert(argv.end(), keys.begin(), keys.end());
                barch::cluster::reply_ptr reply;
                std::string why;
                if (groups[0]->commit_command(space->get_canonical_name(), argv, reply, why)
                    == barch::cluster::binding::result::committed)
                    return;
                barch::err({"could not log the publish of", std::to_string(keys.size()),
                            "compiled keys in", space->get_canonical_name(), "-", why});
                // published here at least, as before
            }
        }
        for (const auto& k : keys)
            publish_compiled(k);
    }

    bool command_writes(const key_space_ptr& current, const std::vector<std::string>& argv) {
        if (argv.empty())
            return false;
        std::string name = argv[0];
        // `space:CMD` is the builtin CMD in that space
        if (const auto colon = name.find_last_of(':'); colon != std::string::npos && colon + 1 < name.size())
            name = name.substr(colon + 1);
        std::string upper = name;
        for (auto& c : upper) c = (char) toupper((unsigned char) c);
        const bool dotted = name.find('.') != std::string::npos;
        if (!dotted) {
            auto fi = barch::barch_functions->find(upper);
            if (fi != barch::barch_functions->end()) {
                if (upper == "CALLF")
                    return argv.size() > 1 && may_write(current, argv[1]);
                // GRAPH LS and the other read subcommands write nothing - TODO 756
                const auto& needs = fi->second.cats_for(argv.size() > 1 ? std::string_view(argv[1])
                                                                        : std::string_view());
                if (!fi->second.is_write() || !needs[fi->second.wr])
                    return false;
                auto word = [&](size_t i) {
                    std::string w = argv.size() > i ? argv[i] : std::string();
                    for (auto& c : w) c = (char) toupper((unsigned char) c);
                    return w;
                };
                const auto k = barch::raft_writes::of(upper, word(1), word(2));
                return k != barch::raft_writes::kind::server && k != barch::raft_writes::kind::reads;
            }
        }
        return may_write(current, name);
    }

    const caller::resolved* resolve(caller& call, const std::string& from_space,
                                    const std::string& name) {
        if (name.empty())
            return nullptr;
        // remembered per connection, and only when it resolved. A miss is looked up
        // again every time, which is what lets SETF then a call work on one connection
        auto* known = call.resolutions(call.kspace()->canonical());
        std::string key = from_space.empty() ? name : from_space + "." + name;
        if (known) {
            auto hit = known->find(key);
            if (hit != known->end())
                return &hit->second;
        }
        art::value_type n{name.data(), name.size()};
        key_space_ptr from;
        std::string entry;
        heap::vector<bool> cats;
        bool is_write = false;
        bool is_data = false;
        if (!from_space.empty()) {
            // a dotted name says which space the definition comes from. An unknown one
            // is not a function, and must not build the space as a side effect of a
            // client sending a name with a dot in it
            if (!barch::keyspace_exists(from_space))
                return nullptr;
            from = barch::get_keyspace(from_space);
            if (!exists_in(from, n)) {
                // SPACE.NAME reaches a command exposed there just as a bare name
                // reaches one exposed here - TODO 188
                auto index = exposed_in(from);
                if (!index)
                    return nullptr;
                auto hit = index->find(name);
                if (hit == index->end())
                    return nullptr;
                return keep(call, known, std::move(key), from, hit->second.key,
                            hit->second.method, hit->second.cats,
                            hit->second.is_write, hit->second.is_data);
            }
        } else if (exists_in(call.kspace(), n)) {
            from = call.kspace();
        } else {
            // globals live in the default space, callable from anywhere
            auto global = global_space();
            if (global != call.kspace() && exists_in(global, n)) {
                from = global;
            } else {
                /*
                 * Not a key of that name anywhere. It may still be a command some
                 * function exposes through a resp transport() - TODO 188. Asked of
                 * the current space first and then the globals, which is the same
                 * order a key would have been looked for in.
                 */
                heap::vector<key_space_ptr> look;
                look.push_back(call.kspace());
                if (global && global != call.kspace())
                    look.push_back(global);
                for (auto& space : look) {
                    if (!space)
                        continue;
                    auto index = exposed_in(space);
                    if (!index)
                        continue;
                    auto hit = index->find(name);
                    if (hit == index->end())
                        continue;
                    // the key that defines it is what gets compiled and run
                    return keep(call, known, std::move(key), space, hit->second.key,
                                hit->second.method, hit->second.cats,
                                hit->second.is_write, hit->second.is_data);
                }
                return nullptr;
            }
        }
        return keep(call, known, std::move(key), from, name, entry, std::move(cats),
                    is_write, is_data);
    }

}
}

extern "C" {
/* SETF <name> <source> [RELOAD] [AOT]
 *
 * Store a Luau function under name. The source is compiled before anything is written,
 * so a script that will not compile is refused rather than saved as a command that
 * cannot run. A name that is already a builtin is allowed: SET stays SET, and the
 * stored one is reached as SPACE.SET. See TODO 160.
 *
 * AOT asks for native code on top of the bytecode compile - an experiment flag for
 * measuring CodeGen against the interpreter, not a correctness gate. A function
 * whose native compile fails still installs and still runs, only interpreted.
 * See TODO 392.
 */
/**
 * The optional trailing RELOAD - see TODO 245.
 *
 * Without it a write is quiet: connections that have already compiled this keep
 * what they have and a fresh one gets the new source, which is what 98 C settled.
 * With it the change is published to everything on its next call, which is for the
 * fix that cannot wait for clients to reconnect.
 */
bool wants_word(const arg_t& argv, size_t at, const char* word) {
    if (argv.size() <= at)
        return false;
    std::string got(argv[at].chars(), argv[at].size);
    for (auto& c : got)
        c = (char) toupper((unsigned char) c);
    return got == word;
}

bool wants_reload(const arg_t& argv, size_t at) {
    return wants_word(argv, at, "RELOAD");
}

int SETF(caller& call, const arg_t& argv) {
    if (argv.size() < 3 || argv.size() > 5)
        return call.wrong_arity();
    const bool reload = wants_reload(argv, 3) || wants_reload(argv, 4);
    const bool aot = wants_word(argv, 3, "AOT") || wants_word(argv, 4, "AOT");
    if ((argv.size() == 4 && !reload && !aot)
        || (argv.size() == 5 && !(reload && aot)))
        return call.push_error("SETF name source [RELOAD] [AOT]");
    auto name = argv[1];
    auto source = argv[2];
    if (key_ok(name) != 0)
        return call.key_check_error(name);


    std::string err;
    if (!barch::functions::install(call.kspace(),
                                   {name.chars(), name.size},
                                   {source.chars(), source.size}, err, aot))
        return call.push_error(err.c_str());
    if (reload) {
        // this one name, not everything staged - see TODO 245
        auto folded = upper_name(name);
        barch::functions::publish_compiled(
            barch::functions::compiled_key(call.kspace()->canonical(),
                                           {folded.data(), folded.size()}));
    }
    return call.push_simple("OK");
}

/* GETF <name> - the source back, or null when there is no such function */
int GETF(caller& call, const arg_t& argv) {
    if (argv.size() != 2)
        return call.wrong_arity();
    auto name = argv[1];
    if (key_ok(name) != 0)
        return call.key_check_error(name);
    auto folded = upper_name(name);
    composite q;
    auto key = function_key(q, art::value_type{folded.data(), folded.size()});
    barch::sharded_store store(call.kspace());
    int r = call.ok();
    bool found = store.search(key, [&](const art::node_ptr& n) {
        r = call.push_bulk(n.const_leaf()->get_value());
    });
    return found ? r : call.push_null();
}

/* REMF <name> - 1 if a function went, 0 if there was nothing there */
int REMF(caller& call, const arg_t& argv) {
    if (argv.size() < 2 || argv.size() > 3)
        return call.wrong_arity();
    const bool reload = wants_reload(argv, 2);
    if (argv.size() == 3 && !reload)
        return call.push_error("REMF name [RELOAD]");
    auto name = argv[1];
    if (key_ok(name) != 0)
        return call.key_check_error(name);
    // through functions::remove, which drops the exposed commands and the AOT flag
    // and asks cron and the queues to look again. REMF used to do all that by hand
    // and twice didn't keep up with it (TODO 188, 516) - TODO 562
    bool gone = barch::functions::remove(call.kspace(), std::string(name.chars(), name.size));
    // RELOAD is the one thing REMF adds
    if (gone && reload) {
        auto folded = upper_name(name);
        barch::functions::publish_compiled(
            barch::functions::compiled_key(call.kspace()->canonical(),
                                           {folded.data(), folded.size()}));
    }
    return call.push_ll(gone ? 1 : 0);
}

/* CALLF <name> [arg...]
 *
 * Run a stored function and answer with what it returned. The arguments arrive as a
 * 1-based array of strings, the command name and the function name not among them:
 *
 *     function call(argv) return "hello " .. argv[1] end
 *
 * Marked asynchronous, so it runs on the worker pool rather than a service thread.
 * That still holds one worker for the whole call, bounded by the instruction budget
 * and the deadline - the same deal KEYS has. Parking is TODO 98 H.
 */
int CALLF(caller& call, const arg_t& argv) {
    if (argv.size() < 2)
        return call.wrong_arity();
    auto name = argv[1];
    if (key_ok(name) != 0)
        return call.key_check_error(name);
    // CALLF names the function in argv[1], so its arguments start one later than they
    // do when the function is called by its own name
    return barch::functions::run(call, call.kspace(), name, argv, 2);
}

/* KEYSF [pattern] - the names of the functions in this space
 *
 * Cheap because the tfunction keys are contiguous: this is a range walk over one span
 * rather than a scan of the whole space.
 */
int KEYSF(caller& call, const arg_t& argv) {
    if (argv.size() > 2)
        return call.wrong_arity();
    art::value_type pattern = argv.size() == 2 ? argv[1] : art::value_type{"*"};
    composite qlo, qhi;
    auto lo = function_lo(qlo);
    auto hi = function_hi(qhi);
    barch::sharded_store store(call.kspace());
    heap::vector<std::string> names;
    store.range(lo, hi, -1, [&](art::value_type key) {
        if (key.size <= composite_key_size)
            return;
        // past the {lead, 0x00} is the name, encoded as an ordinary key
        auto name = encoded_key_as_string(key.sub(composite_key_size));
        if (glob::stringmatchlen(pattern, art::value_type(name.data(), name.size()), 0))
            names.push_back(name);
    });
    // range walks each shard in turn, so the names arrive per shard rather than in
    // order. A function list nobody can predict the order of is not much of a list
    std::sort(names.begin(), names.end());
    call.start_array();
    for (const auto& n : names) {
        call.push_string(n);
    }
    return call.end_array();
}

/* FUNCTIONS SYNC [repo] [commit] | STATUS | COMMANDS | CRON | QUEUES | LIBRARIES
 *
 * SYNC with nothing applies every enabled repository. One argument is a
 * repository name if it is one, and otherwise a commit to pin this apply to -
 * which is what it always meant, and still works while there is only one
 * repository to mean it about. Two arguments are the repository and the pin.
 * STATUS is one line per repository. CRON is one line per scheduled job. See
 * TODO 252 and 249. LIBRARIES is one line per stored library version - TODO 593.
 */
int FUNCTIONS(caller& call, const arg_t& argv) {
    if (argv.size() < 2)
        return call.wrong_arity();
    std::string sub(argv[1].chars(), argv[1].size);
    for (auto& ch : sub)
        ch = (char) toupper((unsigned char) ch);
    if (sub == "STATUS")
        return call.push_string(barch::functions_sync_status());
    if (sub == "SYNC") {
        if (argv.size() > 4)
            return call.wrong_arity();
        std::string err;
        if (argv.size() == 4) {
            std::string repo(argv[2].chars(), argv[2].size);
            std::string pin(argv[3].chars(), argv[3].size);
            err = barch::sync_repo(repo, pin);
        } else if (argv.size() == 3) {
            std::string one(argv[2].chars(), argv[2].size);
            // a name if it names something, a pin otherwise - the old spelling
            err = barch::have_repo(one) ? barch::sync_repo(one)
                                        : barch::sync_functions(one);
        } else {
            err = barch::sync_functions();
        }
        if (!err.empty())
            return call.push_error(err.c_str());
        return call.push_simple("OK");
    }
    if (sub == "COMMANDS") {
        // what the resp transports in this space expose, and what each needs
        auto listed = barch::functions::exposed_commands(call.kspace());
        call.start_array();
        for (const auto& e : listed) {
            std::string line = e.name + " " + e.key;
            for (size_t i = 0; i < e.categories.size(); ++i)
                line += (i == 0 ? " " : ",") + e.categories[i];
            call.push_string(line);
        }
        return call.end_array();
    }
    if (sub == "CRON")
        return call.push_string(barch::cron::status());
    if (sub == "QUEUES")
        return call.push_string(barch::mq::status());
    if (sub == "LIBRARIES") {
        call.start_array();
        for (const auto& line : barch::library::list_versions())
            call.push_string(line);
        return call.end_array();
    }
    return call.push_error("FUNCTIONS SYNC [repo] [commit]|STATUS|COMMANDS|CRON|QUEUES|LIBRARIES");
}

/* QUEUE PUSH <name> <message>
 *
 * Put a message on a declared queue - TODO 366. The reply is the sequence the
 * message was given, which is the same number the handler is told, so a sender
 * and a handler can talk about the same message even though delivery is
 * at-least-once and the handler may see it twice.
 *
 * A publish that could not reach the file is an error, not a quiet zero: the
 * whole promise of the queue is that an accepted message survives the process.
 */
int QUEUE(caller& call, const arg_t& argv) {
    if (argv.size() < 2)
        return call.wrong_arity();
    std::string sub(argv[1].chars(), argv[1].size);
    for (auto& ch : sub)
        ch = (char) toupper((unsigned char) ch);
    if (sub == "PUSH") {
        if (argv.size() != 4)
            return call.wrong_arity();
        std::string name(argv[2].chars(), argv[2].size);
        std::string data(argv[3].chars(), argv[3].size);
        uint64_t sequence = 0;
        std::string err;
        if (!barch::mq::publish(name, data, sequence, err))
            return call.push_error(err.c_str());
        return call.push_int((uint64_t) sequence);
    }
    if (sub == "STATUS")
        return call.push_string(barch::mq::status());
    return call.push_error("QUEUE PUSH <name> <message>|STATUS");
}
}

void register_function_api(function_map& r) {
    r["SETF"] = {::SETF,{"write","data","function"}};
    // a publish is a write, and it runs a stored function, so it needs both -
    // the same categories a CALLF needs. See TODO 366
    r["QUEUE"] = {::QUEUE,{"write","data","function"}};
    r["GETF"] = {::GETF,{"read","data","function"}};
    r["REMF"] = {::REMF,{"write","data","function"}};
    r["KEYSF"] = {::KEYSF,{"read","data","function"}};
    // not asynchronous any more: a call parks and the script runs in slices on the
    // foreign pool, so it owns no thread at all while it waits. See TODO 98 H
    r["CALLF"] = {::CALLF,{"read","data","function"}};
    r["FUNCTIONS"] = {::FUNCTIONS,{"write","data","function","admin"}};
}
