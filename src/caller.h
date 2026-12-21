//
// Created by teejip on 5/18/25.
//

#ifndef CALLER_H
#define CALLER_H
#include "thread_safety.h"
#include "value_type.h"
#include "variable.h"
#include "pair_shape_core.h"
#include <initializer_list>
#include <utility>
#include <memory>
#include <mutex>
#include "key_space.h"
namespace barch { struct tx_session; }
#include "foreign/driver.h"
#include "sharded_store.h"
enum contexts {
    ctx_resp = 1,
    ctx_valkey,
    ctx_rpc,
    ctx_swig
};

struct vector_stream;
struct block_data {
    block_data(std::string key, size_t shard) : key(std::move(key)), shard_index(shard){}
    std::string key{};
    size_t shard_index{};
    barch::key_space_ptr space{};
    auto shard() {
        if (!space) {
            abort_with("key space not set");
        }
        return space->get(shard_index);
    }
};
/*
 * The integer type push_int and set_int take beside int32_t and int64_t, so a call
 * with any of the three standard widths has an exact match. On Linux int64_t is
 * long, which leaves long long; on Windows int64_t is long long and long is the
 * 32 bit one left over.
 */
#if __SIZEOF_LONG__ == 8
typedef long long caller_other_int;
typedef unsigned long long caller_other_uint;
#else
typedef long caller_other_int;
typedef unsigned long caller_other_uint;
#endif

struct caller {
    typedef heap::vector<block_data> keys_t;
    // the cursor itself is barch::scan_cursor, defined with the sharding layer: what a
    // scan has got to is sharding state, and only sharded_store looks inside one. what
    // is the connection's business, and stays here, is how long they live, how many are
    // allowed, and what they cost
    typedef barch::scan_cursor_ptr iteration_ptr;
    typedef heap::map<size_t,iteration_ptr> iterations_t;
private:
    iterations_t iterations{};
    size_t iteration_id = 65535;
public:
    struct life_guard;
private:
    /** see guard(). Copied as empty: a copy is another caller with a guard of its own */
    struct guard_slot {
        std::shared_ptr<caller::life_guard> p{};
        guard_slot() = default;
        guard_slot(const guard_slot&) {}
        guard_slot& operator=(const guard_slot&) { return *this; }
    };
    guard_slot guard_{};
public:
    iteration_ptr create_iteration() {
        auto iter = std::make_shared<barch::scan_cursor>();
        iter->id = ++iteration_id;
        iterations[iter->id] = iter;

        return iter;
    }
    iteration_ptr get_iteration(size_t id) {
        auto iter = iterations.find(id);
        if (iter == iterations.end()) {
            return nullptr;
        }
        return iter->second;
    }
    void erase_iteration(size_t id) {
        iterations.erase(id);
    }
    /**
     * how many SCAN cursors this connection is holding open. One is added by a SCAN
     * that does not finish and dropped again when it runs out of shards, so a client
     * that abandons a scan half way leaves one behind until the connection closes.
     */
    [[nodiscard]] size_t iteration_count() const {
        return iterations.size();
    }
    /**
     * bytes held by those cursors. The page buffer is what actually costs anything -
     * it holds a copy of the page being walked - and the shard list is one pointer per
     * shard of the space being scanned.
     */
    [[nodiscard]] size_t iteration_memory() const {
        size_t total = 0;
        for (const auto& it : iterations) {
            if (!it.second) continue;
            total += it.second->memory();
        }
        return total;
    }
    /**
     * drop every cursor this connection holds, and say how many went. For a client that
     * knows it has abandoned scans and would rather not wait for the connection to close.
     */
    size_t clear_iterations() {
        size_t cleared = iterations.size();
        iterations.clear();
        return cleared;
    }
    /*
     * What a call interface holds instead of the caller - TODO 559.
     *
     * The interface a script reaches lives as long as the call using it, and a call
     * that parks can outlive the caller that started it: a client that disconnects
     * while its CALLF waits on I/O has its session, and this caller with it, freed
     * by the collector, and the job then resumes on a pool thread. The interface's
     * `barch.space` and `barch.call` used to hold `caller&`, read its rights through
     * it and even wrote `named_acl` into the freed session.
     *
     * So they hold this. `c` is cleared under `mu` as the caller is destroyed - by the
     * most derived destructor, before any of its members go - and a use takes `mu`
     * and finds either a whole caller or none. A copy of a caller gets a guard of its
     * own, since the guard names the object it's in.
     */
    struct life_guard {
        barch::mutex mu;
        caller* c BARCH_GUARDED_BY(mu){nullptr};
    };
    std::shared_ptr<life_guard> guard() {
        if (!guard_.p) {
            guard_.p = std::make_shared<life_guard>();
            barch::lock_guard lock(guard_.p->mu);   // not shared yet; the analysis wants it held
            guard_.p->c = this;
        }
        return guard_.p;
    }
    /** for the most derived destructor to call first; safe to call again */
    void revoke_guard() {
        if (guard_.p) {
            barch::lock_guard lock(guard_.p->mu);
            guard_.p->c = nullptr;
        }
    }
    virtual ~caller() { revoke_guard(); }
    int ctx{ctx_valkey};

    void set_context(int in_ctx) {
        this->ctx = in_ctx;
    }
    [[nodiscard]] int get_context() const {
        return this->ctx;
    }
    [[nodiscard]] virtual bool is_collecting_exec() const {
        return false;
    }
    [[nodiscard]] virtual size_t results_count() const = 0;
    [[nodiscard]] virtual size_t errors_count() const = 0;
    [[nodiscard]] virtual bool is_remote() const = 0;
    [[nodiscard]] virtual int wrong_arity() = 0;
    [[nodiscard]] virtual int syntax_error() = 0;
    [[nodiscard]] virtual int error() const = 0;
    [[nodiscard]] virtual int push_error(const char * e) = 0;
    virtual int key_check_error(art::value_type k) = 0;
    virtual int push_null() = 0;
    [[nodiscard]] virtual int ok() const = 0;
    virtual int push_bool(bool value) = 0;
    virtual int push_ll(int64_t l) = 0;
    virtual int push_int(caller_other_int l) = 0;
    virtual int push_int(caller_other_uint l) = 0;
    virtual int push_int(int64_t l) = 0;
    virtual int push_int(uint64_t l) = 0;
    virtual int push_int(int32_t l) = 0;
    virtual int push_int(uint32_t l) = 0;
    virtual int set_int(size_t at, caller_other_int l) = 0;
    virtual int set_int(size_t at, caller_other_uint l) = 0;
    virtual int set_int(size_t at, int64_t l) = 0;
    virtual int set_int(size_t at, uint64_t l) = 0;
    virtual int set_int(size_t at, int32_t l) = 0;
    virtual int set_int(size_t at, uint32_t l) = 0;
    virtual int to_array(size_t at) = 0;
    virtual int push_double(double l) = 0;
    virtual int push_vt(art::value_type v) = 0;
    // a GET value: RESP bulk, no `$` prefix hack. default is push_vt
    virtual int push_bulk(art::value_type v) {
        return push_vt(v);
    }
    virtual int push_simple(art::value_type v) = 0;
    virtual int push_simple(const char * v) = 0;
    // a write's "OK". default is push_simple("OK")
    virtual int push_ok() {
        return push_simple("OK");
    }
    virtual int push_simple(const std::string& v) = 0;
    virtual int push(const Variable & v) = 0;
    virtual size_t pop_back(size_t) {
        return 0;
    }
    virtual int start_array() = 0;
    // A hint from a known result count. The caller still counts what it emits.
    virtual int start_sized_array(size_t) { return start_array(); }
    virtual int end_array() = 0;
    /** this connection's view of the replicated spaces, when it has one - TODO 613 */
    virtual barch::cluster::session* cluster_session() { return nullptr; }
    /** this connection's transaction, BEGINTX ... COMMITTX - TODO 693; null when it has none */
    virtual barch::tx_session* transaction() { return nullptr; }
    /** the session's transaction itself, for a script's caller to share - TODO 705 */
    virtual std::shared_ptr<barch::tx_session> shared_transaction() { return nullptr; }
    /**
     * KEYS (and later VALUES) can send its reply to the connection as encoded
     * bytes instead of keeping it on the result stack. false means there is no
     * socket: keep using push().
     *
     * It encodes each item into its own buffer with encode_socket_item, then sends
     * the array with write_socket_array: header and items together, so the count
     * is always the number of items - TODO 491. Sending the count first and the
     * items as a second walk found them padded the reply with nils whenever the
     * store changed in between.
     */
    [[nodiscard]] virtual bool can_write_socket() const {
        return false;
    }
    virtual void encode_socket_item(vector_stream&, const Variable&) {
    }
    virtual bool write_socket_array(size_t, const vector_stream&) {
        return false;
    }
    /**
     * a map and a set are arrays that carry their own RESP3 wire type. On a RESP2
     * connection they are written as a flat array, so the default just opens one and
     * a reply builder that cannot tell them apart stays correct.
     */
    virtual int start_map() {
        return start_array();
    }
    virtual int end_map() {
        return end_array();
    }
    virtual int start_set() {
        return start_array();
    }
    virtual int end_set() {
        return end_array();
    }
    /**
     * around each pair of a reply made of pairs: an array of its own under RESP3, and
     * nothing under RESP2. `list` is false for a reply that is one pair - TODO 948
     */
    int start_pair(bool list = true) {
        barch::pair_shape_core::open_pair(*this, barch::pair_shape_core::pairs(get_protocol(), list));
        return 0;
    }
    int end_pair(bool list = true) {
        barch::pair_shape_core::close_pair(*this, barch::pair_shape_core::pairs(get_protocol(), list));
        return 0;
    }
    /**
     * a verbatim string carries a format tag in RESP3 and is an ordinary bulk string
     * in RESP2, which is what the default falls back to
     */
    virtual int push_verbatim(art::value_type v, const char* /*format*/ = "txt") {
        return push_vt(v);
    }
    /**
     * the RESP version this connection negotiated with HELLO. 2 unless it asked for 3,
     * and always 2 where the protocol is not ours to choose, as in the valkey module.
     */
    [[nodiscard]] virtual int get_protocol() const {
        return 2;
    }
    virtual void set_protocol(int) {
    }
    /**
     * take the value most recently pushed back off the reply. A command that runs
     * another one needs to read its answer rather than let it through into the reply it
     * is building - HELLO runs AUTH and must not ship AUTH's OK in front of the
     * handshake. Answers false when there is nothing to take, which is also what a
     * reply builder that cannot rewind always answers.
     */
    virtual bool pop_value(Variable& /*into*/) {
        return false;
    }
    /**
     * Make room now for the reply built so far, so writing it out can't run out of
     * memory. A pop calls it after its reply and before it writes: a failure here
     * still changes nothing - TODO 1118. A builder that streams as it goes has
     * nothing to reserve.
     */
    virtual void reply_room() {}
    virtual int push_encoded_key(art::value_type key) = 0;
    virtual int push_string(const std::string& value) = 0;
    virtual int set_string(size_t at, const std::string& value) = 0;
    virtual int push_values(const std::initializer_list<Variable>& keys) = 0;
    [[nodiscard]] virtual std::string get_info() const = 0;
    virtual void start_call_buffer() = 0;
    virtual void finish_call_buffer() = 0;
    /**
     * SETINTX's work - TODO 778: BEGINTX (PESSIMISTIC when asked), a SET of key to value
     * and COMMITTX, each run as a client's command would be. What COMMITTX answers is the
     * answer. Only a client connection can, which has a transaction of its own.
     */
    virtual int set_in_transaction(const std::string& /*key*/, const std::string& /*value*/, bool /*pessimistic*/) {
        return push_error("ERR SETINTX needs a client connection");
    }
    [[nodiscard]] virtual const std::string& get_user() const = 0;
    [[nodiscard]] virtual const heap::vector<bool>& get_acl() const = 0;
    virtual void set_acl(const std::string& user, const heap::vector<bool>& acl) = 0;
    /**
     * the rights this connection holds *in the space it is working in*.
     *
     * The same as get_acl() where the user has no per-space overrides, which is every
     * user until someone writes one. See TODO 135.
     */
    [[nodiscard]] virtual const heap::vector<bool>& get_space_acl() {
        return get_acl();
    }
    /**
     * the rights this connection holds in a *named* space, which may not be the one
     * it is working in - a script reaching `barch.space.other` needs them there.
     */
    [[nodiscard]] virtual const heap::vector<bool>& acl_for(const std::string&) {
        return get_acl();
    }
    /**
     * the interface a script gets, kept between calls. Null where nothing caches, and
     * whoever builds it stores it here. Dropped when the rights change - see set_acl.
     */
    /**
     * where a resolved function name is remembered, per connection.
     *
     * Only *hits* go in here. A miss must never be cached: a name tried before it
     * existed has to resolve once it does, or SETF followed by a call on the same
     * connection fails for a reason that has nothing to do with the function. A hit
     * has no such hazard - the session already keeps whatever it compiled. See
     * TODO 98 C and F5.
     */
    typedef std::function<int(caller&, const arg_t&)> resolved_fn;
    /**
     * what a name resolved to: the callable, and the rights it needs.
     *
     * `cats` is empty for a plain stored function, which is authorized against
     * the one `function_cats()` set as it always was. A command exposed by a resp
     * `transport()` carries its own, so a read-only one needs @read and a writing
     * one needs @write - and `is_write && is_data` is what sends the call on to a
     * replication destination, which a stored function could not say before.
     * See TODO 188.
     */
    struct resolved {
        resolved_fn call{};
        heap::vector<bool> cats{};
        bool is_write{false};
        bool is_data{false};
    };
    virtual heap::string_map<resolved>* resolutions(const std::string&) {
        return nullptr;
    }
    /** the interface a call running in one space, defined in another, reaches - see
     *  rpc_caller's, which keeps a few of them. An empty slot is the caller's to fill */
    virtual barch::foreign::call_interface_ptr& script_interface(const std::string& /*running_in*/,
                                                                 const std::string& /*defined_in*/) {
        static thread_local barch::foreign::call_interface_ptr none{};
        none.reset();
        return none;
    }
    /**
     * the Luau states this connection has built, one per key space it has called a
     * function in. Null where there is no session to hang them on - the swig and
     * module paths - and a function there is compiled for the call and thrown away.
     */
    virtual const barch::foreign::function_states_ptr& function_states() const {
        static const barch::foreign::function_states_ptr none{};
        return none;
    }
    /**
     * how deep in a chain of nested script calls this caller is - see TODO 98 E.
     *
     * A function reaches another through `barch.call("CALLF", ...)`, and each level
     * builds its own state with its own deadline, so the deadline bounds one call and
     * not a tree of them. The depth is carried on the caller rather than in a thread
     * local because a nested call can park and come back on a different thread, which
     * would lose the count exactly where it matters.
     */
    [[nodiscard]] virtual int script_depth() const { return 0; }
    virtual void set_script_depth(int) {}
    virtual barch::key_space_ptr& kspace() = 0;
    virtual barch::key_space_ref ks_ref() = 0;
    virtual void set_kspace(const barch::key_space_ptr& ks) = 0;
    virtual void use(const std::string& name) = 0;
    virtual void transfer_rpc_blocks(const barch::abstract_session_ptr& ) {};
    virtual void erase_blocks(const barch::abstract_session_ptr& ) {};
    virtual void add_block(const keys_t& blocks, uint64_t to_ms, std::function<void(caller&, const keys_t&)>) = 0;
    /**
     * said once the session has put this caller's blocks on their shards.
     *
     * Something that parks and then starts its own work has a race: the work can
     * finish, and wake, before the waiter it is waking exists. Foreign covers it by
     * kicking each blocked key after registering; this is the same re-check for
     * anything else that parks - a stored function, so far. See TODO 98 H.
     */
    virtual void after_blocks_registered() {}
    /** what after_blocks_registered should call, set by whoever parked */
    virtual void set_blocks_registered(std::function<void()>) {}
    virtual bool has_blocks() = 0;
    /**
     * said by a block callback that was woken and found nothing to give.
     *
     * The waiter stays parked instead of answering. A wake is a hint that a key changed,
     * not a promise that there is something there: a transaction can add and remove a
     * member before anything is sent, and a key can be emptied by whoever got there
     * first. Answering nil in that case unblocks a client that redis leaves waiting.
     * Only the timeout answers nil. See DONE 125
     */
    virtual void retry_block() {}
    virtual bool take_block_retry() { return false; }
    /**
     * said by a block callback on a timeout that has to keep waiting - TODO 874. The
     * timeout took the blocks off; these go back on, with `to_ms` (0 is no timer),
     * and the callback stays. With retry_block the session parks again.
     */
    virtual void block_again(const keys_t&, uint64_t) {}
    virtual void sort_pushed_results() = 0;
    [[nodiscard]] virtual size_t stack() const {
        return 0;
    }
    Variable empty {nullptr};

    [[nodiscard]] virtual const Variable& back() const {
        return empty;
    }
    int push_variable(const Variable& var) {
        switch (var.index()) {
            case var_bool:
                return push_bool(var.to_bool());
            case var_int64:
                return push_int(var.to_int64());
            case var_uint64:
                return push_int(var.to_uint64());
            case var_double:
                return push_double(var.to_double());
            case var_string:
                return push_string(var.to_string());
            case var_array: {
                const auto &a = std::get< heap::vector<wrapped_variable_t>>(var);
                start_array();
                for (const auto& el: a) {
                    const Variable & v = el;
                    push_variable(v);
                }
                return end_array();
            }
            case var_null:
                return push_null();
            case var_error:
                return push_error(var.to_string().c_str());
            default:
                abort_with("invalid type");
        }
    }
};

typedef std::function<int(caller& call,const arg_t& argv)> call_type;
struct command {
    command(const call_type& call, const std::vector<std::string_view>& args_,barch::key_space_ptr space) : call(call),space(space) {
        args.reserve(args_.size());
        for (auto& a: args_) {
            args.emplace_back(a);
        }
    }
    command(const call_type& call, const std::vector<std::string>& args_,barch::key_space_ptr space) : call(call),space(space) {
        args.reserve(args_.size());
        for (auto& a: args_) {
            args.emplace_back(a);
        }
    }
    command(const call_type& call, const heap::vector<std::string>& args_,barch::key_space_ptr space) : call(call),space(space) {
        args.reserve(args_.size());
        for (auto& a: args_) {
            args.emplace_back(a);
        }
    }
    command(const call_type& call, arg_t args_, barch::key_space_ptr space) : call(call), space(space) {
        args.reserve(args_.size());
        for (auto a : args_) {
            args.push_back(a.to_string());
        }
    }
    call_type call{};
    heap::vector<std::string> args{};
    barch::key_space_ptr space{};
};
typedef heap::vector<command> commands_t;
#endif //CALLER_H
