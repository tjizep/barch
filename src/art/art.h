#pragma once
#include <atomic>
#include <functional>
#include <mutex>
#include <netinet/in.h>

//#include "abstract_shard.h"
#include "nodes.h"
#include "../logical_allocator.h"
#include "../keyspec.h"
#include "../value_type.h"
#include "../rpc/server.h"
#include "counted_locks.h"

extern std::shared_mutex &get_lock();

/**
 * global statistics
 */

struct art_statistics {
    art_statistics() {}
    ~art_statistics() {}
    int64_t leaf_nodes {};
    int64_t node4_nodes {};
    int64_t node16_nodes {};
    int64_t node48_nodes {};
    int64_t node256_nodes {};
    int64_t node256_occupants {};
    int64_t bytes_allocated {};
    int64_t bytes_interior {};
    int64_t heap_bytes_allocated {};
    int64_t vmm_bytes_allocated {};
    /** the part of vmm_bytes_allocated mapped from named files - TODO 341 */
    int64_t named_vmm_bytes_allocated {};
    int64_t value_bytes_compressed {};
    int64_t vacuums_performed {};
    int64_t last_vacuum_time {};
    int64_t leaf_nodes_replaced {};
    int64_t pages_evicted {};
    int64_t keys_evicted {};
    /** whole stored files dropped by the space maintenance thread - TODO 302 */
    int64_t files_evicted {};
    int64_t pages_defragged {};
    int64_t vmm_pages_defragged {};
    int64_t vmm_pages_popped {};
    int64_t vmm_bytes_released {};
    int64_t read_locks_active{};
    int64_t write_locks_active{};

    int64_t exceptions_raised {};
    int64_t maintenance_cycles {};
    int64_t shards {};
    int64_t local_calls {};
    int64_t max_spin {};
    int64_t logical_allocated {};
    int64_t connection_buffer_bytes {};
    int64_t bytes_in_free_lists {};
    int64_t oom_avoided_inserts {};
    int64_t function_timeouts {};
    int64_t function_errors {};
    int64_t keys_found {};
    int64_t new_keys_added {};
    int64_t keys_replaced {};
    int64_t queue_reorders {};
};

struct art_ops_statistics {
    art_ops_statistics(){}
    ~art_ops_statistics(){}
    int64_t delete_ops {};
    int64_t set_ops {};
    int64_t iter_ops {};
    int64_t iter_range_ops {};
    int64_t range_ops {};
    int64_t get_ops {};
    int64_t lb_ops {};
    int64_t size_ops {};
    int64_t insert_ops {};
    int64_t min_ops {};
    int64_t max_ops {};
};

struct art_repl_statistics {
    int64_t bytes_recv{};
    int64_t bytes_sent{};
    int64_t out_queue_size{};
    int64_t instructions_failed{};
    int64_t insert_requests{};
    int64_t remove_requests{};
    int64_t find_requests{};
    int64_t barch_requests{};
    int64_t request_errors{};
    int64_t redis_sessions{};
    int64_t attempted_routes{};
    int64_t routes_succeeded{};
    int64_t refused_connections{};
    int64_t accept_errors{};
    int64_t net_errors{};
    int64_t resp_parse_errors{};
    int64_t resp_err_invalid_array_size{};
    int64_t resp_err_invalid_bulk_size{};
    int64_t resp_err_null_bulk_string{};
    int64_t resp_err_negative_bulk_size{};
    int64_t resp_err_item_too_long{};
    int64_t resp_err_missing_crlf{};
    int64_t resp_err_bulk_size_mismatch{};
    int64_t resp_err_invalid_state{};
};

namespace art {
    typedef std::function<int(void *data, art::value_type key, art::value_type value)> CallBack;
    typedef std::function<int(const art::node_ptr &)> LeafCallBack;
    typedef std::function<void(const art::node_ptr &)> NodeResult;

    node_ptr alloc_node_ptr(alloc_pair& alloc, unsigned ptrsize, unsigned nt, const children_t &c);

    struct tree :  public alloc_pair {
        tree(const std::string& name, size_t shard_number, node_ptr rrrr, uint64_t ssss)
        : alloc_pair(shard_number,name), root(rrrr), size(ssss) {}
        node_ptr root{};
        // get_size() is called from maintenance under a shared latch, and
        // sometimes without one. Writers still take the unique latch; relaxed
        // is enough that a concurrent SIZE is defined rather than a data race.
        // See TODO 214.
        std::atomic<uint64_t> size{};
        bool opt_use_trace = true;
        trace_list trace{};
        node_ptr last_leaf_added{};
    private:
        // How many leaves have the tomb flag. Only the methods below change it,
        // and they change the flag with it - TODO 1141.
        std::atomic<uint64_t> tomb_stones {};
    public:
        [[nodiscard]] uint64_t tomb_count() const {
            return tomb_stones.load(std::memory_order_relaxed);
        }
        // For a whole-shard reset: a flush, a rollback, a spare shard.
        void set_tomb_count(uint64_t n) {
            tomb_stones.store(n, std::memory_order_relaxed);
        }
        // For a leaf a load reads back with the flag already set.
        void count_loaded_tomb(const leaf* l) {
            if (l && l->is_tomb())
                tomb_stones.fetch_add(1, std::memory_order_relaxed);
        }
        // Makes l a tomb and counts it. False when it already was one.
        bool mark_tomb(leaf* l) {
            if (!l || l->is_tomb())
                return false;
            l->set_tomb();
            tomb_stones.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        // Makes dl a live leaf again and uncounts it. False when it wasn't a tomb.
        bool erase_tomb(leaf* dl) {
            if (!dl || !dl->is_tomb())
                return false;
            if (tomb_stones.load(std::memory_order_relaxed) == 0)
                throw_exception<std::runtime_error>("invalid tombstone count");
            dl->unset_tomb();
            tomb_stones.fetch_sub(1, std::memory_order_relaxed);
            return true;
        }
        // Replace an existing leaf in place once is_leaf_direct_replacement holds:
        // clears tomb state, copies value, updates expiry/volatile/compressed in one
        // place - TODO 1171, 1172.
        void replace_leaf_in_place(leaf* dl, value_type value, const key_options& options) {
            const bool was_tomb = dl->is_tomb();
            const auto keep_exp = was_tomb ? leaf::ExpiryType{0} : dl->expiry_ms();
            erase_tomb(dl);
            dl->set_value(value);
            dl->set_expiry(options.is_keep_ttl() ? keep_exp : options.get_expiry());
            options.is_volatile() ? dl->set_volatile() : dl->unset_volatile();
            dl->set_compressed(options.is_compressed());
        }
        void update_trace(int direction);
        void clear_trace() {
            if (opt_use_trace)
                trace.clear();

        }

        void pop_trace() {
            if (opt_use_trace)
                trace.pop_back();
        }

        void push_trace(const trace_element &te) {
            if (opt_use_trace)
                trace.push_back(te);
        }
        void log_trace() const ;

        /**
         * leaf allocation
         * @param key
         * @param v value associated with key
         * @param ttl how long it may live
         * @param is_volatile it may be evicted if the lru/lfu-evict volatile flags are on
         * @return address of leaf created
         */
        node_ptr tree_make_leaf(value_type key, value_type v, key_options options);
        node_ptr tree_make_leaf(value_type key, value_type v, leaf::ExpiryType ttl = 0, bool is_volatile = false, bool is_compressed = false) ;
        node_ptr alloc_node_ptr(unsigned ptrsize, unsigned nt, const children_t &c);
        node_ptr alloc_8_node_ptr(unsigned nt);
        virtual ~tree() = default;
    };
}

/**
 * Destroys an ART tree
 * @return 0 on success.
 */
int tree_destroy(art::tree *t);

namespace art {
    /**
     * inserts a new value into the art tree
     * a key cannot contain any embedded nulls. a terminating null char will
     * be added if it does not exist
     * TODO: no checks for embedded nulls are currently done
     * @arg t the tree
     * @arg key the key the key cannot have embedded 0 chars a terminating 0 char will be added if it does not exist
     * @arg key_len the length of the key
     * @arg value opaque value.
     * @return true was inserted or replaced, otherwise
     * The old value is captured in the callback
     * exceptions may happen
     */
    bool insert(tree *t, const key_options &options, value_type key, value_type value, const NodeResult &fc);

    bool insert(tree *t, const key_options &options, value_type key, value_type value, bool replace, const NodeResult &fc);

    /**
     * inserts a new value into the art tree (not replacing)
     * check above for notes on embedded nulls
     * @arg t the tree
     * @arg key the key
     * @arg key_len the length of the key
     * @arg value opaque value.
     * @return null if the item was newly inserted, otherwise
     * the old value pointer is returned.
     */
    void insert_no_replace(tree *t, const key_options &options, value_type key, value_type value, const NodeResult &fc);

    /**
     * Deletes a value from the ART tree
     * @arg t The tree
     * @arg key The key
     * @arg key_len The length of the key
     * @return NULL if the item was not found, otherwise
     * the value pointer is returned.
     */
    void erase(tree *t, value_type key);

    void erase(tree *t, value_type key, const NodeResult &fc);

    /**
     * Searches for a value in the ART tree
     * @arg t The tree
     * @arg key The key
     * @arg key_len The length of the key
     * @return NULL if the item was not found, otherwise
     * the value pointer is returned.
     */
    node_ptr search(const tree *t, value_type key);

    /**
     * Returns the minimum valued leaf
     * @return The minimum leaf or NULL
     */
    node_ptr minimum(const tree *t);

    /**
     * call 'updater' if key exists. updater can return a new leaf to replace the existing one.
     * if 'updater' returns null then nothing is updated
     * @param t the art tree with root node
     * @param key key to find
     * @param updater function to call for supplying modified key
     */
    bool update(tree *t, value_type key, const std::function<node_ptr(const node_ptr &leaf)> &updater);

    /**
     * Returns the maximum valued leaf
     * @return The maximum leaf or NULL
     */
    node_ptr maximum(const tree *t);

    /**
     * Returns the lower bound value of a given key
     * lower bound is defined as first value not less than the key parameter
     * @arg t The tree
     * @arg key The key
     * @arg key_len The length of the key
     * @return the lower bound or NULL if there is no value not less than key
     */

    /**
     * find the lower bound, discarding the trace taken to get there. use this when
     * only the leaf is wanted - the trace is not retained anywhere a caller can reach,
     * deliberately, because a trace only describes the tree as it stood during this
     * call and goes stale the moment anything else walks or modifies it.
     */
    node_ptr lower_bound(const art::tree *t, value_type key);

    /**
     * the same, but the caller supplies the trace and therefore owns it. use this
     * whenever the trace is needed after the call - notably when it will be used to
     * rewrite the path, as art::update does - so that its lifetime is visible and
     * nothing else can refill it underneath.
     */
    node_ptr lower_bound(trace_list& trace, const art::tree *t, value_type key);

#if 0
    /**
     * Iterates through the entries pairs in the map,
     * invoking a callback for each. The call back gets a
     * key, value for each and returns an integer stop value.
     * If the callback returns non-zero, then the iteration stops.
     * @arg t The tree to iterate over
     * @arg cb The callback function to invoke
     * @arg data Opaque handle passed to the callback
     * @return 0 on success, or the return of the callback.
     */
    int iter(tree *t, CallBack cb, void *data);

    /**
     * Iterates through the entries pairs in the map,
     * invoking a callback for each that matches a given prefix.
     * The call back gets a key, value for each and returns an integer stop value.
     * If the callback returns non-zero, then the iteration stops.
     * @arg t The tree to iterate over
     * @arg prefix The prefix of keys to read
     * @arg prefix_len The length of the prefix
     * @arg cb The callback function to invoke
     * @arg data Opaque handle passed to the callback
     * @return 0 on success, or the return of the callback.
     */
    int iter_prefix(tree *t, value_type prefix, CallBack cb, void *data);
#endif
}

/**
 * iterates through a range from small to large from key to key_end
 * the first key is located in constant time
 * @return 0 on success, or the return of the callback.
 */
namespace art {

    node_ptr find(const art::tree* t, value_type key);

    int range(const tree *t, value_type key, value_type key_end, CallBack cb, void *data);
#if 0
    int range(const tree *t, value_type key, value_type key_end, LeafCallBack cb);
#endif
    int64_t distance(const tree *t, const trace_list &a, const trace_list &b);

    int64_t fast_distance(const trace_list &a, const trace_list &b);
    /**
     * glob match all the key's except the deleted ones
     * This is a multi threaded iterator and care should be taken
     */
    void glob(tree *t, const keys_spec &spec, value_type pattern, bool value, const std::function<bool(const leaf &)> &cb);
    /**
     * Every leaf in `t`'s own tree, deleted ones too, in key order, on this thread; stops
     * when `cb` answers false - TODO 710. Not a dependent shard's source. For a small
     * tree (a transaction's overlay), where glob's queue and its threads cost far more
     * than the walk.
     */
    void each_leaf(const tree *t, const std::function<bool(const leaf &)> &cb);

    /**
     * match all values agains the
     * @param t
     * @param spec
     * @param pattern
     * @param cb
     */
    void values(tree *t, const keys_spec &spec, value_type pattern, const std::function<bool(const leaf &)> &cb);

    /**
     * sometimes the shard needs to know this fact
     * @param dl
     * @param value
     * @param options
     * @return if it can be overwritten directly
     */
    bool is_leaf_direct_replacement(const art::leaf* dl, art::value_type value, const art::key_options &options);
    /**
     * Resolve KEEPTTL against an existing leaf `dl` before allocating a replacement.
     * A tomb is logically absent, so KEEPTTL does not inherit a tomb's cached-miss
     * expiry - TODO 1172.
     */
    inline key_options resolved_replace_options(const art::leaf* dl, const art::key_options& options) {
        if (!options.is_keep_ttl())
            return options;
        key_options out = options;
        out.set_keep_ttl(false);
        out.set_expiry(dl->is_tomb() ? 0 : dl->expiry_ms());
        return out;
    }

    /**
     * filter a key - may throw if key is malformed
     *
     * an art key carries its null terminator. if the caller's key already does, it is
     * returned untouched and temp_key is not written; if it does not, the terminated
     * copy is put in temp_key and the result points into it.
     *
     * so the result borrows from temp_key, and is only valid while temp_key is alive
     * and unmodified. give every call its own buffer - usually a local, which costs
     * nothing in the common case because a terminated key is never copied. sharing one
     * buffer between calls is what makes a filtered key go stale underneath its holder,
     * and a caller that holds one across anything re-entrant (a dependency lookup, a
     * supplied callback) would then be reading someone else's key. see DONE 14.
     *
     * @param temp_key storage for the terminated copy, when one is needed
     * @param key
     * @return the reconditioned key that will be compatible with an art
     */
    value_type s_filter_key(std::string& temp_key, value_type key);

    /**
     * Refuse a key that is not NUL terminated, rather than store it short.
     *
     * A leaf takes its key length from `value_type::length()`, which is
     * `size - 1` on the promise that the last byte is the terminator. A key
     * built without one - a `value_type` straight from a `std::string`, say -
     * therefore loses its final character, silently, at the one place the whole
     * store trusts: the insert. `s_filter_key` enforces the promise at the
     * command boundary, but `art::insert` is reachable without it, so this is
     * the loud check that turns a quiet truncation into a refusal. See TODO 448.
     */
    void require_terminated_key(value_type key);
}


