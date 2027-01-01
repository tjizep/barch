//
// Created by teejip on 5/20/25.
//

#ifndef SWIG_API_H
#define SWIG_API_H
#include "thread_safety.h"
#ifdef SWIG
// SWIG reads this header without the include above
#define BARCH_GUARDED_BY(x)
#endif
#include "rpc_caller.h"
#include <memory>
#include <string>
#include <vector>
void setConfiguration(const std::string& name, const std::string& value);
void load(const std::string& host, const std::string& port);
void load(const std::string& host, int port);
void ping(const std::string &host, const std::string& port);
void ping(const std::string &host, int port);
void start(const std::string &host, const std::string& port);
void start(const std::string &host, int port);
void start(int port);
void stop();


unsigned long long size();
unsigned long long sizeAll();
void save();
void saveAll();
void load();
bool clear();
bool clearAll();
void publish(const std::string &ip, const std::string &port);
void publish(const std::string &ip, int port);
void pull(const std::string &ip, const std::string &port);
void pull(const std::string &ip, int port);
long long calls(const std::string &name);
void testKv();
struct repl_statistics {
    repl_statistics(){}
    ~repl_statistics(){}
    long long bytes_recv{};
    long long bytes_sent{};
    long long out_queue_size{};
    long long instructions_failed{};
    long long insert_requests{};
    long long remove_requests{};
    long long find_requests{};
    long long barch_requests{};
    long long request_errors{};
    long long redis_sessions{};
    long long attempted_routes{};
    long long routes_succeeded{};
    long long refused_connections{};
    long long accept_errors{};
    long long net_errors{};
    long long resp_parse_errors{};
    long long resp_err_invalid_array_size{};
    long long resp_err_invalid_bulk_size{};
    long long resp_err_null_bulk_string{};
    long long resp_err_negative_bulk_size{};
    long long resp_err_item_too_long{};
    long long resp_err_missing_crlf{};
    long long resp_err_bulk_size_mismatch{};
    long long resp_err_invalid_state{};
};
struct ops_statistics {
    ops_statistics(){}
    ~ops_statistics(){}
    long long delete_ops {};
    long long set_ops {};
    long long iter_ops {};
    long long iter_range_ops {};
    long long range_ops {};
    long long get_ops {};
    long long lb_ops {};
    long long size_ops {};
    long long insert_ops {};
    long long min_ops {};
    long long max_ops {};
};
struct statistics_values {
    statistics_values() {}
    ~statistics_values() {}
    long long leaf_nodes {};
    long long node4_nodes {};
    long long node16_nodes {};
    long long node48_nodes {};
    long long node256_nodes {};
    long long node256_occupants {};
    long long bytes_allocated {};
    long long bytes_interior {};
    long long heap_bytes_allocated {};
    long long vmm_bytes_allocated {};
    long long named_vmm_bytes_allocated {};
    long long value_bytes_compressed {};
    long long vacuums_performed {};
    long long last_vacuum_time {};
    long long leaf_nodes_replaced {};
    long long pages_evicted {};
    long long keys_evicted {};
    long long files_evicted {};
    long long pages_defragged {};
    long long vmm_pages_defragged {};
    long long vmm_pages_popped {};
    long long vmm_bytes_released {};
    long long read_locks_active {};
    long long write_locks_active {};
    long long exceptions_raised {};
    long long maintenance_cycles {};
    long long shards {};
    long long local_calls {};
    long long max_spin {};
    long long logical_allocated {};
    long long connection_buffer_bytes {};
    long long bytes_in_free_lists {};
    long long oom_avoided_inserts {};
    long long function_timeouts {};
    long long function_errors {};
    long long keys_found {};
    long long new_keys_added {};
    long long keys_replaced {};
};

struct configuration_values {
    int compression = 0;
    long long n_max_memory_bytes{std::numeric_limits<long long>::max()};
    long long maintenance_poll_delay{40};
    long long max_defrag_page_count{1};
    long long save_interval{120 * 1000};
    long long max_modifications_before_save{1300000};
    long long rpc_max_buffer{32768*4};
    long long rpc_client_max_wait_ms{30000};
    unsigned iteration_worker_count{2};
    float min_fragmentation_ratio = 0.6f;
    bool active_defrag = false;
    bool evict_volatile_lru{false};
    bool evict_allkeys_lru{false};
    bool evict_volatile_lfu{false};
    bool evict_allkeys_lfu{false};
    bool evict_volatile_random{false};
    bool evict_allkeys_random{false};
    bool evict_volatile_ttl{false};
    bool log_page_access_trace{false};
    std::string external_host{"localhost"};
    std::string bind_interface{"127.0.0.1"};
    int listen_port{12145};
};
configuration_values config();
repl_statistics repl_stats();
ops_statistics ops_stats();
statistics_values stats();
/**
 * A value holds one of string, integer, double, bool or null
 */
class Value {
public:
    int tuple = 0;
    Value(){};
    Value(std::nullptr_t): var(nullptr){};
    Value(const Variable& var) : var(var){};
    Value(const bool var) : var(var){};
    Value(const std::string& var) : var(var){};
    Value(const char* var) : var(var){};
    Value(const double& var) : var(var){};
    Value(const long long& var) : var((int64_t)var){};
    bool isBoolean() const {
        return var.isBoolean();
    }
    bool isInteger() const {
        return var.isInteger();
    }
    bool isDouble() const {
        return var.isDouble();
    }
    bool isString() const {
        return var.isString();
    }
    bool isNull() const {
        return var.isNull();
    }
    void set(const char* v)  {
        var = v;
    };
    void set(const double& v) {
        var = v;
    };
    void set(const long long& v) {
        var = v;
    };

    std::string s() const {
        return var.s();
    }

    double d() const {
        return var.d();
    }

    long long i() const {
        return var.i();
    }

    long long b() const {
        return var.b();
    }

    std::string t() const {
        return var.t();
    }

    void set(const Variable& v) {
        this->var = v;
    }

    bool operator==(const std::string& r)  const {
        return r == s();
    }

    bool operator==(const double& r)  const {
        return r == d();
    }

    bool operator==(const long long& r)  const {
        return r == i();
    }

    bool operator<(const std::string& r)  const {
        return s() < r;
    }

    bool operator<(const double& r)  const {
        return d() < r;
    }

    bool operator<(const long long& r)  const {
        return i() < r;
    }

    bool operator>(const std::string& r)  const {
        return s() > r;
    }

    bool operator>(const double& r)  const {
        return d() > r;
    }

    bool operator>(const long long& r)  const {
        return i() > r;
    }

    bool operator<=(const std::string& r)  const {
        return s() <= r;
    }

    bool operator<=(const double& r)  const {
        return d() <= r;
    }

    bool operator<=(const long long& r)  const {
        return i() <= r;
    }
    bool operator>=(const std::string& r)  const {
        return s() >= r;
    }

    bool operator>=(const double& r)  const {
        return d() >= r;
    }

    bool operator>=(const long long& r) const {
        return i() >= r;
    }
    operator std::string() const {
        return s();
    }
private:
    Variable var{};
};
struct Route {
    Route(const Value& h, const Value& p) : host(h), port(p) {}
    Route() {}
    Value host{};
    Value port{};
};
void setRoute(int shard, const std::string& host, int port);
void removeRoute(int shard);
Route getRoute(int shard);

class Caller {
public:
    Caller();
    Caller(const std::string& host, int port);
    bool use(const std::string& keyspace);
    bool setOrdered(bool ordered);
    bool setLru(std::string lru); // ON, OFF, VOLATILE
    long long getShardCount() const ;
    bool getOrdered() const ;
    bool reload();
    bool save();
    std::vector<Value> call(const std::string &method, const std::vector<Value> &args);
protected:
    mutable barch::mutex lock{};
    mutable std::vector<std::string> params BARCH_GUARDED_BY(lock){};
    mutable std::vector<Value> result BARCH_GUARDED_BY(lock){};
    mutable rpc_caller sc BARCH_GUARDED_BY(lock){};
    std::shared_ptr<function_map> barch_functions = functions_by_name();
};

class List : public Caller {
public:
    List();
    List(const std::string& host, int port);
    long long push(const std::string &key, const std::vector<std::string> &items);
    long long len(const std::string &key);
    std::string back(const std::string &key);
    std::string front(const std::string &key);
    std::vector<Value> pop(const std::string &key,long long count);
    Value brpop(const std::string &key, double timeout);
    Value blpop(const std::string &key, double timeout);
};

class KeyValue : public Caller {

public:
    KeyValue();
    KeyValue(std::string keys_space);
    KeyValue(const std::string& host, int port);
    KeyValue(const std::string& host, int port, const std::string& keys_space);
    void flush();
    long long getShards() const ;
    bool getOrdered() const ;
    /**
     * whether this key space routes keys to shards by range rather than by hash. Set
     * through the configuration space as `<name>.range_sharded`, and only honoured on a
     * space that also has ordered keys
     */
    bool getRangeSharded() const ;
    std::vector<Value> range(const std::string &start, const std::string &end, long long limit = -1);
    long long count(const std::string &start, const std::string &end);
    Value set(const std::string &key, const std::string &value);
    Value seti(long long key, long long value) ;
    Value set(const std::string &key, long long value);
    Value set(const std::string &key, double value);
    bool put(const std::string &key, const std::string& value);
    std::string get(const std::string &key) const;
    Value vget(const std::string &key) const;
    Value incr(const std::string& key, double by);
    Value incr(const std::string& key, long long by);
    Value incr(const std::string& key);
    Value decr(const std::string& key, double by);
    Value decr(const std::string& key, long long by);
    Value decr(const std::string& key);
    Value erase(const std::string &key);
    long long ttl(const std::string &key);
    bool exists(const std::string &key);
    bool expire(const std::string &key, long long sec, const std::string& flag = "");
    std::vector<Value> glob(const std::string& glob, long long max_ = 0) const;
    size_t globCount(const std::string& glob) const;
    Value lowerBound(const std::string& key) const ;

    Value min() const ;
    Value firstKey() const ;

    Value max() const ;
    Value lastKey() const ;
    Value upperBound(const std::string& key) const ;
    long long size() const ;
    bool clear();
    long long append(const std::string& key, const std::string& value);
    long long prepend(const std::string& key, const std::string& value);
    /**
     * BEGIN and COMMIT on this space: between the two, Pages walks the pages as they
     * stood at begin() while writes carry on - TODO 416
     */
    bool begin();
    bool commit();
    /** back to how the space was at begin() - TODO 417 */
    bool rollback();
};

/**
 * The has set like interface
 */
class HashSet : public Caller {
public:

    HashSet();
    HashSet(const std::string& host, int port);
    void set(const std::string &k, const std::vector<std::string>& members);
    Value get(const std::string &k, const std::string &member);
    std::vector<Value> mget(const std::string &k, const std::vector<std::string> &fields);
    std::vector<Value> getall(const std::string &k);
    std::vector<Value> expiretime(const std::string &k, const std::vector<std::string> &fields);
    Value exists(const std::string &k, const std::string &member);
    Value remove(const std::string &k, const std::vector<std::string> &member);
    Value getdel(const std::string &k, const std::vector<std::string> &member);
    std::vector<Value> ttl(const std::string &k, const std::vector<std::string> &member);
    std::vector<Value> expire(const std::string &k, const std::vector<std::string> &args, const std::vector<std::string> &fields);
    std::vector<Value> expireat(const std::string &k, long long exp, const std::string &flags, const std::vector<std::string> &fields);
    Value incrby(const std::string &k, const std::string& field, long long by);

};

/**
 * the ordered set like interface similar to Z* commands in redis or valkey
 *
 */
class OrderedSet : public Caller {
public:

    OrderedSet();
    OrderedSet(const std::string& host, int port);
    Value add(const std::string &k, const std::vector<std::string>& flags, const std::vector<std::string>& members);
    Value add(const std::string &k, const std::vector<std::string>& members) {
        return add(k, {},members);
    }

    std::vector<Value> range(const std::string &k, double start, double stop,const std::vector<std::string>& flags);
    std::vector<Value> range(const std::string &k, double start, double stop) {
        return range(k, start, stop, {});
    }
    std::vector<Value> revrange(const std::string &k, double start, double stop,const std::vector<std::string>& flags);
    std::vector<Value> revrange(const std::string &k, double start, double stop) {
        return revrange(k, start, stop, {});
    }
    Value card(const std::string &k);
    Value popmin(const std::string &k);
    Value popmax(const std::string &k);
    Value rank(const std::string &k, double lower, double upper);
    Value rank(const std::string &k, double upper) {
        return rank(k, std::numeric_limits<double>::min(), upper);
    }
    Value remove(const std::string &k, const std::vector<std::string>& members);
    Value count(const std::string &k, double min, double max) {
        return rank(k, min, max);
    }
    std::vector<Value> diff(const std::vector<std::string>& keys, const std::vector<std::string>& flags);
    std::vector<Value> diff(const std::vector<std::string>& keys) {
        return diff(keys, {});
    };
    Value diffstore(const std::string &destkey, const std::vector<std::string>& keys);
    Value incrby(const std::string &key, double val, const std::string &field);
    std::vector<Value> inter(const std::vector<std::string>& keys, const std::vector<std::string>& flags);
    std::vector<Value> inter(const std::vector<std::string>& keys) {
        return inter(keys, {});
    };
    Value interstore(const std::string &destkey, const std::vector<std::string>& keys);
    Value intercard(const std::vector<std::string>& keys);
    Value remrangebylex(const std::string &key, const std::string& lower, const std::string& upper);
};

struct pages_state;
/**
 * Every page of a key space's leaf arena, or its node arena, one at a time - for
 * backups. TODO 416. The same walk as barch.store.leaves and barch.store.nodes in
 * Luau, as a cursor rather than a callback so every binding can drive it:
 *
 *     p = barch.Pages("", False)        # "" is the default space, True for nodes
 *     while p.next():
 *         write(p.shard(), p.page(), p.data())
 *     if p.error(): ...
 *
 * Shards in order, pages in page number order within each, and each page's bytes
 * up to its write position. Inside a transaction (BEGIN) the pages are the ones as
 * they stood at BEGIN, however much has been written since, so BEGIN, walk the
 * leaves and the nodes, COMMIT is a consistent copy that doesn't stop the store.
 * A COMMIT or ROLLBACK part way through ends the walk, and error() says so.
 *
 * In Python data() is bytes. Local only: a remote space has no pages here.
 */
class Pages {
public:
    Pages(const std::string& keys_space, bool nodes);
    /** the next page; false at the end, or when error() has something to say */
    bool next();
    long long shard() const;
    long long page() const;
    std::string data() const;
    std::string error() const;
private:
    std::shared_ptr<pages_state> st;
};

/**
 * The rest of a shard's file, for a backup that has its pages from Pages - TODO 416.
 * freeList is one arena's allocator state: free list, counters, page table.
 * shardStats is the shard's counters, root and size. Inside a transaction both are as
 * they were at BEGIN. Shards are numbered from 0 to KeyValue(space).getShards() - 1;
 * "" is the default space. In Python both are bytes, empty for no such shard.
 */
std::string freeList(const std::string& keys_space, long long shard, bool nodes);
std::string shardStats(const std::string& keys_space, long long shard);

struct stream_save_state;
struct stream_load_state;
/**
 * Streaming save of a whole key space - TODO 418. The same stream as
 * barch.store.save in Luau, as a cursor:
 *
 *     s = barch.StreamSave("")          # "" is the default space
 *     while s.next():
 *         put(s.shard(), s.block(), s.data())
 *     if s.error(): ...
 *
 * Blocks of up to 64K, numbered from 0 in each shard, shards in order. What comes
 * out is the space as it stood at BEGIN, so the caller opens the transaction and ends
 * it - kv.begin(), the walk, anything else from that moment such as freeList and
 * shardStats, kv.commit(). With no transaction open, next() is false and error() says
 * so. The cursor never commits. A shard's blocks are made together, so it holds one
 * shard's stream at a time. data() is bytes in Python.
 */
class StreamSave {
public:
    explicit StreamSave(const std::string& keys_space);
    ~StreamSave();
    bool next();
    long long shard() const;
    long long block() const;
    std::string data() const;
    std::string error() const;
private:
    std::shared_ptr<stream_save_state> st;
};

/**
 * Streaming load, the other half: hand the blocks back in the order StreamSave gave
 * them, then finish(). Each shard is replaced once its last block is in, and only if
 * the blocks are a whole stream for that shard of a space with this many shards.
 * Refused inside a transaction. add() and finish() answer false with error() set;
 * shards loaded before a refused one stay loaded.
 */
class StreamLoad {
public:
    explicit StreamLoad(const std::string& keys_space);
    bool add(long long shard, long long block, const std::string& block_data);
    bool finish();
    std::string error() const;
private:
    std::shared_ptr<stream_load_state> st;
};
#endif //SWIG_API_H
