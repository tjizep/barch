//
// Created by teejip on 10/14/25.
//

#include "shard.h"
#include "replace_file.h"
#include "meta_keys.h"
#include "data_dir.h"
#include <sstream>
#include <fstream>
#include <cstdio>
#include "block_stream.h"
#include "module.h"
#include <random>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <thread>
#include <cstring>
#include <unistd.h>

#include "dictionary_compressor.h"
#include "function_api.h"
#include "tx_reads.h"
#include "rpc/server.h"
#include "keys.h"
#include "time_conversion.h"
#include "save_view_core.h"
#include "eviction_core.h"
#include "drop_core.h"
#include "art/iterator.h"
#include "plain_value.h"
#include "leaf_state.h"
#include "aof_record.h"
#include "tx_session.h"
#include "scratch_container.h"

static thread_local std::mt19937 gen{std::random_device{}()};

// set while a change log replays on this thread - TODO 483
static thread_local bool memory_limit_lifted = false;

barch::lift_memory_limit::lift_memory_limit() : was(memory_limit_lifted) {
    memory_limit_lifted = true;
}
barch::lift_memory_limit::~lift_memory_limit() {
    memory_limit_lifted = was;
}

static bool over_memory_limit() {
    // the data and the connection buffers, as redis counts them - TODO 493
    return !memory_limit_lifted && statistics::memory_for_limit() > barch::get_max_module_memory();
}

using namespace art;
#ifdef _TESTED_
uint64_t art_evict_lru(barch::shard_ptr t) {
    // made for memory, maybe inside a client's write: no transaction's key lock stops it - TODO 719
    barch::tx_locks::guard_scope unchecked(false);
    try {
        auto page = t->get_ap().get_leaves().get_lru_page();
        if (!page.second) return 0;
        auto i = page.first.begin();
        auto e = i + page.second;
        auto fc = [](art::node_ptr) -> void {
            ++statistics::keys_evicted;
        };
        while (i != e) {
            const leaf *l = (leaf *) i;
            if (l->key_len() > page.second) {
                abort_with("invalid key or key size");
            }
            if (l->deleted()) {
                i += l->next_leaf();
                continue;
            }
            t->remove(l->get_key(),fc);
            //art::erase(t, l->get_key(), fc);
            i += l->next_leaf();
        }
        ++statistics::pages_evicted;
        return page.second;
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return 0;
}
#endif

art_statistics barch::get_statistics() {

    art_statistics as{};
    as.heap_bytes_allocated = (int64_t) heap::allocated;
    as.vmm_bytes_allocated = (int64_t) heap::vmm_allocated;
    as.named_vmm_bytes_allocated = (int64_t) heap::named_vmm_allocated;
    as.leaf_nodes = (int64_t) statistics::leaf_nodes;
    as.node4_nodes = (int64_t) statistics::n4_nodes;
    as.node16_nodes = (int64_t) statistics::n16_nodes;
    as.node256_nodes = (int64_t) statistics::n256_nodes;
    as.node256_occupants = as.node256_nodes ? ((int64_t) statistics::node256_occupants / as.node256_nodes) : 0ll;
    as.node48_nodes = (int64_t) statistics::n48_nodes;
    // all_shards holds nothing while it calls back - it takes ksp().lock only to
    // copy the space map - so these counters were read while writers updated them
    // under the shard latch. A shared latch here rather than atomics on the
    // counters: they are touched on every allocation and statistics are rare, so
    // the cost belongs on this side. See TODO 204.
    // One pass, not two. all_shards holds nothing while it calls back - it takes
    // ksp().lock only to copy the space map - so these counters were read while
    // writers updated them under the shard latch. A shared latch here rather than
    // atomics on the counters: they are touched on every allocation and statistics
    // are rare, so the cost belongs on this side. Both figures come off the same
    // shard, so taking its latch twice was paying for the same walk twice.
    // See TODO 204.
    barch::all_shards( [&as](const shard_ptr &shard) {
        shared_latch release(shard->get_latch());
        const auto interior = (int64_t) shard->get_ap().get_nodes().get_allocated();
        as.bytes_allocated += (int64_t) shard->get_ap().get_leaves().get_allocated() + interior;
        as.bytes_interior += interior;
    });
    as.value_bytes_compressed = (int64_t) statistics::value_bytes_compressed;
    as.vacuums_performed = (int64_t) statistics::vacuums_performed;
    as.last_vacuum_time = (int64_t) statistics::last_vacuum_time;
    as.leaf_nodes_replaced = (int64_t) statistics::leaf_nodes_replaced;
    as.pages_evicted = (int64_t) statistics::pages_evicted;
    as.keys_evicted = (int64_t) statistics::keys_evicted;
    as.files_evicted = (int64_t) statistics::files_evicted;
    as.pages_defragged = (int64_t) statistics::pages_defragged;
    as.vmm_pages_defragged = (int64_t) statistics::vmm_pages_defragged;
    as.vmm_pages_popped = (int64_t) statistics::vmm_pages_popped;
    as.vmm_bytes_released = (int64_t) statistics::vmm_bytes_released;
    as.read_locks_active = (int64_t) statistics::read_locks_active;
    as.write_locks_active = (int64_t) statistics::write_locks_active;

    as.exceptions_raised = (int64_t) statistics::exceptions_raised;
    as.maintenance_cycles = (int64_t) statistics::maintenance_cycles;
    as.shards = (int64_t) statistics::shards;
    as.local_calls = (int64_t) statistics::local_calls;
    as.max_spin = (int64_t) statistics::max_spin;
    as.logical_allocated = (int64_t) statistics::logical_allocated();
    as.connection_buffer_bytes = (int64_t) statistics::connection_buffer_bytes;
    as.bytes_in_free_lists = (int64_t) statistics::bytes_in_free_lists;
    as.oom_avoided_inserts = (int64_t) statistics::oom_avoided_inserts;
    as.function_timeouts = (int64_t) statistics::function_timeouts;
    as.function_errors = (int64_t) statistics::function_errors;
    as.keys_found = (int64_t) statistics::keys_found;
    as.new_keys_added = (int64_t) statistics::new_keys_added;
    as.keys_replaced = (int64_t) statistics::keys_replaced;

    return as;
}



art_ops_statistics barch::get_ops_statistics() {
    art_ops_statistics os{};
    os.delete_ops = (int64_t) statistics::delete_ops;
    os.get_ops = (int64_t) statistics::get_ops;
    os.insert_ops = (int64_t) statistics::insert_ops;
    os.iter_ops = (int64_t) statistics::iter_ops;
    os.iter_range_ops = (int64_t) statistics::iter_range_ops;
    os.lb_ops = (int64_t) statistics::lb_ops;
    os.max_ops = (int64_t) statistics::max_ops;
    os.min_ops = (int64_t) statistics::min_ops;
    os.range_ops = (int64_t) statistics::range_ops;
    os.set_ops = (int64_t) statistics::set_ops;
    os.size_ops = (int64_t) statistics::size_ops;
    return os;
}
art_repl_statistics barch::get_repl_statistics(){
    art_repl_statistics rs;
    rs.bytes_recv = (int64_t) statistics::repl::bytes_recv;
    rs.bytes_sent = (int64_t) statistics::repl::bytes_sent;
    rs.insert_requests = (int64_t) statistics::repl::insert_requests;
    rs.remove_requests = (int64_t) statistics::repl::remove_requests;
    rs.find_requests = (int64_t) statistics::repl::find_requests;
    rs.barch_requests = (int64_t) statistics::repl::barch_requests;
    rs.request_errors = (int64_t) statistics::repl::request_errors;
    rs.redis_sessions = (int64_t) statistics::repl::redis_sessions;
    rs.attempted_routes = (int64_t) statistics::repl::attempted_routes;
    rs.routes_succeeded = (int64_t) statistics::repl::routes_succeeded;
    rs.instructions_failed = (int64_t) statistics::repl::instructions_failed;
    rs.out_queue_size = (int64_t) statistics::repl::out_queue_size;
    rs.routes_succeeded = (int64_t) statistics::repl::routes_succeeded;
    rs.attempted_routes = (int64_t) statistics::repl::attempted_routes;
    rs.refused_connections = (int64_t) statistics::repl::refused_connections;
    rs.accept_errors = (int64_t) statistics::repl::accept_errors;
    rs.net_errors = (int64_t) statistics::repl::net_errors;
    rs.resp_parse_errors = (int64_t) statistics::resp::parse_errors_total();
    rs.resp_err_invalid_array_size = (int64_t) statistics::resp::parse_errors[statistics::resp::err_invalid_array_size].load(std::memory_order_relaxed);
    rs.resp_err_invalid_bulk_size = (int64_t) statistics::resp::parse_errors[statistics::resp::err_invalid_bulk_size].load(std::memory_order_relaxed);
    rs.resp_err_null_bulk_string = (int64_t) statistics::resp::parse_errors[statistics::resp::err_null_bulk_string].load(std::memory_order_relaxed);
    rs.resp_err_negative_bulk_size = (int64_t) statistics::resp::parse_errors[statistics::resp::err_negative_bulk_size].load(std::memory_order_relaxed);
    rs.resp_err_item_too_long = (int64_t) statistics::resp::parse_errors[statistics::resp::err_item_too_long].load(std::memory_order_relaxed);
    rs.resp_err_missing_crlf = (int64_t) statistics::resp::parse_errors[statistics::resp::err_missing_crlf].load(std::memory_order_relaxed);
    rs.resp_err_bulk_size_mismatch = (int64_t) statistics::resp::parse_errors[statistics::resp::err_bulk_size_mismatch].load(std::memory_order_relaxed);
    rs.resp_err_invalid_state = (int64_t) statistics::resp::parse_errors[statistics::resp::err_invalid_state].load(std::memory_order_relaxed);
    return rs;
}
#include "ioutil.h"

namespace barch {
    // the wakes a transaction has raised but not yet sent. Thread local because a
    // transaction runs on the thread that is executing EXEC and nowhere else
    static thread_local unsigned defer_depth = 0;
    /*
     * A held wake's shard by weak reference - TODO 710. EXEC as a transaction writes
     * its overlay's shards, which go when it commits, before the wakes are sent. Nobody
     * waits on a shard that's gone, so its wake is dropped. `owned` is false for a shard
     * no shared_ptr holds, which is then sent to as it is.
     */
    struct held_wake {
        abstract_shard* shard;
        std::weak_ptr<abstract_shard> owner;
        bool owned;
        std::string key;
    };
    static thread_local std::vector<held_wake> held_wakes;

    bool wakes_deferred() {
        return defer_depth > 0;
    }

    void defer_wake(abstract_shard* shard, const std::string& key) {
        auto owner = shard->weak_from_this();
        /*
         * Once is enough, for the same shard - TODO 888. By address alone, an overlay
         * shard that went and a new one made at the same address shared one wake, and
         * the new one's was dropped with the old. The weak reference held here keeps
         * the old one's control block, so the two never compare equal.
         */
        for (auto& h : held_wakes) {
            if (h.shard == shard && h.key == key
                && !h.owner.owner_before(owner) && !owner.owner_before(h.owner))
                return;
        }
        const bool owned = !owner.expired();
        held_wakes.push_back({shard, std::move(owner), owned, key});
    }

    defer_wakes::defer_wakes() {
        ++defer_depth;
    }

    defer_wakes::~defer_wakes() {
        if (--defer_depth > 0) return;
        auto sending = std::move(held_wakes);
        held_wakes.clear();
        for (auto& h : sending) {
            auto held = h.owner.lock();
            if (h.owned && !held)
                continue;
            // the latch, because blocked_sessions is the shard's and every other caller
            // of call_unblock holds it - they are inside a write when they wake somebody
            std::unique_lock lock(h.shard->get_latch());
            h.shard->call_unblock(h.key);
        }
    }
}

template<typename OutStream>
static void stats_to_stream(OutStream &of, const owned_content_stats &o) {
    // what this shard holds, not what the process holds. the file used to carry the globals,
    // so restoring shard n overwrote the totals that shards 0..n-1 had already contributed.
    writep(of, (int64_t) o.n4);
    writep(of, (int64_t) o.n16);
    writep(of, (int64_t) o.n48);
    writep(of, (int64_t) o.n256);
    writep(of, (int64_t) o.occupants);
    writep(of, (int64_t) o.leaves);
    int64_t empty = 0;
    // value_bytes_compressed and oom_avoided_inserts are counted where no shard is in scope
    // and are not attributable to one, so they are no longer written or restored
    writep(of, empty);
    writep(of, empty);

    writep(of, empty);
    writep(of, empty);
    writep(of, empty);
    writep(of, empty);
    writep(of, (int64_t) o.logical);

    if (!of.good()) {
        throw std::runtime_error("art::stats_to_stream: bad output stream");
    }
}

/**
 * Read a shard's counters back and move the globals by the difference.
 *
 * The same call serves a load and a transaction rollback: on a load `o` is zero so the
 * globals gain the whole of what was saved, and on a rollback `o` holds whatever the
 * transaction did, so the globals give exactly that back.
 */
template<typename InStream>
static void stream_to_stats(InStream &in, owned_content_stats &o) {
    if (!in.good()) {
        throw std::runtime_error("art::stream_to_stats: bad output stream");
    }
    owned_content_stats loaded;
    int64_t v = 0, empty = 0;
    readp(in, v); loaded.n4 = v;
    readp(in, v); loaded.n16 = v;
    readp(in, v); loaded.n48 = v;
    readp(in, v); loaded.n256 = v;
    readp(in, v); loaded.occupants = v;
    readp(in, v); loaded.leaves = v;
    readp(in, empty);
    readp(in, empty);

    readp(in, empty);
    readp(in, empty);
    readp(in, empty);
    readp(in, empty);
    readp(in, v); loaded.logical = v;

    statistics::n4_nodes += (int64_t) loaded.n4 - (int64_t) o.n4;
    statistics::n16_nodes += (int64_t) loaded.n16 - (int64_t) o.n16;
    statistics::n48_nodes += (int64_t) loaded.n48 - (int64_t) o.n48;
    statistics::n256_nodes += (int64_t) loaded.n256 - (int64_t) o.n256;
    statistics::node256_occupants += (int64_t) loaded.occupants - (int64_t) o.occupants;
    statistics::leaf_nodes += (int64_t) loaded.leaves - (int64_t) o.leaves;
    statistics::add_logical((int64_t) loaded.logical - (int64_t) o.logical);

    o.n4 = (int64_t) loaded.n4;
    o.n16 = (int64_t) loaded.n16;
    o.n48 = (int64_t) loaded.n48;
    o.n256 = (int64_t) loaded.n256;
    o.occupants = (int64_t) loaded.occupants;
    o.leaves = (int64_t) loaded.leaves;
    o.logical = (int64_t) loaded.logical;
}


barch::hashed_key::hashed_key(const node_ptr& la) {
    if (la.logical.address() > std::numeric_limits<uint32_t>::max()) {
        throw_exception<std::runtime_error>("hashed_key: address too large/out of memory");
    }
    addr = la.logical.address();
}
art::node_ptr barch::hashed_key::node(const abstract_leaf_pair* p) const {
    return logical_address{addr, (abstract_leaf_pair*)p};
}
barch::hashed_key& barch::hashed_key::operator=(const node_ptr& nl) {
    addr = nl.logical.address();
    return *this;
}

barch::hashed_key::hashed_key(const logical_address& la) {
    if (la.address() > std::numeric_limits<uint32_t>::max()) {
        throw_exception<std::runtime_error>("hashed_key: address too large/out of memory");
    }
    addr = la.address();

}

/*
 * peek_leaf, not const_leaf: this is the probe. hk_hash and hk_eq are the only
 * callers, and they walk candidates to find one whose key matches, so every
 * candidate they reject would otherwise be stamped as recently used on the way
 * past. The key that is actually found gets stamped by the caller that asks for
 * it - from_unordered_set hands back a node_ptr and GET calls const_leaf() on
 * it. See TODO 306.
 */
const barch::leaf* barch::hashed_key::get_leaf(const query_pair& q) const {
    if (!addr) return nullptr;
    node_ptr n = logical_address{addr, q.leaves};
    return n.is_leaf ? n.peek_leaf() : nullptr;
}
value_type barch::hashed_key::get_key(const query_pair& q) const {
    // address 0 is never a live leaf: it is what a slot vacated by remove() holds.
    // those slots are guarded by has[], so this is only reached defensively - and an
    // empty key compares equal to nothing, since a filtered key always carries its
    // null terminator and so has size >= 1.
    auto l = get_leaf(q);
    return l ? l->get_key() : value_type{};
}
void barch::hashed_key::prefetch(const query_pair& q) const {
    // get_leaf only works out the address. it reads nothing at it
    if (auto l = get_leaf(q)) __builtin_prefetch(l);
}

void barch::shard::clear_hash() {
    h.clear();
}

void barch::shard::remove_leaf(const logical_address& )  {
}
bool barch::shard::remove_leaf_from_uset(value_type key) {
    auto i = h.find(key_query{key});
    if (i != h.end()) {
        node_ptr old{logical_address(i->addr,this)};
        h.erase(i);
        if (old.cl()->is_hashed()) {
            old.free_from_storage();
        }
        return true;
    }
    return false;
}

art::node_ptr barch::shard::from_unordered_set(value_type key) const {
    return from_unordered_set(key, hash_key_bytes(key));
}
art::node_ptr barch::shard::from_unordered_set(value_type key, size_t kh) const {
    auto i = h.find(key_query{key, kh});
    if (i != h.end()) {

        inc_keys_found();
        return i->node(this);
    }
    return nullptr;
}
node_ptr barch::shard::first(size_t start_page) const {
    auto &lc = get_leaves();
    auto fp = start_page;

    node_ptr the_first = nullptr;
    if (fp){
        while (the_first.null()) {
            auto p = lc.get_page_ptr(fp);
            page_iterator_ptr(p.first, p.second, [fp, &the_first, this](const leaf *l, uint32_t pos) {
                if (l->is_tomb()) {
                }else {
                    logical_address ap{fp, pos, this};
                    the_first = ap;
                }
                return true;
            });
            fp = lc.next_page(fp);
        }

    }
    return the_first;
}
node_ptr barch::shard::first() const {
    auto &lc = get_leaves();
    return first(lc.first_page());
}; // can return nullptr
size_t barch::shard::next_page(size_t page ) const {
    auto &lc = get_leaves();
    return lc.next_page(page);
}
size_t barch::shard::page(size_t page, heap::vector<uint8_t>& buffer) const{
    auto &lc = get_leaves();
    if (page) {
        if (!lc.is_page_allocated(page)) {
            return 0;
        }
        auto p = lc.get_page_ptr(page);
        // append to the buffer
        buffer.insert(buffer.end(), p.first, p.first + p.second);
        return p.second;
    }
    return 0;
}; // can return nullptr

bool barch::shard::remove_from_unordered_set(value_type key) {
    return h.erase(key_query{key}) > 0;
}

void barch::shard::hash_add_leaf(const node_ptr& leaf) {
    if (leaf.null() || !leaf.is_leaf) return;
    hashed_key want{leaf};
    // peek: indexing a key is not a read of it. const_leaf stamped the LRU bit, so
    // every key SET wrote looked read, and the clock's first pass took nothing -
    // TODO 456, against what node_impl.cpp says of a new key (TODO 307)
    auto i = h.find(key_query{leaf.peek_leaf()->get_key()});
    if (i != h.end()) {
        if (i->addr == want.addr) return;
        h.erase(i);
    }
    h.insert_unique(want);
}

void barch::shard::hash_unindex(value_type key) {
    h.erase(key_query{key});
}

void barch::shard::rebuild_hybrid_index() {
    h.clear();
    if (!hybrid_active()) return;
    if (size.load(std::memory_order_relaxed) == 0) return;
    auto &lc = get_leaves();
    lc.iterate_pages([this](size_t s, size_t page, auto& data) {
        if (s == 0) return;
        page_iterator(data, s, [page, this](const leaf *l, uint32_t pos) {
            if (l->is_hashed() || l->deleted()) return true;
            logical_address lad{page, pos, this};
            h.insert_unique(lad);
            return true;
        });
    });
}

/*
 * Carry the eviction policy down to the alloc pair, which is what make_leaf and
 * the two l() accessors read to decide whether to stamp the leaf LRU bit. These
 * were never assigned - the shard had its own pair of flags and nothing joined
 * them up - so no leaf ever carried the bit and run_sweep_lru_keys evicted
 * everything it walked instead of giving a touched key its second chance.
 * See TODO 305.
 *
 * Both flags turn the read path into a writer. Not because of the modify<> that
 * l() switches to - read<> and modify<> both resolve through
 * arena::get_page_data with modify passed as true and the arena ignores the
 * argument, so that part costs nothing - but because of set_leaf_lru itself,
 * which stores to the leaf's flags byte on every read. That is the price of a
 * real LRU and it is only paid when a policy asks for one.
 *
 * Two consequences, neither of them paid for yet. Under a CoW page the store is
 * a first touch, so a plain GET inside a transaction can now copy a page that
 * used to be read only. And GET holds a shared lock, so two threads reading the
 * same key both do `flags |= leaf_lru_flag` on the same byte with no
 * synchronisation - they write the same value, which is why nothing has ever
 * gone wrong, but it is a data race and TSan will say so. See TODO 305.
 */
void barch::shard::apply_lru_options() {
    auto &ap = get_ap();
    /*
     * Compression uses the same bits. A space with compression on and eviction
     * off still wants the clock running - it just compresses what it finds cold
     * instead of dropping it - so the stamping is on for either reason. See
     * TODO 300 and run_compress_cold_keys.
     */
    // volatile-lru stamps too. It read only the second flag below, which nothing
    // reads, so no key with an expiry was ever stamped and the sweep took them
    // all on its first look - TODO 893
    // and the LFU policies, which run on the same clock - TODO 456
    ap.opt_all_keys_lru = abstract_shard::opt_evict_all_keys_lru.load(std::memory_order_relaxed)
                       || abstract_shard::opt_evict_volatile_keys_lru.load(std::memory_order_relaxed)
                       || abstract_shard::opt_evict_all_keys_lfu.load(std::memory_order_relaxed)
                       || abstract_shard::opt_evict_volatile_keys_lfu.load(std::memory_order_relaxed)
                       || compresses_cold_keys();
    ap.opt_volatile_keys_lru = abstract_shard::opt_evict_volatile_keys_lru.load(std::memory_order_relaxed);
}

void barch::shard::apply_hybrid_keys() {
    if (hybrid_active())
        rebuild_hybrid_index();
    else if (opt_ordered_keys)
        h.clear();
}


bool barch::shard::publish(std::string , int ) {

    return true;
}
bool barch::shard::pull(std::string host, int port) {
    /*
     * Register this shard's pull source, which is a route.
     *
     * This threw "implement this" and had done for as long as `test/pulltest.py`
     * and `test/pulldebug.py` have been failing - neither is registered with
     * ctest, so nothing said so. The mechanism it wanted already exists and is
     * already used by this class: the route table is what fetches a missing key
     * from another barch on demand, it is what `ADDROUTE` sets one shard at a
     * time, and it is what this shard's own constructor clears. `PULL host port`
     * is that said once for every shard rather than five hundred times by hand,
     * which is exactly what routetest.py does in a loop.
     *
     * The return follows what the declaration in abstract_shard.h asks for -
     * true when this is a source the shard did not already have.
     */
    auto had = barch::repl::get_route(shard_number);
    barch::repl::set_route(shard_number, {host, port});
    return !(had.ip == host && had.port == port);
}
void barch::shard::read_extra(std::istream &in) {
    uint32_t extra = 0;
    readp(in, extra);
    saved_space_routing = 0;
    if (extra > 0) {
        uint8_t ordered = 0;
        readp(in, ordered );
        opt_ordered_keys = ordered != 0;
        --extra;
    }
    if (extra > 0) {
        uint8_t hybrid = 0;
        readp(in, hybrid);
        opt_hybrid_keys = hybrid != 0;
        --extra;
    }
    if (extra > 0) {
        // how many shards the space had when this was written, so a load with a
        // different count can be refused instead of half working - TODO 314
        uint64_t shards = 0;
        readp(in, shards);
        saved_space_shards = shards;
        --extra;
    }
    /*
     * The dictionary this file's compressed values need - TODO 518. Written as
     * four one byte fields rather than one of four bytes, because an older
     * binary skips a field it doesn't know by reading one byte, and would read
     * the rest of a wider one as whatever came next.
     */
    uint32_t needs_dict = 0;
    if (extra >= 4) {
        uint32_t id = 0;
        for (int i = 0; i < 4; ++i) {
            uint8_t b = 0;
            readp(in, b);
            id |= (uint32_t) b << (8 * i);
        }
        extra -= 4;
        needs_dict = id;        // checked below, once any the file carries are in
    }
    /*
     * Which change log this file was saved against, and how far into it - TODO
     * 520. Eight byte fields, one byte at a time, for the reason above.
     */
    file_stamped = false;
    if (extra >= 16) {
        uint64_t id = 0, mark = 0;
        for (int i = 0; i < 8; ++i) {
            uint8_t b = 0;
            readp(in, b);
            id |= (uint64_t) b << (8 * i);
        }
        for (int i = 0; i < 8; ++i) {
            uint8_t b = 0;
            readp(in, b);
            mark |= (uint64_t) b << (8 * i);
        }
        extra -= 16;
        file_log_id = id;
        file_log_mark = mark;
        file_stamped = true;
    }
    // the dictionaries the space had when this was written - TODO 534
    const auto get32 = [&]() {
        uint32_t v = 0;
        for (int i = 0; i < 4; ++i) {
            uint8_t b = 0;
            readp(in, b);
            v |= (uint32_t) b << (8 * i);
        }
        extra -= 4;
        return v;
    };
    bool dicts_whole = true;
    if (extra >= 4) {
        uint32_t count = get32();
        for (; count > 0 && extra >= 4; --count) {
            const uint32_t len = get32();
            if (len > extra)
                break;          // damaged: what's left is skipped below
            dictionary_compressor::buffer_type d(len);
            in.read((char*) d.data(), (std::streamsize) len);
            extra -= len;
            if (in)
                dictionary::carried(space_name(), d);
        }
        dicts_whole = count == 0;   // left early: damaged, or cut short
    }
    dictionary::require(space_name(), needs_dict);
    /*
     * How the space routed - TODO 570. After the dictionaries, so only once they
     * read whole: after a damaged one the next byte is anybody's. Anything but
     * hash or range is a field this binary doesn't know, and says nothing.
     */
    if (dicts_whole && extra > 0) {
        uint8_t routing = 0;
        readp(in, routing);
        --extra;
        if (routing == aof::routing_hash || routing == aof::routing_range)
            saved_space_routing = routing;
    }
    /*
     * Fields from a newer version, skipped so an older binary can still read a
     * newer file. `--extra` matters: without it this spins forever on the first
     * field it does not know, which nothing had hit only because nothing had
     * ever written a third one. See TODO 314.
     */
    while (extra > 0) {
        uint8_t x;
        readp(in, x); // bytes from some future version
        --extra;
    }
}
/*
 * TODO 522. Renamed rather than deleted: its records may be the only copy of
 * writes that were never saved, and someone may want them. The directory is
 * synced before the save goes on, so the file can't come back after a crash
 * while the save's files stay. Once for the space, whichever shard gets here
 * first; the rest find the path empty.
 */
void barch::shard::set_orphan_log_aside() const {
    barch::lock_guard lock(orphan_log->mut);
    if (orphan_log->path.empty())
        return;
    const std::string from = orphan_log->path;
    orphan_log->path.clear();
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    const std::string to = from + ".stale-" + std::to_string(ms);
    if (barch::replace_file(from.c_str(), to.c_str()) != 0) {
        if (errno == ENOENT)
            return;                 // gone already
        barch::err({"could not move the unused change log", from, "aside -", std::strerror(errno),
                    "- if this space's log is turned on again, its older records will be"
                    " replayed over what is being saved now"});
        return;
    }
    arena::sync_dir_of(to);
    barch::err({"moved the unused change log", from, "to", to, "before the first save of",
                space_name(), "without it. Its records are older than that save"});
}

void barch::shard::write_extra(std::ostream &of) const {
    // 23 fields: three, the dictionary id as four bytes, and the change log's
    // id and mark as eight each. Then the space's dictionaries - TODO 534: a
    // count, and each one's length and bytes, all one byte fields. Then one for
    // how the space routes - TODO 570. An older binary skips what it doesn't
    // know, which is what the loop at the end of read_extra is for - and which
    // only works since the `--extra` it was missing went in. See TODO 314,
    // TODO 518 and TODO 520.
    const auto dicts = dictionary::to_carry(space_name());
    uint64_t fields = 23 + 4 + 1;
    for (const auto& d : *dicts)
        fields += 4 + d.second.size();
    uint32_t extra = (uint32_t) fields;

    writep(of, extra);
    uint8_t ordered = opt_ordered_keys ? 1 : 0;
    writep(of, ordered);
    uint8_t hybrid = opt_hybrid_keys ? 1 : 0;
    writep(of, hybrid);
    uint64_t shards = space_shards.load(std::memory_order_relaxed);
    writep(of, shards);
    const uint32_t dict = dictionary::stamp(space_name());
    for (int i = 0; i < 4; ++i) {
        const uint8_t b = (uint8_t) (dict >> (8 * i));
        writep(of, b);
    }
    /*
     * The change log's id and mark - TODO 520. Every caller writes this while
     * it holds this shard's latch and takes the contents it's describing, so
     * every record for this shard up to the mark is in what gets written and
     * none after it is: records are appended under the same latch.
     */
    // a save with no log, and a log file its records would be replayed from
    // over this one: that file goes first - TODO 522
    if (!change_log && orphan_log)
        set_orphan_log_aside();
    const uint64_t log_id = change_log ? change_log->id() : 0;
    const uint64_t log_mark = change_log ? change_log->mark() : 0;
    for (int i = 0; i < 8; ++i) {
        const uint8_t b = (uint8_t) (log_id >> (8 * i));
        writep(of, b);
    }
    for (int i = 0; i < 8; ++i) {
        const uint8_t b = (uint8_t) (log_mark >> (8 * i));
        writep(of, b);
    }
    /*
     * Every dictionary the space has, so this file brings what its values need
     * whatever other files it ends up beside - TODO 534. A RETRIEVE that installed
     * only some shards, or a crash between two installs, leaves files from two
     * sources, and the `dict` key is on just one of them.
     */
    const auto put32 = [&](uint32_t v) {
        for (int i = 0; i < 4; ++i) {
            const uint8_t b = (uint8_t) (v >> (8 * i));
            writep(of, b);
        }
    };
    put32((uint32_t) dicts->size());
    for (const auto& d : *dicts) {
        put32((uint32_t) d.second.size());
        of.write((const char*) d.second.data(), (std::streamsize) d.second.size());
    }
    // last, so an older binary reads everything before it as it always did
    const uint8_t routing = space_routing.load(std::memory_order_relaxed);
    writep(of, routing);
}


/*
 * The two files are one save - TODO 464. The root in the leaves file is an
 * address in the nodes file, so a leaves file from one save beside a nodes file
 * from another loads as a tree that points at the wrong pages. Both wals are
 * written and synced before either is renamed, so a failure before the renames
 * leaves the last pair alone. The directory is synced after each step, so a power
 * cut can only stop the save between the two renames in the one way
 * `recover_pair` finishes.
 */
bool barch::shard::write_pair(const std::function<bool()>& leaves_wal,
                              const std::function<bool()>& nodes_wal) const {
    const std::string leaves_file = get_leaves().file_name(EXT);
    const std::string nodes_file = get_nodes().file_name(EXT);
    const auto drop_wals = [&]() {
        std::remove((leaves_file + ".wal").c_str());
        std::remove((nodes_file + ".wal").c_str());
    };
    // one this process or an earlier one didn't finish
    arena::recover_pair(leaves_file, nodes_file);
    if (!leaves_wal()) {
        drop_wals();
        return false;
    }
    if (!arena::sync_dir_of(leaves_file)
        || !nodes_wal()
        || !arena::sync_dir_of(nodes_file)
        || !arena::commit_wal(leaves_file)) {
        drop_wals();
        return false;
    }
    if (!arena::sync_dir_of(leaves_file)
        || !arena::commit_wal(nodes_file)
        || !arena::sync_dir_of(nodes_file)) {
        // leaves is in place and the nodes wal is whole: the next save or
        // load finishes it. Not a success, so no checkpoint covers it
        return false;
    }
    return true;
}

/*
 * The write-ahead rule - TODO 523. Every record up to the mark this save's
 * contents were taken at has to be on disk before the files are: under a weak
 * durability the log's tail can be lost to a power cut while the synced files
 * stay, and a file holding one side of a RENAME between shards, with the other
 * side's record gone, has lost the key. A sync that fails fails the save.
 *
 * Every save calls it after its contents are taken, or while it holds the
 * latch that keeps this shard's writes out, so what it syncs covers them. And
 * never under save_load_mutex: a replay holds the log's mutex while it clears
 * and writes shards, which takes that mutex, so taking the log's inside it is
 * the other order. TSan reported exactly that.
 */
bool barch::shard::sync_log_first() const {
    if (!change_log)
        return true;
    try {
        change_log->sync_pending();
        return true;
    } catch (const std::exception& e) {
        err({"not saving shard", get_shard_number(), "of", get_leaves().get_name(),
             "- its change log could not be synced first:", e.what()});
        return false;
    }
}

bool barch::shard::refuse_save_after_failed_load() const {
    if (!load_failed.load(std::memory_order_acquire))
        return false;
    if (!said_load_failed.exchange(true, std::memory_order_relaxed))
        err({"not saving shard", get_shard_number(), "of", get_leaves().get_name(),
             "- its last load failed, or another shard's in this space did, so its"
             " files may hold data this shard doesn't."
             " Writes to it stay in the change log. Fix what stopped the load and"
             " LOAD, or move", get_leaves().file_name(EXT), "and",
             get_nodes().file_name(EXT), "aside and LOAD to start it empty - TODO 501"});
    return true;
}

bool barch::shard::_save(bool stats) const {
    auto *t = this;
    if (refuse_save_after_failed_load())
        return false;
    /*
     * Nothing allocated: nothing to write, and the files on disk are left alone.
     * A flushed shard isn't this - it allocates again straight after the clear,
     * so its save writes an empty pair. Only a shard that has loaded and written
     * nothing since it was made gets here, and if it has files beside it its load
     * failed, so they're kept rather than deleted - TODO 477.
     *
     * The caller holds the latch, so this shard's appends are out and the mark
     * read here is one its files can be said to hold - TODO 740. Read before
     * write_extra reads it again, so it's never past what the file says.
     */
    auto note_saved_mark = [&](uint64_t m) {
        uint64_t was = log_saved_through.load(std::memory_order_relaxed);
        while (m > was && !log_saved_through.compare_exchange_weak(was, m, std::memory_order_relaxed)) {
        }
        files_log_mark.store(m, std::memory_order_relaxed);
    };
    const uint64_t mark_now = change_log ? change_log->mark() : 0;
    if ((nodes.get_main().get_bytes_allocated() + leaves.get_main().get_bytes_allocated()) == 0
        && !cleared_unsaved.load(std::memory_order_relaxed)) {
        note_saved_mark(mark_now);
        return true;
    }
    bool saved = false;
    node_ptr troot;
    size_t tsize;
    auto save_stats_and_root = [&](std::ostream &of) {
        if (!saved) {
            abort_with("synch error");
        }
        write_shard_meta(of, stats, troot, tsize);
    };


    /*
     * In a transaction, the space as it was at BEGIN - TODO 678. The live root and
     * arenas don't make a pair a load takes while the transaction's pages are copied
     * on write: a restart came back with invalid pages and lost what was saved before
     * BEGIN. A restart now comes back as at BEGIN, as a page walk in a transaction
     * reads it, and the transaction's writes are gone as if it had rolled back.
     */
    if (transacted && begin_leaves && begin_nodes) {
        const bool ok = write_pair(
            [&]() {
                return begin_leaves->write_wal(get_leaves().file_name(EXT), [&](std::ostream& of) {
                    of.write(begin_leaves_state.data(), (std::streamsize) begin_leaves_state.size());
                });
            },
            [&]() {
                return begin_nodes->write_wal(get_nodes().file_name(EXT), [&](std::ostream& of) {
                    of.write(begin_nodes_state.data(), (std::streamsize) begin_nodes_state.size());
                });
            });
        // BEGIN's mark, not the one now: what was written since isn't in these
        if (ok)
            note_saved_mark(begin_log_mark);
        return ok;
    }
    //transaction tx(this); // stabilize main while saving
    //arena::hash_arena leaves{get_leaves().get_name()};
    //arena::hash_arena nodes{get_nodes().get_name()};
    {
        tsize = t->size.load(std::memory_order_relaxed);
        troot = t->root;
        saved = true;
        //leaves.borrow(get_leaves().get_main());
        //nodes.borrow(get_nodes().get_main());
        if (!write_pair([&]() { return get_leaves().write_wal_extra(EXT, save_stats_and_root); },
                        [&]() { return get_nodes().write_wal_extra(EXT, [&](std::ostream &) {}); })) {
            return false;
        }
    }
    cleared_unsaved.store(false, std::memory_order_relaxed);
    note_saved_mark(mark_now);
    return true;
}
/**
 * The snapshots beside the mapped arenas - TODO 262.
 *
 * The same extra blocks `_save` writes into the shard file, so a snapshot restores
 * exactly what a load would have; only the page data is left out, being in the
 * mapping already. Written under the same lock a save takes, and only at shutdown,
 * because that is the only moment nothing will write again.
 */
bool barch::shard::save_snapshot() {
    auto *t = this;
    if ((nodes.get_main().get_bytes_allocated() + leaves.get_main().get_bytes_allocated()) == 0)
        return !cleared_unsaved.load(std::memory_order_relaxed);
    // the latch, then the mutex: the one order every path takes them in - see
    // save_load_mutex in shard.h
    shared_latch release(this->latch);
    // the same rule as a save's, and before the mutex - TODO 523
    if (!sync_log_first())
        return false;
    std::unique_lock guard(save_load_mutex);
    // a snapshot is mapped back in place of the files next time - TODO 501
    if (refuse_save_after_failed_load())
        return false;
    node_ptr troot = t->root;
    size_t tsize = t->size.load(std::memory_order_relaxed);
    auto save_stats_and_root = [&](std::ostream &of) {
        write_shard_meta(of, false, troot, tsize);
    };
    /*
     * Only when both arenas are mapped - TODO 510. With `arena_map` picking one,
     * the other came from the shard file, which is only the same state as the
     * mapping if the last save worked and nothing (defrag included) touched
     * the shard since. Nothing here can tell that, so both load from the files.
     */
    if (!get_leaves().is_file_backed() || !get_nodes().is_file_backed())
        return false;
    /*
     * One token in both, so a load can tell the two apart from a pair.
     * Nodes only after leaves worked: one without the other is refused anyway.
     */
    uint64_t pair = 0;
    while (pair == 0)
        pair = std::random_device{}() * 0x100000000ull + std::random_device{}();
    if (!get_leaves().snapshot_extra(save_stats_and_root, pair))
        return false;
    return get_nodes().snapshot_extra([](std::ostream &) {}, pair);
}

/*
 * A save that doesn't hold the latch while it writes - TODO 465. The latch is
 * held to freeze and again to merge; see abstract_shard.h. Inside a transaction
 * the arenas' CoW maps are the transaction's, so it saves the old way.
 */
bool barch::shard::save(bool stats) {
    /*
     * Not alone after a write that changed another shard too - TODO 519. Asked
     * under this shard's latch, which that write held while it counted, so it
     * either shows here or hasn't touched this shard yet. The space's next save
     * is a whole one, and this shard stays due until then.
     */
    const auto crossed = [this]() { return cross_shard && cross_shard->unsaved(); };
    for (;;) {
        save_freeze r;
        {
            unique_latch hold(this->latch);
            if (crossed())
                return false;
            r = freeze_for_save_holding_lock(stats);
        }
        if (r == save_freeze::frozen)
            return write_frozen();
        if (r == save_freeze::direct) {
            shared_latch hold(this->latch);
            if (crossed())
                return false;
            return save(stats, false);
        }
        wait_for_frozen_save();
    }
}

barch::abstract_shard::save_freeze barch::shard::freeze_for_save_holding_lock(bool stats) {
    // the rules are in save_view_core.h - TODO 939
    switch (save_view_core::on_freeze(saving_view != nullptr, transacted)) {
        case save_view_core::freeze::busy:
            return save_freeze::busy;
        case save_view_core::freeze::direct:
            return save_freeze::direct;
        case save_view_core::freeze::frozen:
            break;
    }
    auto v = std::make_shared<save_view>();
    v->mods = get_modifications();
    // under the write latch, so no append for this shard is half done - TODO 484
    v->log_mark = change_log ? change_log->mark() : 0;
    v->frozen_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::high_resolution_clock::now().time_since_epoch()).count();
    // the same test _save makes before it writes anything (TODO 1232)
    v->empty = (nodes.get_main().get_bytes_allocated() + leaves.get_main().get_bytes_allocated()) == 0
               && !cleared_unsaved.load(std::memory_order_relaxed);
    if (!v->empty) {
        // what state_writer would write, as it is now rather than when the
        // file gets to it
        std::ostringstream ls, ns;
        get_leaves().write_state(ls);
        write_shard_meta(ls, stats, root, size.load(std::memory_order_relaxed));
        get_nodes().write_state(ns);
        v->leaves_state = ls.str();
        v->nodes_state = ns.str();
        get_leaves().begin();
        get_nodes().begin();
        v->leaves = std::make_unique<arena::hash_arena>(get_leaves().get_name());
        v->leaves->borrow(get_leaves().get_main());
        v->nodes = std::make_unique<arena::hash_arena>(get_nodes().get_name());
        v->nodes->borrow(get_nodes().get_main());
    }
    saving_view = std::move(v);
    save_view_up.store(true);
    return save_freeze::frozen;
}

void barch::shard::end_save_view_holding_lock(bool commit) {
    if (!saving_view)
        return;
    const bool had_pages = !saving_view->empty;
    // the views go first: a commit can move the pages they point at
    saving_view.reset();
    if (had_pages && commit) {
        get_leaves().commit();
        get_nodes().commit();
    }
    {
        std::lock_guard l(save_view_mut);
        save_view_up.store(false);
    }
    save_view_cv.notify_all();
}

bool barch::shard::write_frozen() {
    std::shared_ptr<save_view> v;
    uint64_t generation;
    {
        shared_latch hold(this->latch);
        v = saving_view;
        generation = save_view_generation;
        // one writer per view, which ends it - TODO 939
        const bool claimed = v && v->claimed.exchange(true);
        if (!save_view_core::may_take(v != nullptr, claimed))
            v.reset();
    }
    if (after_save_take_for_test)
        after_save_take_for_test();
    if (!v)
        return false;
    /*
     * This call claimed the view, so it must always end it even if write_pair()
     * throws - TODO 1212 (matches send_frozen() / TODO 953). Declared before
     * save_load_mutex so the mutex unwinds before ~ends_view takes this->latch.
     */
    const int64_t frozen_ns = v->frozen_ns;
    const uint64_t frozen_mods = v->mods;
    const uint64_t log_mark = v->log_mark;
    struct ends_view {
        shard* s;
        std::shared_ptr<save_view>& held;
        ~ends_view() {
            auto* claimed = held.get();
            // drop borrowed arena views before commit() may move pages
            held.reset();
            unique_latch hold(s->latch);
            if (save_view_core::ends_view(s->saving_view.get(), claimed))
                s->end_save_view_holding_lock(true);
        }
    } ends{this, v};
    // Not into a data directory another process holds - TODO 571, 1212.
    if (std::string why; !barch::data_dir_held(why)) {
        static std::atomic<bool> said{false};
        if (!said.exchange(true))
            barch::err({"not saving anything:", why});
        return false;
    }
    // test knob, TODO 644: hold the view, latch let go, before writing from it
    static const long hold_ms = [] {
        const char* e = std::getenv("BARCH_TEST_SAVE_WRITE_DELAY_MS");
        return e ? std::atol(e) : 0L;
    }();
    if (hold_ms > 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(hold_ms));
    bool success = false;
    auto st = std::chrono::high_resolution_clock::now();
    // after the freeze took the contents, before the mutex - TODO 523. When it
    // fails nothing is written, and the view is let go below all the same
    const bool log_first = sync_log_first();
    {
        // against a load or a clear, which take this before the latch. With it
        // held, the generation can't move and the frozen pages stay mapped
        std::unique_lock guard(save_load_mutex);
        // under the mutex a load takes, so a load can't fail between the test
        // and the write. Refused here rather than at the freeze: a whole space
        // freeze expects every shard to freeze - TODO 501
        if (save_view_core::may_write(generation, save_view_generation, log_first,
                                      refuse_save_after_failed_load())) {
            struct clear_saving {
                bool& flag;
                explicit clear_saving(bool& f) : flag(f) { flag = true; }
                ~clear_saving() { flag = false; }
            } mark_saving(saving);
            success = v->empty || write_pair(
                [&]() {
                    return v->leaves->write_wal(get_leaves().file_name(EXT), [&](std::ostream& of) {
                        of.write(v->leaves_state.data(), (std::streamsize) v->leaves_state.size());
                    });
                },
                [&]() {
                    return v->nodes->write_wal(get_nodes().file_name(EXT), [&](std::ostream& of) {
                        of.write(v->nodes_state.data(), (std::streamsize) v->nodes_state.size());
                    });
                });
        }
    }
    if (!success)
        return false;
    cleared_unsaved.store(false, std::memory_order_relaxed);
    // the files are on disk now, so they can be said to hold it - TODO 484.
    // Never backwards: a LOAD's checkpoint may already have passed it
    if (log_mark > log_saved_through.load(std::memory_order_relaxed))
        log_saved_through.store(log_mark, std::memory_order_relaxed);
    files_log_mark.store(log_mark, std::memory_order_relaxed);

    auto current = std::chrono::high_resolution_clock::now();
    const auto d = std::chrono::duration_cast<std::chrono::milliseconds>(current - st);
    const auto dm = std::chrono::duration_cast<std::chrono::microseconds>(current - st);
    if (log_saving_messages == 1)
        log({"saved barch db:", this->size.load(std::memory_order_relaxed), "keys written in", d.count(), "millis or", (float) dm.count() / 1000000,
            "seconds"});
    // counted from the freeze: what was written while the files were, isn't in them
    start_save_ns.store(frozen_ns, std::memory_order_relaxed);
    mods.store(frozen_mods, std::memory_order_relaxed);
    return true;
}

bool barch::shard::frozen_for_save() const {
    return saving_view != nullptr;
}

void barch::shard::wait_for_frozen_save() {
    std::unique_lock l(save_view_mut);
    save_view_cv.wait_for(l, std::chrono::milliseconds(50), [&]() { return !save_view_up.load(); });
}

/*
 * RETRIEVE - TODO 480. A shard's two files travel as chunks of [u32 length]
 * [bytes], each file ended by a zero length, and then one byte that says whether
 * the sender got both out whole. Native byte order, like the rest of this
 * protocol. The bytes are exactly the shard files a save would write, so the
 * receiving side stores them and loads them through the same code as its own.
 */
namespace {
    constexpr uint32_t largest_chunk = 64u << 20;

    bool send_chunked(std::ostream& out, const std::function<bool(std::ostream&)>& write) {
        barch::block_out blocks([&](const char* data, size_t len, uint64_t) {
            const uint32_t n = (uint32_t) len;
            out.write((const char*) &n, sizeof(n));
            out.write(data, (std::streamsize) len);
            return (bool) out;
        });
        std::ostream os(&blocks);
        bool ok = write(os);
        os.flush();
        ok = ok && (bool) os;
        // the end of the file, whatever happened, so the other side stays in step
        const uint32_t end = 0;
        out.write((const char*) &end, sizeof(end));
        return ok && (bool) out;
    }

    /** into `path`, which isn't made at all when the file was empty */
    bool receive_chunked(std::istream& in, const std::string& path, bool& any, std::string& err) {
        any = false;
        std::remove(path.c_str());
        std::ofstream f;
        std::vector<char> buf;
        for (;;) {
            uint32_t n = 0;
            in.read((char*) &n, sizeof(n));
            if (!in) {
                err = "the stream ended early";
                return false;
            }
            if (n == 0)
                break;
            if (n > largest_chunk) {
                err = "a chunk of " + std::to_string(n) + " bytes, which no sender makes";
                return false;
            }
            buf.resize(n);
            in.read(buf.data(), n);
            if (!in) {
                err = "the stream ended early";
                return false;
            }
            if (!any) {
                f.open(path, std::ios::out | std::ios::binary | std::ios::trunc);
                any = true;
            }
            f.write(buf.data(), n);
            if (!f) {
                err = "could not write " + path;
                return false;
            }
        }
        if (any) {
            f.close();
            if (!f || !arena::sync_file(path)) {
                err = "could not write " + path;
                return false;
            }
        }
        return true;
    }
}

bool barch::shard::send_frozen(std::ostream* out) {
    std::shared_ptr<save_view> v;
    uint64_t generation;
    {
        shared_latch hold(this->latch);
        v = saving_view;
        generation = save_view_generation;
        // one writer per view, which ends it - TODO 939
        const bool claimed = v && v->claimed.exchange(true);
        if (!save_view_core::may_take(v != nullptr, claimed))
            v.reset();
    }
    if (after_save_take_for_test)
        after_save_take_for_test();
    if (!v)
        return false;
    /*
     * This call claimed the view, so it ends it, also when the stream throws.
     * Nothing else may: send_frozen(nullptr) finds it claimed and leaves it, and a
     * view left up holds every later save, shutdown's too - TODO 953.
     */
    struct ends_view {
        shard* s;
        save_view* claimed;
        ~ends_view() {
            unique_latch hold(s->latch);
            if (save_view_core::ends_view(s->saving_view.get(), claimed))
                s->end_save_view_holding_lock(true);
        }
    } ends{this, v.get()};
    bool ok = false;
    if (out) {
        // against a load or a clear, as in write_frozen
        std::unique_lock guard(save_load_mutex);
        const bool same = save_view_core::may_write(generation, save_view_generation, true, false);
        const auto leaves_state = [&](std::ostream& of) {
            of.write(v->leaves_state.data(), (std::streamsize) v->leaves_state.size());
        };
        const auto nodes_state = [&](std::ostream& of) {
            of.write(v->nodes_state.data(), (std::streamsize) v->nodes_state.size());
        };
        const bool l = send_chunked(*out, [&](std::ostream& os) {
            return same && (v->empty || v->leaves->send(os, leaves_state));
        });
        const bool n = send_chunked(*out, [&](std::ostream& os) {
            return same && (v->empty || v->nodes->send(os, nodes_state));
        });
        ok = same && l && n;
        const uint8_t whole = ok ? 1 : 0;
        out->write((const char*) &whole, 1);
        out->flush();
        ok = ok && (bool) *out;
    }
    return ok;
}

bool barch::abstract_shard::skip_files(std::istream& in, std::string& err) {
    std::vector<char> buf;
    for (int file = 0; file < 2; ++file) {
        for (;;) {
            uint32_t n = 0;
            in.read((char*) &n, sizeof(n));
            if (!in) {
                err = "the stream ended early";
                return false;
            }
            if (n == 0)
                break;
            if (n > largest_chunk) {
                err = "a chunk of " + std::to_string(n) + " bytes, which no sender makes";
                return false;
            }
            buf.resize(n);
            in.read(buf.data(), n);
            if (!in) {
                err = "the stream ended early";
                return false;
            }
        }
    }
    uint8_t whole = 0;
    in.read((char*) &whole, 1);
    if (!in || whole != 1) {
        err = "the sender couldn't send a shard whole";
        return false;
    }
    return true;
}

bool barch::shard::receive_files(std::istream& in, std::string& err) {
    const std::string leaves_in = get_leaves().file_name(EXT) + ".retrieve";
    const std::string nodes_in = get_nodes().file_name(EXT) + ".retrieve";
    bool leaves_any = false, nodes_any = false;
    if (!receive_chunked(in, leaves_in, leaves_any, err)
        || !receive_chunked(in, nodes_in, nodes_any, err)) {
        drop_received();
        return false;
    }
    uint8_t whole = 0;
    in.read((char*) &whole, 1);
    if (!in || whole != 1) {
        err = "the sender couldn't send shard " + std::to_string(get_shard_number()) + " whole";
        drop_received();
        return false;
    }
    if (leaves_any != nodes_any) {
        err = "shard " + std::to_string(get_shard_number()) + " came with one file and not the other";
        drop_received();
        return false;
    }
    return true;
}

bool barch::shard::install_received_holding_lock(std::string& err) {
    std::unique_lock guard(save_load_mutex);
    const std::string leaves_file = get_leaves().file_name(EXT);
    const std::string nodes_file = get_nodes().file_name(EXT);
    const std::string leaves_in = leaves_file + ".retrieve", nodes_in = nodes_file + ".retrieve";
    const auto on_disk = [](const std::string& f) { return ::access(f.c_str(), F_OK) == 0; };
    arena::recover_pair(leaves_file, nodes_file);
    if (on_disk(leaves_in) && on_disk(nodes_in)) {
        /*
         * As the last steps of write_pair: both whole and synced as wals, then
         * leaves renamed first, the directory synced between, so a crash anywhere
         * leaves either the old pair or the new one - TODO 464.
         */
        if (barch::replace_file(leaves_in.c_str(), (leaves_file + ".wal").c_str()) != 0
            || barch::replace_file(nodes_in.c_str(), (nodes_file + ".wal").c_str()) != 0
            || !arena::sync_dir_of(leaves_file)
            || !arena::commit_wal(leaves_file)
            || !arena::sync_dir_of(leaves_file)
            || !arena::commit_wal(nodes_file)
            || !arena::sync_dir_of(nodes_file)) {
            err = "could not put the files received for shard " + std::to_string(get_shard_number())
                  + " in place";
            drop_received();
            return false;
        }
    } else {
        // an empty shard on the other side: no files, the way a shard never
        // saved has none. Leaves first, the order a save renames them in
        std::remove(leaves_file.c_str());
        arena::sync_dir_of(leaves_file);
        std::remove(nodes_file.c_str());
        arena::sync_dir_of(nodes_file);
        drop_received();
    }
    _clear();
    if (_load(true) == load_result::failed) {
        err = "the files received for shard " + std::to_string(get_shard_number()) + " didn't load";
        return false;
    }
    return true;
}

void barch::shard::drop_received() {
    std::remove((get_leaves().file_name(EXT) + ".retrieve").c_str());
    std::remove((get_nodes().file_name(EXT) + ".retrieve").c_str());
}

bool barch::shard::save_holding_lock(bool stats) {
    return save(stats, false);
}

bool barch::shard::save(bool stats, bool take_latch) {
    if (take_latch) {
        // the latch, then the mutex below: the one order every path takes them
        // in - see save_load_mutex in shard.h
        shared_latch release(this->latch);
        return save(stats, false);
    }
    bool success = false;
    /*
     * Not into a data directory another process holds - TODO 571. barchd and the
     * valkey module refuse to start there, but an embedded process can get this far
     * having only been told in the log. Said once, not once a shard a tick.
     */
    if (std::string why; !barch::data_dir_held(why)) {
        static std::atomic<bool> said{false};
        if (!said.exchange(true))
            barch::err({"not saving anything:", why});
        return false;
    }
    // the caller holds the latch, so this shard's writes are out - TODO 523
    if (!sync_log_first())
        return false;
    std::unique_lock guard(save_load_mutex);
    saving = true;
    auto st = std::chrono::high_resolution_clock::now();
    success = _save(stats);
    auto current = std::chrono::high_resolution_clock::now();
    const auto d = std::chrono::duration_cast<std::chrono::milliseconds>(current - st);
    const auto dm = std::chrono::duration_cast<std::chrono::microseconds>(current - st);
    if (log_saving_messages == 1)
        log({"saved barch db:", this->size.load(std::memory_order_relaxed), "keys written in", d.count(), "millis or", (float) dm.count() / 1000000,
            "seconds"});
    saving = false;

    start_save_ns.store(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch())
            .count(),
        std::memory_order_relaxed);
    mods.store(get_modifications(), std::memory_order_relaxed);
    return success;
}
bool barch::shard::reload() {
    try {
        unique_latch release(this->latch);
        return reload_holding_lock();
    }catch (std::exception &e) {
        log({"could not load",e.what()});
        return false;
    }
}
bool barch::shard::reload_holding_lock() {
    // the caller holds the shard write lock. RELOAD takes the whole space so a
    // range sweep cannot move a key between two shards while one is already
    // the snapshot and the other is still live. taking the latch here would
    // wait on that space lock from a worker thread and never return.
    try {
        // the caller holds the write latch - TODO 523
        if (!sync_log_first())
            return false;
        std::unique_lock guard(save_load_mutex);
        // a reload is a save and then a load. A save that failed means the files
        // are older than the shard, and loading them would drop every write since
        // - TODO 476
        if (!_save(true)) {
            err({"not reloading shard", get_shard_number(), "- its save failed"});
            return false;
        }
        _clear();
        return _load(true) != load_result::failed;
    }catch (std::exception &e) {
        log({"could not load",e.what()});
        return false;
    }
}
/*
 * Load both files - TODO 476. An arena only takes what it read when the whole
 * file loaded, so a nodes file that fails leaves the shard as it was. Once nodes
 * has loaded and leaves fails, the shard holds half of one state and half of
 * another, so it's cleared and said to have failed. The hash index goes only
 * once both are in.
 */
barch::shard::load_result barch::shard::_load(bool) {
    auto *t = this;
    logical_address root{nullptr};
    bool is_leaf = false;
    // save stats in the leaf storage
    auto load_stats_and_root = [&](std::istream &in) {
        read_shard_meta(in, root, is_leaf);
    };
    auto st = std::chrono::high_resolution_clock::now();
    // failed until it's shown otherwise, so a load that throws partway counts
    // as one that failed - TODO 501
    load_failed.store(true, std::memory_order_release);

    // a save that stopped between renaming its two files - TODO 464
    const std::string leaves_file = get_leaves().file_name(EXT);
    const std::string nodes_file = get_nodes().file_name(EXT);
    arena::recover_pair(leaves_file, nodes_file);
    const auto on_disk = [](const std::string& f) { return ::access(f.c_str(), F_OK) == 0; };
    if (!get_nodes().load_extra(EXT, [&](std::istream &) {
    })) {
        // a space never saved has neither file, and that's not a failure
        if (!on_disk(leaves_file) && !on_disk(nodes_file)) {
            load_failed.store(false, std::memory_order_release);
            said_load_failed.store(false, std::memory_order_relaxed);
            return load_result::nothing_on_disk;
        }
        err({"could not load", nodes_file, "- the shard is as it was"});
        return load_result::failed;
    }
    if (!get_leaves().load_extra(EXT, load_stats_and_root)) {
        err({"could not load", leaves_file, "after", nodes_file,
             "loaded - the shard is cleared rather than left holding half of each"});
        _clear();
        return load_result::failed;
    }
    /*
     * Both arenas from one snapshot, or both from the shard file - TODO 510. Each
     * maps its own snapshot back if it can, so a lost or refused `.meta` on one
     * side, or one left over from an older shutdown, had the root pointing into
     * pages from another time: a crash on start, or wrong values. Both snapshots
     * are unlinked once read, so loading again takes the files for both.
     */
    if (get_nodes().snapshot_pair() != get_leaves().snapshot_pair()) {
        err({"the arena snapshots for", leaves_file, "and", nodes_file,
             "aren't a pair - loading both from the shard files instead"});
        _clear();
        return _load(true);
    }
    h.clear();
    root = logical_address{root.address(), this};// translate root to the now
    if (is_leaf) {

        t->root = node_ptr{root};
    } else {
        t->root = resolve_read_node(root);
    }
    page_modifications::inc_all_tickers();
    load_hash();
    check_tomb_count("a load");
    auto now = std::chrono::high_resolution_clock::now();
    const auto d = std::chrono::duration_cast<std::chrono::milliseconds>(now - st);
    const auto dm = std::chrono::duration_cast<std::chrono::microseconds>(now - st);

    if (log_loading_messages == 1) {
        log({"Done loading BARCH Shard, keys loaded:", get_size(), "index mode: [",opt_ordered_keys?(hybrid_active()?"hybrid":"ordered"):"unordered","]"});

        log({"loaded barch db in", d.count(), "millis or", (double) dm.count() / 1000000, "seconds"});
        log({"db memory when created", (double) get_total_memory() / (1024 * 1024), "Mb"});
    }
    load_failed.store(false, std::memory_order_release);
    said_load_failed.store(false, std::memory_order_relaxed);
    return load_result::loaded;
}
bool barch::shard::load(bool) {
    // not a write a snapshot's layers can keep: any open one conflicts - TODO 701
    if (auto* versions = versions_at.load(std::memory_order_acquire))
        versions->note_clear();

    try {
        // the latch, then the mutex: the one order every path takes them in -
        // see save_load_mutex in shard.h
        unique_latch release(this->latch);
        std::unique_lock guard(save_load_mutex);
        return _load(true) != load_result::failed;     // TODO 476
    }catch (std::exception &e) {
        log({"could not load",e.what()});
        return false;
    }
}
void barch::shard::fail_load(bool holding_lock) {
    // a clear, so as for a load: any open snapshot conflicts - TODO 701
    if (auto* versions = versions_at.load(std::memory_order_acquire))
        versions->note_clear();
    auto fail = [this] {
        std::unique_lock guard(save_load_mutex);
        if (!load_failed.exchange(true, std::memory_order_acq_rel))
            said_load_failed.store(false, std::memory_order_relaxed);
        _clear();
    };
    if (holding_lock) {
        fail();
    } else {
        // the latch, then the mutex - see save_load_mutex in shard.h
        unique_latch release(this->latch);
        fail();
    }
}
bool barch::shard::load_holding_lock() {
    // the caller holds the shard write lock. LOAD takes the whole space so a
    // range sweep cannot move a key between two shards while one is already
    // the file and the other is still live. taking the latch here would wait
    // on that space lock from a worker thread and never return.
    try {
        std::unique_lock guard(save_load_mutex);
        // overwrite: the files replace what is live. without the clear, the
        // arena free list from the file is read into a shard that still holds
        // the old one, and read_emancipated logs "erased should be empty"
        _clear();
        return _load(true) != load_result::failed;     // TODO 476
    }catch (std::exception &e) {
        log({"could not load",e.what()});
        return false;
    }
}

void barch::shard::begin() {
    for (;;) {
        {
            storage_release release(this->shared_from_this());
            if (transacted) return;
            // a save's CoW pages are up, and beginning would drop them - TODO 465
            if (save_view_core::may_begin(saving_view != nullptr)) {
                begin_holding_lock();
                return;
            }
        }
        wait_for_frozen_save();
    }
}

/*
 * Everything a transaction needs to remember is taken here, under the write
 * latch - TODO 416. The root, the size and the stats used to be read before the
 * latch was, so a write could land between them and the CoW maps. And BEGIN on a
 * space now holds every shard's latch while each one begins (keyspace_api.cpp), so
 * all of them start at the same moment rather than one after the other.
 */
void barch::shard::begin_holding_lock() {
    if (transacted) return;
    if (!save_view_core::may_begin(saving_view != nullptr)) {
        // the caller waits for frozen_for_save() to go first. Beginning anyway
        // would drop the save's CoW pages and every write since its freeze
        throw_exception<std::runtime_error>("a transaction can't begin while a save is frozen");
    }
    save_root = root;
    save_size = size.load(std::memory_order_relaxed);
    save_tombs = tomb_count();
    save_last_leaf = last_leaf_added;
    save_stats.clear();
    stats_to_stream(save_stats, owned);
    // read before write_extra reads it for the state below, so it's never past it
    begin_log_mark = change_log ? change_log->mark() : 0;
    {
        // the parts of the file a page walk doesn't carry, as they are now
        std::ostringstream fl, fn, sb;
        get_leaves().write_free_list(fl);
        get_nodes().write_free_list(fn);
        write_stats_block(sb, root, size.load(std::memory_order_relaxed));
        begin_free_leaves = fl.str();
        begin_free_nodes = fn.str();
        begin_stats = sb.str();
        std::ostringstream pl, pn;
        get_leaves().write_stream_prefix(pl, [this](std::ostream& o) {
            write_stats_block(o, root, size.load(std::memory_order_relaxed));
        });
        get_nodes().write_stream_prefix(pn, [](std::ostream&) {});
        begin_prefix_leaves = pl.str();
        begin_prefix_nodes = pn.str();
        // and the state a save writes after the pages, the way a freeze takes it
        std::ostringstream ls, ns;
        get_leaves().write_state(ls);
        write_shard_meta(ls, true, root, size.load(std::memory_order_relaxed));
        get_nodes().write_state(ns);
        begin_leaves_state = ls.str();
        begin_nodes_state = ns.str();
    }
    get_leaves().begin();
    get_nodes().begin();
    begin_leaves = std::make_unique<arena::hash_arena>(get_leaves().get_name());
    begin_leaves->borrow(get_leaves().get_main());
    begin_nodes = std::make_unique<arena::hash_arena>(get_nodes().get_name());
    begin_nodes->borrow(get_nodes().get_main());
    ++tx_generation;
    transacted = true;
}

void barch::shard::commit() {
    if (!transacted) return;
    storage_release release(this->shared_from_this());
    // before the commit, which can remap the pages these point at
    begin_leaves.reset();
    begin_nodes.reset();
    begin_free_leaves.clear();
    begin_free_nodes.clear();
    begin_stats.clear();
    begin_leaves_state.clear();
    begin_nodes_state.clear();
    begin_prefix_leaves.clear();
    begin_prefix_nodes.clear();
    ++tx_generation;
    get_leaves().commit();
    get_nodes().commit();
    transacted = false;
}

void barch::shard::rollback() {
    if (!transacted) return;
    storage_release release(this->shared_from_this());
    rollback_holding_lock();
}

void barch::shard::rollback_holding_lock() {
    if (!transacted) return;
    // it puts pages back, and no key it changes goes in a snapshot's layers: like a
    // clear, any open one conflicts - TODO 772
    if (auto* versions = versions_at.load(std::memory_order_acquire))
        versions->note_clear();
    begin_leaves.reset();
    begin_nodes.reset();
    begin_free_leaves.clear();
    begin_free_nodes.clear();
    begin_stats.clear();
    begin_leaves_state.clear();
    begin_nodes_state.clear();
    begin_prefix_leaves.clear();
    begin_prefix_nodes.clear();
    ++tx_generation;
    // the arenas put their page tables and free lists back as well as dropping
    // the CoW pages - before TODO 417 they only dropped the pages, and the space
    // freed in the transaction got handed out again under the restored tree
    get_leaves().rollback();
    get_nodes().rollback();
    root = save_root;
    size = save_size;
    set_tomb_count(save_tombs);
    last_leaf_added = save_last_leaf;
    save_stats.seek(0);
    stream_to_stats(save_stats, owned);
    transacted = false;
    // the hash index holds leaf addresses from inside the transaction, some of
    // them gone now, and it can't be put back the way the arenas can - it is
    // rebuilt from the leaves instead. An unordered shard keeps every key there,
    // not only a hybrid one: rebuilding just the hybrid part left those pointing
    // at leaves the rollback took away - TODO 679.
    if (hybrid_active() || !opt_ordered_keys || h.size() > 0)
        rebuild_hash_index();
    check_tomb_count("a rollback");
}

/*
 * The hash index from the leaves - TODO 679: every hashed leaf, and every other leaf
 * as well when hybrid is on, which is what each one's write put there.
 */
void barch::shard::rebuild_hash_index() {
    h.clear();
    // no early out on `size`: an unordered shard counts its keys in `h`, not there
    const bool hybrid = hybrid_active();
    auto &lc = get_leaves();
    lc.iterate_pages([this, hybrid](size_t s, size_t page, auto& data) {
        if (s == 0) return;
        page_iterator(data, s, [page, this, hybrid](const leaf *l, uint32_t pos) {
            if (l->deleted()) return true;
            if (!l->is_hashed() && !hybrid) return true;
            logical_address lad{page, pos, this};
            h.insert_unique(lad);
            return true;
        });
    });
}
void barch::shard::check_tomb_count(const char* where) {
    static const bool on = std::getenv("BARCH_TEST_CHECK_TOMBS") != nullptr;
    if (!on) return;
    uint64_t found = 0;
    get_leaves().iterate_pages([&found](size_t s, size_t, auto& data) {
        if (s == 0) return;
        page_iterator(data, s, [&found](const leaf *l, uint32_t) {
            if (!l->deleted() && l->is_tomb()) ++found;
            return true;
        });
    });
    if (found != tomb_count()) {
        barch::err({"tomb count " + std::to_string(tomb_count()) + " but " + std::to_string(found) + " tomb leaves after " + where});
        abort_with("tomb count differs from the leaves");
    }
}
/*
 * One page at a time on the calling thread - TODO 416. The same walk KEYS and
 * VALUES do on worker threads (logical_allocator::iterate_pages), without the
 * threads: the page list is taken under a read latch, then each page is copied
 * under a read latch of its own and handed over with no latch held, so `f` can
 * be slow - a backup writing to disk, a script - without holding anyone up.
 *
 * Inside a transaction both come from the BEGIN-time view, so what comes back
 * is the space as it was at BEGIN whatever has been written since. Pages are
 * visited in page number order, which a backup can rely on.
 */
void barch::shard::start_page_walk(bool nodes, page_walk& w) {
    shared_latch guard(this->latch);
    w.nodes = nodes;
    w.in_tx = transacted;
    w.generation = tx_generation;
    w.pages.clear();
    const arena::hash_arena& a = w.in_tx ? *(nodes ? begin_nodes : begin_leaves)
                                         : (nodes ? get_nodes() : get_leaves()).get_main();
    w.pages.reserve(a.get_arena().size());
    for (const auto& kv : a.get_arena()) {
        if (!logical_address::is_null_base(kv.first))
            w.pages.push_back(kv.first);
    }
    std::sort(w.pages.begin(), w.pages.end());
}

int barch::shard::read_walk_page(const page_walk& w, size_t page, heap::buffer<uint8_t>& out,
                                 std::string& err) {
    shared_latch guard(this->latch);
    if (w.in_tx && tx_generation != w.generation) {
        // committed, rolled back or cleared: the pages this walk was reading
        // are gone, and carrying on would mix two states
        err = "the transaction ended during the page walk";
        return -1;
    }
    const arena::hash_arena& a = w.in_tx ? *(w.nodes ? begin_nodes : begin_leaves)
                                         : (w.nodes ? get_nodes() : get_leaves()).get_main();
    if (a.is_free(page))
        return 0;                   // freed since the list was taken
    try {
        const auto* st = (const storage*) a.get_page_data({page, page_size - sizeof(storage), nullptr}, false);
        if (st->write_position == 0)
            return 0;
        out = heap::buffer<uint8_t>{a.get_page_data({page, 0, nullptr}, false), st->write_position};
    } catch (std::exception& e) {
        err = e.what();
        return -1;
    }
    return 1;
}

void barch::shard::tx_state(bool& in_tx, uint64_t& generation) {
    shared_latch guard(this->latch);
    in_tx = transacted;
    generation = tx_generation;
}

/** shared shard header block written by save, snapshot, freeze, and begin - TODO 1219 */
void barch::shard::write_shard_meta(std::ostream& of, bool stats, const node_ptr& r, uint64_t sz) const {
    const uint32_t w_stats = stats ? 1 : 0;
    writep(of, w_stats);
    if (w_stats)
        stats_to_stream(of, owned);
    const auto at = logical_address(r.logical);
    writep(of, at);
    writep(of, r.is_leaf);
    writep(of, sz);
    write_extra(of);
}

void barch::shard::read_shard_meta(std::istream& in, logical_address& out_root, bool& out_is_leaf) {
    uint32_t w_stats = 0;
    readp(in, w_stats);
    if (w_stats != 0)
        stream_to_stats(in, owned);
    readp(in, out_root);
    readp(in, out_is_leaf);
    uint64_t sz = 0;
    readp(in, sz);
    size.store(sz, std::memory_order_relaxed);
    read_extra(in);
}

/** the block _save writes after the leaf arena's state, stats included */
void barch::shard::write_stats_block(std::ostream& of, const node_ptr& r, uint64_t sz) const {
    write_shard_meta(of, true, r, sz);
}

void barch::shard::free_list_bytes(bool nodes, std::string& out, bool& in_tx, uint64_t& generation) {
    shared_latch guard(this->latch);
    in_tx = transacted;
    generation = tx_generation;
    if (in_tx) {
        out = nodes ? begin_free_nodes : begin_free_leaves;
        return;
    }
    std::ostringstream os;
    (nodes ? get_nodes() : get_leaves()).write_free_list(os);
    out = os.str();
}

void barch::shard::stats_bytes(std::string& out, bool& in_tx, uint64_t& generation) {
    shared_latch guard(this->latch);
    in_tx = transacted;
    generation = tx_generation;
    if (in_tx) {
        out = begin_stats;
        return;
    }
    std::ostringstream os;
    write_stats_block(os, root, size.load(std::memory_order_relaxed));
    out = os.str();
}

/*
 * The streamed shard - TODO 418. The file save writes a zero version, the arena,
 * then seeks back to stamp the version once it is whole. A stream can't go back,
 * so it says what it is up front and proves it is whole at the end:
 *
 *   u64 magic "BARCHSTR", u64 format 1, u64 storage_version,
 *   u64 shard number, u64 shard count
 *   the leaf arena:  header, allocator state, the shard's stats block,
 *                    u64 page count, then per page
 *                      u64 page, u32 write position, u32 size, u32 fragmentation,
 *                      u64 ticker, u64 physical, u64 logical,
 *                      and the page's bytes up to its write position
 *   the node arena:  the same, without the stats block
 *   u64 trailer "BARCHEND"
 *
 * The file carries every page whole, 512K each however little is on it; this
 * carries what was written, and the page's tail is rebuilt from the fields.
 */
namespace {
    constexpr uint64_t stream_magic = 0x5254534843524142ull;     // "BARCHSTR"
    constexpr uint64_t stream_trailer = 0x444e454843524142ull;   // "BARCHEND"
    constexpr uint64_t stream_format = 1;
    constexpr size_t stream_header_size = 5 * sizeof(uint64_t);
}

bool barch::shard::read_stream_page(bool nodes, uint64_t generation, size_t page, std::ostream& record,
                                    heap::buffer<uint8_t>& bytes, std::string& err) {
    shared_latch guard(this->latch);
    if (!transacted || tx_generation != generation) {
        err = "the transaction ended during the streaming save";
        return false;
    }
    const arena::hash_arena& a = *(nodes ? begin_nodes : begin_leaves);
    try {
        const auto* st = (const storage*) a.get_page_data({page, page_size - sizeof(storage), nullptr}, false);
        writep(record, (uint64_t) page);
        writep(record, (uint32_t) st->write_position);
        writep(record, (uint32_t) st->size);
        writep(record, (uint32_t) st->fragmentation);
        writep(record, (uint64_t) st->ticker);
        writep(record, (uint64_t) st->physical);
        writep(record, (uint64_t) st->logical);
        bytes = st->write_position
            ? heap::buffer<uint8_t>{a.get_page_data({page, 0, nullptr}, false), st->write_position}
            : heap::buffer<uint8_t>{};
    } catch (std::exception& e) {
        err = e.what();
        return false;
    }
    return true;
}

bool barch::shard::stream_save(uint64_t shard_no, uint64_t shard_count, uint64_t generation,
                               std::ostream& out, std::string& err) {
    std::string prefix[2];
    heap::vector<size_t> pages[2];
    {
        shared_latch guard(this->latch);
        if (!transacted || tx_generation != generation) {
            // not the transaction the save began in - a COMMIT got in between
            err = transacted ? "the transaction ended during the streaming save"
                             : "a streaming save runs inside a transaction";
            return false;
        }
        prefix[0] = begin_prefix_leaves;
        prefix[1] = begin_prefix_nodes;
        // every page in the BEGIN-time table, the way the file has them
        for (int n = 0; n < 2; ++n) {
            const auto& table = (n ? begin_nodes : begin_leaves)->get_arena();
            pages[n].reserve(table.size());
            for (const auto& kv : table)
                pages[n].push_back(kv.first);
            std::sort(pages[n].begin(), pages[n].end());
        }
    }
    writep(out, stream_magic);
    writep(out, stream_format);
    writep(out, (uint64_t) storage_version);
    writep(out, shard_no);
    writep(out, shard_count);
    for (int n = 0; n < 2; ++n) {
        out.write(prefix[n].data(), (std::streamsize) prefix[n].size());
        writep(out, (uint64_t) pages[n].size());
        for (size_t page : pages[n]) {
            std::ostringstream record;
            heap::buffer<uint8_t> bytes;
            if (!read_stream_page(n == 1, generation, page, record, bytes, err))
                return false;
            auto r = record.str();
            out.write(r.data(), (std::streamsize) r.size());
            if (!bytes.empty())
                out.write((const char*) bytes.data(), (std::streamsize) bytes.size());
            if (!out) {
                err = "the streaming save was stopped";
                return false;
            }
        }
    }
    writep(out, stream_trailer);
    out.flush();
    if (!out) {
        err = "the streaming save was stopped";
        return false;
    }
    return true;
}

bool barch::shard::stream_load(const char* data, size_t len, uint64_t shard_no,
                               uint64_t shard_count, std::string& err) {
    // checked before anything is touched: a stream for another shard, another
    // layout, or one cut short leaves this shard as it is
    if (len < stream_header_size + sizeof(uint64_t)) {
        err = "the stream for shard " + std::to_string(shard_no) + " is too short";
        return false;
    }
    uint64_t head[5];
    memcpy(head, data, sizeof(head));
    uint64_t tail = 0;
    memcpy(&tail, data + len - sizeof(tail), sizeof(tail));
    if (head[0] != stream_magic || head[1] != stream_format || !readable_storage_version(head[2])) {
        err = "not a barch shard stream, or one from another version";
        return false;
    }
    if (head[3] != shard_no || head[4] != shard_count) {
        err = "the stream is shard " + std::to_string(head[3]) + " of " + std::to_string(head[4]) +
              ", not shard " + std::to_string(shard_no) + " of " + std::to_string(shard_count);
        return false;
    }
    if (tail != stream_trailer) {
        err = "the stream for shard " + std::to_string(shard_no) + " is cut short";
        return false;
    }

    // the latch, then the mutex - see save_load_mutex in shard.h
    storage_release release(this->shared_from_this());
    std::unique_lock guard(save_load_mutex);
    if (transacted) {
        err = "a streaming load can't run inside a transaction";
        return false;
    }
    // empty from here until the stream is in, and a save over the files
    // meanwhile would lose them as a failed _load would - TODO 501
    load_failed.store(true, std::memory_order_release);
    _clear();
    memory_in buf(data + stream_header_size, len - stream_header_size - sizeof(tail));
    std::istream in(&buf);
    logical_address at_root{nullptr};
    bool is_leaf = false;
    auto load_stats_and_root = [&](std::istream& i) {
        read_shard_meta(i, at_root, is_leaf);
    };
    bool ok = get_leaves().stream_load(in, load_stats_and_root) &&
              get_nodes().stream_load(in, [](std::istream&) {});
    if (ok) {
        // every byte used, and no more
        in.peek();
        ok = in.eof();
    }
    if (!ok) {
        _clear();
        err = "the stream for shard " + std::to_string(shard_no) + " could not be read; the shard is now empty";
        return false;
    }
    at_root = logical_address{at_root.address(), this};
    root = is_leaf ? node_ptr{at_root} : resolve_read_node(at_root);
    page_modifications::inc_all_tickers();
    load_hash();
    check_tomb_count("a stream load");
    // the stream is the state now, so the shard may be saved over its files
    load_failed.store(false, std::memory_order_release);
    said_load_failed.store(false, std::memory_order_relaxed);
    return true;
}

bool barch::shard::each_page(bool nodes,
                             const std::function<bool(size_t, const heap::buffer<uint8_t>&)>& f,
                             std::string& err) {
    page_walk w;
    start_page_walk(nodes, w);
    for (size_t page : w.pages) {
        heap::buffer<uint8_t> copy;
        int got = read_walk_page(w, page, copy, err);
        if (got < 0)
            return false;
        if (got == 0)
            continue;
        if (!f(page, copy))
            return false;
    }
    return true;
}

void barch::shard::release_owned_stats() {
    // take away what this shard held, rather than zeroing counters the other shards share.
    // the event counters (oom_avoided_inserts, keys_found, new_keys_added, keys_replaced)
    // count things that happened rather than things that exist, so clearing a shard does
    // not unmake them and they are left alone. value_bytes_compressed is counted where no
    // shard is in scope, so it cannot be attributed here either.
    statistics::n4_nodes -= (int64_t) owned.n4;
    statistics::n16_nodes -= (int64_t) owned.n16;
    statistics::n48_nodes -= (int64_t) owned.n48;
    statistics::n256_nodes -= (int64_t) owned.n256;
    statistics::node256_occupants -= (int64_t) owned.occupants;
    statistics::leaf_nodes -= (int64_t) owned.leaves;
    statistics::add_logical(-(int64_t) owned.logical);
    owned.zero();
}

void barch::shard::_clear() {
    // not a write a snapshot's layers can keep: any open one conflicts - TODO 701
    if (auto* versions = versions_at.load(std::memory_order_acquire))
        versions->note_clear();
    root = {nullptr};
    size = 0;
    // the arenas go below, and the views borrow their pages
    begin_leaves.reset();
    begin_nodes.reset();
    begin_free_leaves.clear();
    begin_free_nodes.clear();
    begin_stats.clear();
    begin_leaves_state.clear();
    begin_nodes_state.clear();
    begin_prefix_leaves.clear();
    begin_prefix_nodes.clear();
    ++tx_generation;
    transacted = false;
    // a save's frozen view goes the same way, and its CoW pages with the arenas
    // below. The generation tells its writer not to read the pages - TODO 465
    ++save_view_generation;
    end_save_view_holding_lock(false);
    set_tomb_count(0);
    expiry_seen.store(false, std::memory_order_relaxed);
    // not blocked_sessions: they are clients waiting for keys, not data. FLUSHDB
    // cleared them, and a pop parked before it never saw the push after - TODO 926
    mods.store(0, std::memory_order_relaxed);
    queue_size = 0;
    get_leaves().clear();
    get_nodes().clear();
    h.clear();
    release_owned_stats();
    cleared_unsaved.store(false, std::memory_order_relaxed);
}
void barch::shard::clear() {
    // the latch, then the mutex - see save_load_mutex in shard.h
    storage_release release(this->shared_from_this());
    std::unique_lock guard(save_load_mutex);
    _clear();
    cleared_unsaved.store(true, std::memory_order_relaxed);
}

void barch::shard::clear_holding_lock() {
    std::unique_lock guard(save_load_mutex);
    _clear();
    cleared_unsaved.store(true, std::memory_order_relaxed);
}

bool barch::shard::reset_keeping_pages() {
    if (transacted || begin_leaves || begin_nodes
        || save_view_up.load(std::memory_order_acquire)
        || saving_view
        || versions_at.load(std::memory_order_acquire) != nullptr
        || !blocked_sessions.empty())
        return false;
    if (!get_leaves().can_reset_keeping_pages() || !get_nodes().can_reset_keeping_pages())
        return false;
    root = {nullptr};
    size = 0;
    clear_trace();
    last_leaf_added = nullptr;
    set_tomb_count(0);
    expiry_seen.store(false, std::memory_order_relaxed);
    mods.store(0, std::memory_order_relaxed);
    queue_size = 0;
    get_leaves().reset_keeping_pages();
    get_nodes().reset_keeping_pages();
    h.clear();
    release_owned_stats();
    cleared_unsaved.store(false, std::memory_order_relaxed);
    return true;
}

bool barch::shard::insert(value_type key, value_type value, bool update, const NodeResult &fc) {
    return this->opt_insert({}, key, value, update, fc);
}
bool barch::shard::insert(const key_options& options, value_type unfiltered_key, value_type value, bool update, const NodeResult &fc) {
    return opt_rpc_insert(options, unfiltered_key, value, update, fc);
}
bool barch::shard::tree_insert(const art::key_options &options, art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) {
    ++inserts;
    const bool hybrid = hybrid_active();
    node_ptr prev_indexed{};
    if (hybrid) {
        auto i = h.find(key_query{key});
        if (i != h.end()) {
            prev_indexed = i->node(this);
            h.erase(i);
        }
    }
    bool r = false;
    try {
        r = art::insert(this, options, key, value, update, fc);
    } catch (...) {
        // art::insert threw before replacing the old leaf: restore its hybrid index entry - TODO 1195
        if (hybrid && !prev_indexed.null()) {
            try { hash_add_leaf(prev_indexed); } catch (...) {}
        }
        throw;
    }
    if (hybrid && !last_leaf_added.null() && last_leaf_added.is_leaf) {
        try {
            hash_add_leaf(last_leaf_added);
        } catch (...) {
            // mirror hash_insert: only roll back if the leaf did not land in `h` - TODO 1195
            const hashed_key* at = h.find(key_query{key});
            if (at == h.end() || at->addr != hashed_key{last_leaf_added}.addr) {
                if (prev_indexed.null()) {
                    try { art::erase(this, key, [](const node_ptr&) {}); } catch (...) {}
                }
                throw;
            }
        }
    }
    return r;
}

bool barch::shard::hash_erase(logical_address lad) {
    if (&lad.get_ap<alloc_pair>() != &this->get_ap()) {
        abort_with("invalid address pointer");
    }
    size_t s = h.size();
    h.erase(lad);
    free_node(lad);
    return h.size() == s - 1;
}

/**
 * The new leaf is made before the old one is touched. A replace then writes the
 * new address into the old slot: the key bytes, and so the hash, are the same.
 * It used to free the old leaf first, and a failed make_leaf lost the key. A
 * new leaf the set can't take is freed, not leaked. A rehash that fails after
 * the place leaves the key stored and the set valid, so the write stands -
 * TODO 1120.
 */
bool barch::shard::hash_insert(const key_options &options, value_type key, value_type value, bool update, const NodeResult &fc) {
    if (over_memory_limit()) {
        ++statistics::oom_avoided_inserts;
        throw_exception<std::runtime_error>("not enough memory");
    }
    ++inserts;
    ++statistics::insert_ops;
    key_options eff = options;
    if (auto i = h.find(key_query{key}); i != h.end()) {
        if (!update) {
            return false;
        }
        auto n = i->node(this);
        leaf *dl = n.modify_leaf();
        fc(n);
        if (art::is_leaf_direct_replacement(dl, value, options)) {
            replace_leaf_in_place(dl, value, options);
            last_leaf_added = n;
            ++statistics::keys_replaced;
            return false;
        }
        // resolve KEEPTTL before reallocating, and leave dl's tomb flag untouched
        // until the replacement is installed so OOM leaves the old state whole -
        // TODO 1172, 1173
        eff = art::resolved_replace_options(dl, options);
    }
    // test only: heap_fail counts the leaf as one heap block - TODO 1120
    if (measurement::scope::test_fail())
        throw std::bad_alloc();
    node_ptr l = this->make_leaf(key, value, eff);
    l.l()->set_hashed();
    // found again: making the leaf may have changed the set
    decltype(h)::claim room;
    hashed_key* i = nullptr;
    try {
        i = h.find_for_insert(key_query{key}, room);
    } catch (...) {
        l.free_from_storage();
        throw;
    }
    if (i != h.end()) {
        node_ptr old = logical_address{i->addr, this};
        erase_tomb(old.modify_leaf());
        *i = l;
        old.free_from_storage();
        last_leaf_added = l;
        ++statistics::keys_replaced;
        return true;
    }
    ++statistics::new_keys_added;
    try {
        h.insert_claimed(room, l);
    } catch (...) {
        const hashed_key* at = h.find(key_query{key});
        if (at == h.end() || at->addr != hashed_key{l}.addr) {
            l.free_from_storage();
            throw;
        }
    }
    // set on every path, as art::insert does: a caller that read it after a new
    // leaf got the one written before - TODO 1141
    last_leaf_added = l;
    return true;
}

/*
 * Every insert reaches `insert_unlogged` - the three `insert` overloads and
 * `opt_insert` all come here - so this wrapper is the one place a logical write
 * is recorded, and it records each one exactly once. TODO 355.
 *
 * What deliberately does not pass through here, and so is not logged:
 *   - the compression pass, which rewrites a value in place with
 *     `set_shorter_value`. The value it stores is the compressed form of one
 *     already recorded, so logging it would replay compressed bytes as a value;
 *   - eviction, which erases through `art::erase` rather than `remove`. An
 *     eviction is this server deciding it is short of memory, not a change to
 *     the data - though it does mean a replay brings evicted keys back.
 *
 * The key recorded is the one the caller passed, before `s_filter_key`, so a
 * replay goes through the identical path and arrives at the same stored key.
 */
barch::shard::prior_state barch::shard::local_state(value_type unfiltered_key) {
    prior_state was;
    std::string kbuf;
    const value_type key = s_filter_key(kbuf, unfiltered_key);
    // this shard's leaf and nothing else - search() would also answer from a
    // pull source, and that isn't something a restore here could put back
    node_ptr n = from_unordered_set(key);
    if (n.null() && !hash_only(key))
        n = art::search(this, key);
    if (n.null() || !n.is_leaf)
        return was;
    const leaf* l = n.const_leaf();
    was.present = true;
    was.tomb = l->is_tomb();
    const auto v = l->raw_value();
    was.value.assign(v.chars(), v.size);
    // not leaf::options(), which sets keep_ttl: a restore has to put the old
    // expiry back, not keep whatever the refused write left
    was.options = key_options((int64_t) l->expiry_ms(), false, l->is_volatile(),
                              l->is_hashed(), l->is_compressed());
    return was;
}

// present and tomb (1), the flags (1), the expiry (8), then the value
std::string barch::shard::pack_state(const prior_state& was) {
    std::string out;
    out.reserve(10 + was.value.size());
    out.push_back((char) ((was.present ? 1 : 0) | (was.tomb ? 2 : 0)));
    out.push_back((char) was.options.flags);
    const uint64_t expiry = was.options.get_expiry();
    for (int i = 0; i < 8; ++i)
        out.push_back((char) ((expiry >> (8 * i)) & 0xff));
    out.append(was.value);
    return out;
}

barch::shard::prior_state barch::shard::unpack_state(const std::string& packed) {
    prior_state was;
    if (packed.size() < 10)
        return was;
    was.present = (packed[0] & 1) != 0;
    was.tomb = (packed[0] & 2) != 0;
    uint64_t expiry = 0;
    for (int i = 0; i < 8; ++i)
        expiry |= (uint64_t) (uint8_t) packed[(size_t) (2 + i)] << (8 * i);
    was.options = key_options((art::flags_t) packed[1], expiry);
    was.value.assign(packed, 10, std::string::npos);
    return was;
}

void barch::shard::tx_prior(value_type unfiltered_key) {
    auto* log = tx_reading();
    if (!log || !log->overlays(this))
        return;
    auto src = sources();
    if (!src)
        return;
    std::string kbuf;
    const value_type key = s_filter_key(kbuf, unfiltered_key);
    auto n = art::search(this, key);
    if (n.null()) {
        through_source(src, key);
        n = art::search(this, key);
    }
    // what an open savepoint puts back if it's taken back - TODO 766. Nothing here at
    // all goes back to nothing, and a read through finds it again
    if (log->saving(this, unfiltered_key))
        log->saved(this, unfiltered_key, pack_state(local_state(unfiltered_key)));
    if (n.null() || !n.is_leaf)
        return;
    const leaf* l = n.const_leaf();
    const bool present = !l->is_tomb();
    // plain, as the overlay's compression is off
    log->writing(this, key, present, present ? l->raw_value() : value_type{},
                 present ? (int64_t) l->expiry_ms() : 0);
}

void barch::shard::version_prior(value_type unfiltered_key) {
    auto* versions = versions_at.load(std::memory_order_acquire);
    if (!versions || !versions->versioning())
        return;
    const auto at = versions->layer_shard(get_shard_number());
    auto* layer = dynamic_cast<barch::shard*>(at.get());
    if (!layer)
        return;
    std::string kbuf;
    const value_type key = s_filter_key(kbuf, unfiltered_key);
    storage_release hold(at);
    if (!art::search(layer, key).null())
        return;                     // its first change in this version is the one kept
    const auto was = local_state(unfiltered_key);
    if (!was.present || was.tomb) {
        // missing, or a foreign source's cached miss, which is missing too
        layer->insert_tomb({}, key, false);
        return;
    }
    // the layer has no dictionary of its own, so it keeps the plain value
    std::string plain;
    if (was.options.is_compressed()) {
        const auto v = dictionary::decompress(name, value_type(was.value.data(), was.value.size()));
        plain.assign(v.chars(), v.size);
    } else {
        plain = was.value;
    }
    const key_options opts((int64_t) was.options.get_expiry(), false, was.options.is_volatile(),
                           was.options.is_hashed(), false);
    layer->tree_insert(opts, key, value_type(plain.data(), plain.size()), true, [](node_ptr) {});
}

void barch::shard::restore(value_type unfiltered_key, const prior_state& was) {
    if (!was.present) {
        // a local erase, not a delete: no tombstone even when a source has the
        // key, since there wasn't one before either
        evict(unfiltered_key);
        return;
    }
    const value_type value{was.value.data(), (unsigned) was.value.size()};
    insert_unlogged(was.options, unfiltered_key, value, true, [](const node_ptr&) {});
    if (!was.tomb)
        return;
    std::string kbuf;
    const value_type key = s_filter_key(kbuf, unfiltered_key);
    node_ptr n = from_unordered_set(key);
    if (n.null() && !hash_only(key))
        n = art::search(this, key);
    // the insert above may already have taken a tomb off the count
    if (!n.null() && n.is_leaf)
        mark_tomb(n.l());
}

void barch::shard::undo_refused(value_type unfiltered_key, const prior_state& was) {
    try {
        restore(unfiltered_key, was);
    } catch (const std::exception& e) {
        // the refusal is the error the client should see, so this one is only said
        barch::err({"could not take back a write the change log refused for key",
                    std::string(unfiltered_key.chars(), unfiltered_key.size), "-", e.what()});
    }
}

barch::shard::built barch::shard::build_record(aof::record& r, aof::record_type type,
                                               value_type unfiltered_key, value_type value,
                                               int64_t expiry_ms, uint8_t flags, std::string& why) {
    /*
     * Not the dictionary - TODO 527. A replica is sent values plain and keeps a
     * dictionary of its own, which this would overwrite, and then nothing it had
     * compressed would read. A RETRIEVE brings the source's, with the files that
     * need it.
     */
    if (barch::meta::is_meta(unfiltered_key)) {
        std::string name;
        if (barch::meta::name_of(unfiltered_key, name) && name == dictionary::meta_name)
            return built::local_only;
    }
    r.type = type;
    r.expiry_ms = expiry_ms;
    r.shard = (uint32_t) get_shard_number();
    r.shard_count = (uint32_t) space_shards.load(std::memory_order_relaxed);
    r.routing = space_routing.load(std::memory_order_relaxed);     // TODO 503
    r.space = space_name();
    r.key.assign(unfiltered_key.chars(), unfiltered_key.size);
    if (flags & key_options::flag_is_compressed) {
        // compressed with this process's dictionary, which the replica doesn't
        // have, so it goes as the plain value. The change log can keep the
        // compressed form because only this process ever reads it back
        try {
            const auto plain = dictionary::decompress(space_name(), value);
            r.value.assign(plain.chars(), plain.size);
        } catch (const std::exception& e) {
            why = e.what();
            return built::failed;
        }
        flags &= ~key_options::flag_is_compressed;
    } else {
        r.value.assign(value.chars(), value.size);
    }
    r.options = flags;
    return built::record;
}

void barch::shard::replicate(aof::record_type type, value_type unfiltered_key, value_type value,
                             int64_t expiry_ms, uint8_t flags) {
    aof::record r;
    std::string why;
    switch (build_record(r, type, unfiltered_key, value, expiry_ms, flags, why)) {
        case built::local_only:
            return;
        case built::failed:
            // the write has already happened here, so failing it now would be a
            // lie. Sending "" would be a worse one - TODO 518
            barch::err({"a write to", space_name(), "was not sent to replicas:", why});
            return;
        case built::record:
            break;
    }
    std::vector<uint8_t> encoded;
    aof::encode(r, encoded);
    repl::record(r.space, std::string((const char*) encoded.data(), encoded.size()));
}

bool barch::shard::raft_writing() const {
    return raft && !repl::applying_now();
}

bool barch::shard::raft_batching() const {
    return raft_writing() && cluster::batch_now() != nullptr;
}

// ---- single-key writes with the latch let go - TODO 632 -----------------------------

void barch::abstract_shard::gate_writes_after_lock() {
    if (!raft || repl::applying_now() || cluster::narrowing() == this)
        return;
    barch::unique_lock g(raft_gate);
    if (raft_committing == 0)
        return;
    // let the latch go until no single-key write of this shard is committing; new
    // ones wait in narrow_begin meanwhile, so this can't starve
    ++raft_writers_waiting;
    while (raft_committing > 0) {
        g.unlock();
        unlock_unique();
        g.lock();
        while (raft_committing > 0)
            raft_gate_cv.wait(g.std_lock());
        g.unlock();
        try {
            lock_unique();
        } catch (...) {
            g.lock();
            --raft_writers_waiting;
            raft_gate_cv.notify_all();
            throw;                          // not holding it, as storage_release expects
        }
        g.lock();
    }
    --raft_writers_waiting;
    raft_gate_cv.notify_all();
}

void barch::abstract_shard::narrow_begin(const std::string& key) {
    barch::unique_lock g(raft_gate);
    while (raft_writers_waiting > 0 || raft_pending.count(key) > 0)
        raft_gate_cv.wait(g.std_lock());
    raft_pending.insert(key);
}

void barch::abstract_shard::command_begin() {
    get_latch().lock();
    {
        barch::lock_guard g(raft_gate);
        ++raft_committing;
    }
    get_latch().unlock();
}

void barch::abstract_shard::command_end() {
    {
        barch::lock_guard g(raft_gate);
        --raft_committing;
    }
    raft_gate_cv.notify_all();
}

void barch::abstract_shard::narrow_end(const std::string& key) {
    {
        barch::lock_guard g(raft_gate);
        raft_pending.erase(key);
    }
    raft_gate_cv.notify_all();
}

// ---- a command's writes under one lock, as one entry - TODO 738 ----------------------

namespace {
    /*
     * One a shard this thread holds for writing in a client command. A thread holds a
     * few at most (two keys' shards, or a region's), so a vector is the right size
     */
    std::vector<barch::shard::write_hold>& write_holds() {
        static thread_local std::vector<barch::shard::write_hold> holds;
        return holds;
    }
    /** a command's held writes go in as one entry up to this size; past it, they go in now */
    constexpr size_t held_bytes = (size_t) 16 * 1024 * 1024;
}

void barch::shard::begin_write_hold() noexcept {
    if (!cluster::command_writes::open() || !raft_writing() || cluster::narrowing() == this
        || cluster::batch_now() != nullptr)
        return;
    try {
        write_holds().push_back({this, {}, {}, 0});
    } catch (...) {
        // without one its writes commit one at a time, as they always did
    }
}

barch::shard::write_hold* barch::shard::held_here() {
    for (auto& h : write_holds())
        if (h.in == this)
            return &h;
    return nullptr;
}

void barch::shard::end_write_hold() noexcept {
    auto& holds = write_holds();
    if (holds.empty())
        return;
    for (size_t i = 0; i < holds.size(); ++i) {
        if (holds[i].in != this)
            continue;
        write_hold h = std::move(holds[i]);
        holds.erase(holds.begin() + (ptrdiff_t) i);
        try {
            std::string why;
            if (!commit_held(h, why)) {
                if (cluster::command_writes::open()) {
                    auto& error = cluster::command_writes::error();
                    if (error.empty())
                        error = why.empty() ? std::string("ERR the write wasn't committed") : why;
                } else {
                    barch::err({"a write to", space_name(), "wasn't committed:", why});
                }
            }
        } catch (const std::exception& e) {
            barch::err({"a write to", space_name(), "wasn't committed:", e.what()});
        } catch (...) {
            barch::err({"a write to", space_name(), "wasn't committed"});
        }
        return;
    }
}

bool barch::shard::commit_held(write_hold& h, std::string& why) {
    if (h.records.empty())
        return true;
    std::vector<std::string> records;
    std::vector<held_write> writes;
    records.swap(h.records);
    writes.swap(h.writes);
    h.bytes = 0;
    auto result = cluster::binding::result::refused;
    bool busy = false;
    {
        // can't happen while the lock has been held since the first write, as it has
        barch::lock_guard g(raft_gate);
        busy = raft_committing > 0;
    }
    if (busy) {
        why = "TRYAGAIN single-key writes to this shard are committing";
    } else if (!raft) {
        why = "ERR the space is no longer replicated";
    } else {
        try {
            // one write is the entry it always was
            result = records.size() == 1 ? raft->commit(records[0], get_shard_number(), why, true)
                                         : raft->commit_applied(records, get_shard_number(), why);
        } catch (const std::exception& e) {
            // it may be in the log, so the writes stay and the copy is untrusted, as
            // for unknown
            why = e.what();
            return false;
        }
    }
    switch (result) {
        case cluster::binding::result::committed:
            break;
        case cluster::binding::result::refused:
            for (size_t i = writes.size(); i-- > 0;)
                undo_refused(value_type(writes[i].key.data(), (unsigned) writes[i].key.size()), writes[i].was);
            return false;
        case cluster::binding::result::unknown:
            /*
             * It may commit yet, so they stay; the binding rebuilds the space. It
             * marked the copy untrusted first, so a read held on this latch is
             * refused when it gets it, not shown them - TODO 1066.
             */
            return false;
    }
    // what the callers would have done once their commits returned
    const bool replicating = repl::capturing();
    auto* ix = index_to.load(std::memory_order_acquire);
    for (size_t i = 0; i < writes.size(); ++i) {
        if (replicating)
            repl::record(space_name(), records[i]);
        if (ix && writes[i].index_after)
            ix->changed(value_type(writes[i].key.data(), (unsigned) writes[i].key.size()),
                        writes[i].type == aof::record_type::erase);
    }
    if (!replicating)
        repl::note_unpublished();
    return true;
}

bool barch::shard::raft_commit(aof::record_type type, value_type unfiltered_key, value_type value,
                               int64_t expiry_ms, uint8_t flags, const prior_state& was,
                               bool index_after) {
    aof::record r;
    std::string why;
    switch (build_record(r, type, unfiltered_key, value, expiry_ms, flags, why)) {
        case built::local_only:
            return true;
        case built::failed:
            // every member has to get it or none may keep it
            undo_refused(unfiltered_key, was);
            throw_exception<std::runtime_error>(("the write could not be replicated: " + why).c_str());
        case built::record:
            break;
    }
    std::vector<uint8_t> encoded;
    aof::encode(r, encoded);
    const std::string entry((const char*) encoded.data(), encoded.size());
    if (auto* batch = cluster::batch_now()) {
        /*
         * Part of a batch - TODO 665. Taken back out under the latch it went in
         * under, so no one else saw it, and the batch's commit puts it in, in log
         * order, on every member at once.
         */
        restore(unfiltered_key, was);
        batch->push_back({entry, get_shard_number(), raft});
        return false;
    }
    if (cluster::narrowing() == this) {
        /*
         * A single-key write, its key held pending by sharded_store - TODO 632. The
         * record is made; the tree goes back to what's committed, and the latch is
         * let go while the entry commits. The group's commit thread puts the record
         * in, in log order, as on every member, and the commit returns once it has.
         * A refused write left nothing behind, and an unknown one is the log's to
         * decide: if it commits, it's applied like any other entry.
         */
        restore(unfiltered_key, was);
        {
            barch::lock_guard g(raft_gate);
            ++raft_committing;
        }
        unlock_unique();
        auto result = cluster::binding::result::refused;
        try {
            result = raft->commit(entry, get_shard_number(), why, false);
        } catch (const std::exception& e) {
            why = e.what();
        }
        get_latch().lock();             // no timeout: the caller's guard owns it again
        {
            barch::lock_guard g(raft_gate);
            --raft_committing;
        }
        raft_gate_cv.notify_all();
        if (result != cluster::binding::result::committed)
            throw_exception<std::runtime_error>(why.c_str());
        return true;
    }
    if (auto* h = held_here()) {
        /*
         * A client command's write - TODO 738. It stays in the tree, which this
         * thread holds, and goes in with the command's other writes to this shard as
         * one entry when the lock is let go (end_write_hold). Once one of the
         * command's commits was refused, the rest are too.
         */
        if (!cluster::command_writes::error().empty()) {
            undo_refused(unfiltered_key, was);
            throw_exception<std::runtime_error>(cluster::command_writes::error().c_str());
        }
        {
            barch::lock_guard g(raft_gate);
            if (raft_committing > 0) {
                undo_refused(unfiltered_key, was);
                throw_exception<std::runtime_error>("TRYAGAIN single-key writes to this shard are committing");
            }
        }
        h->bytes += entry.size();
        h->records.push_back(entry);
        h->writes.push_back({std::string(unfiltered_key.chars(), unfiltered_key.size), was, type, index_after});
        if (h->bytes >= held_bytes && !commit_held(*h, why)) {
            // this write was taken back with the rest
            auto& error = cluster::command_writes::error();
            if (error.empty())
                error = why;
            throw_exception<std::runtime_error>(why.c_str());
        }
        return false;
    }
    {
        /*
         * Any other write holds the latch through its commit, which waits for every
         * entry before it to be applied. storage_release saw to it that no
         * single-key write of this shard is committing; a path that took the latch
         * some other way (a region) answers TRYAGAIN rather than wait on itself.
         */
        barch::lock_guard g(raft_gate);
        if (raft_committing > 0) {
            undo_refused(unfiltered_key, was);
            throw_exception<std::runtime_error>("TRYAGAIN single-key writes to this shard are committing");
        }
    }
    switch (raft->commit(entry, get_shard_number(), why, true)) {
        case cluster::binding::result::committed:
            return true;
        case cluster::binding::result::refused:
            undo_refused(unfiltered_key, was);
            throw_exception<std::runtime_error>(why.c_str());
        case cluster::binding::result::unknown:
            // it may commit yet, so it stays; the binding rebuilds the space, and
            // a read held on this latch is refused - TODO 1066
            throw_exception<std::runtime_error>(why.c_str());
    }
    return true;
}

static art::node_ptr visible(const art::node_ptr& n);

art::node_ptr barch::shard::through_source(const shard_ptr& src, value_type key) {
    auto* log = tx_reading();
    /*
     * The key as the transaction's snapshot saw it, when a write since has saved what it
     * was - TODO 701. Kept in the overlay as a first read is, so the leaf handed back is
     * the overlay's own.
     */
    if (log) {
        tx_seen then;
        if (log->as_of(src.get(), key, then)) {
            if (log->saw(this, key, then.present, value_type(then.value.data(), then.value.size()), then.expiry)) {
                if (!then.present) {
                    insert_tomb({}, key, false);
                } else {
                    const key_options opts(then.expiry, false, then.is_volatile, then.hashed, false);
                    insert_unlogged(opts, key, value_type(then.value.data(), then.value.size()), true,
                                    [](const node_ptr&) {});
                }
            }
            if (!then.present)
                return nullptr;
            auto mine = art::search(this, key);
            return mine.null() || !mine.is_leaf ? nullptr : visible(mine);
        }
    }
    auto n = src->search(key);
    if (!log)
        return n;
    const leaf* l = n.null() || !n.is_leaf ? nullptr : n.const_leaf();
    /*
     * A transaction's first read of the key, from its overlay - TODO 701: the overlay
     * keeps what it read, so a second read in the same transaction answers the same,
     * whatever has been committed beneath since. The leaf comes up as it is, a tomb for
     * nothing. The overlay is its connection's alone, and a scratch shard has no
     * maintenance thread, so nothing else reads it while this changes it. COMMITTX
     * writes back only what differs from what was read.
     */
    if (!l || l->is_tomb() || l->expired()) {
        if (log->saw(this, key, false, {}, 0))
            insert_tomb({}, key, false);
        return n;
    }
    auto v = l->raw_value();
    /*
     * decompress answers from a buffer the next call reuses, so that one is copied. A
     * plain value is the source's own leaf, which this shard's insert doesn't touch - TODO 917.
     */
    std::string plain;
    if (l->is_compressed()) {
        v = dictionary::decompress(art::space_of(n), v);
        plain.assign(v.chars(), v.size);
        v = value_type(plain.data(), plain.size());
    }
    if (log->saw(this, key, true, v, (int64_t) l->expiry_ms())) {
        const key_options opts((int64_t) l->expiry_ms(), false, l->is_volatile(), l->is_hashed(), false);
        insert_unlogged(opts, key, v, true, [](const node_ptr&) {});
    }
    return n;
}

bool barch::shard::copy_up(value_type unfiltered_key) {
    auto src = sources();
    if (!src)
        return false;
    if (!raw_leaf(unfiltered_key).null())
        return false;                   // its own, or deleted here: a tomb
    std::string kbuf;
    const value_type key = s_filter_key(kbuf, unfiltered_key);
    auto n = through_source(src, key);
    if (n.null() || !n.is_leaf)
        return false;
    const leaf* l = n.const_leaf();
    if (l->is_tomb() || l->expired())
        return false;
    // a transaction's read keeps its own copy here already - TODO 755
    if (!raw_leaf(unfiltered_key).null())
        return true;
    // the source's dictionary isn't this shard's, so the plain value comes up
    auto v = l->raw_value();
    if (l->is_compressed())
        v = dictionary::decompress(art::space_of(n), v);
    const std::string value(v.chars(), v.size);
    const key_options opts((int64_t) l->expiry_ms(), false, l->is_volatile(), l->is_hashed(), false);
    insert_unlogged(opts, unfiltered_key, value_type(value.data(), value.size()), true, [](const node_ptr&) {});
    return true;
}

bool barch::shard::opt_rpc_insert(const key_options& options, value_type unfiltered_key,
                                  value_type value, bool update, const NodeResult &fc) {
    // what a source holds is this shard's to start from - TODO 701
    copy_up(unfiltered_key);
    // another transaction's locked key - TODO 719
    lock_check(unfiltered_key);
    // what it read, for the transaction's COMMITTX - TODO 755
    tx_prior(unfiltered_key);
    // what it held, for the snapshots open on the space - TODO 701
    version_prior(unfiltered_key);
    // only paid for when there's a log that could refuse the write - TODO 460,
    // and Raft's is one - TODO 610
    const bool rafting = raft_writing();
    // gathered for a batch, it isn't a write here until the batch commits - TODO 665
    const bool logging = change_log && !raft_batching();
    prior_state was;
    if (change_log || rafting)
        was = local_state(unfiltered_key);
    const bool added = insert_unlogged(options, unfiltered_key, value, update, fc);
    /*
     * `added` is not "the write happened" - it is "a new key appeared", because
     * insert_unlogged returns whether the key count grew. An overwrite leaves
     * the count alone and returns false, so recording on it alone logs new keys
     * and silently drops every update. That is the worst shape of wrong for a
     * log: it looks like it works.
     *
     * The intent says what happened instead. With `update` set the write always
     * takes effect - either the leaf is replaced in place or `art::insert`
     * replaces it - so there is always something to record. Without it the write
     * only lands when the key was absent, which is exactly what `added` says.
     */
    if (logging && (update || added)) {
        try {
            change_log->append_set(space_name(),
                                   std::string(unfiltered_key.chars(), unfiltered_key.size),
                                   std::string((const char*) value.bytes, value.size),
                                   (int64_t) options.get_expiry(), options.flags,
                                   (uint32_t) get_shard_number(),
                                   (uint32_t) space_shards.load(std::memory_order_relaxed),
                                   space_routing.load(std::memory_order_relaxed));
        } catch (...) {
            /*
             * The client gets an error for this write, so it can't stay in
             * memory: other clients would read it and a crash would lose it,
             * because the log never had it - TODO 460. Put the key back the
             * way it was and let the error through.
             */
            undo_refused(unfiltered_key, was);
            throw;
        }
    }
    if (rafting && (update || added)
        && !raft_commit(aof::record_type::set, unfiltered_key, value, (int64_t) options.get_expiry(),
                        options.flags, was))
        return added;
    // the same writes the change log records, for the same reason: the ones that
    // took effect - TODO 422, and TODO 498 for replication
    if (update || added) {
        if (repl::capturing())
            replicate(aof::record_type::set, unfiltered_key, value,
                      (int64_t) options.get_expiry(), options.flags);
        else
            repl::note_unpublished();       // TODO 505
        if (auto* ix = index_to.load(std::memory_order_acquire))
            ix->changed(unfiltered_key, false);
    }
    return added;
}

bool barch::shard::insert_unlogged(const key_options& options, value_type unfiltered_key, value_type value, bool update, const NodeResult &fc) {
    /*
     * The shard files the key, not the caller - TODO 1130. Callers used to
     * set the hashed flag, read before the latch (TODO 1121) or copied from
     * another space's leaf. SPACES MERGE did the latter, so a key merged into
     * an unordered space went to a tree no read looks in.
     */
    if (options.is_hashed() != hash_only(unfiltered_key)) {
        key_options current = options;
        current.set_hashed(hash_only(unfiltered_key));
        return insert_unlogged(current, unfiltered_key, value, update, fc);
    }
    if (over_memory_limit()) {
        ++statistics::oom_avoided_inserts;
        throw_exception<std::runtime_error>("not enough memory");
    }

    std::string tk;
    value_type key = s_filter_key(tk,unfiltered_key);
    cancel_flight(key);

    // tree size when ordered (hybrid included), hash size when unordered.
    // size+h.size() double-counts hybrid and makes every update look like a new key.
    size_t before = opt_ordered_keys ? size.load(std::memory_order_relaxed) : h.size();
    // hashed when hash_only says so; containers stay in the tree. The flag
    // was set at the top of this function.
    if (options.is_hashed()) {
        hash_insert(options, key, value, update, fc);   // counts its own
    }else {
        // a modification for save_due. This path calls art::insert directly
        // rather than tree_insert, so nothing counted it and an ordered space
        // taking only SETs never came due for its interval save - TODO 484
        ++inserts;
        bool inplace = false;
        const bool hybrid = hybrid_active();
        decltype(h)::claim room{};
        bool key_absent = false;
        if (hybrid) {
            auto i = h.find_for_insert(key_query{key}, room);
            if (i == h.end()) {
                key_absent = true;
            } else if (update) {
                node_ptr n = i->node(this);
                if (!n.null() && n.is_leaf) {
                    leaf *dl = n.modify_leaf();
                    if (dl && art::is_leaf_direct_replacement(dl, value, options)) {
                        fc(n);
                        replace_leaf_in_place(dl, value, options);
                        last_leaf_added = n;
                        ++statistics::keys_replaced;
                        ++statistics::set_ops;
                        inplace = true;
                    } else {
                        // drop the index while the old leaf is still alive;
                        // art::insert will free it
                        h.erase(i);
                        room = {};
                        key_absent = true;
                    }
                }
            }
        }
        if (!inplace) {
            art::insert(this, options, key, value, update, fc);
            if (hybrid && !last_leaf_added.null() && last_leaf_added.is_leaf) {
                if (key_absent)
                    h.insert_claimed(room, last_leaf_added);
                else
                    hash_add_leaf(last_leaf_added);
            }
        }
    }
    wake_key(key);
    return (opt_ordered_keys ? size.load(std::memory_order_relaxed) : h.size()) > before;
}


bool barch::shard::opt_insert(const key_options& options, value_type unfiltered_key, value_type value, bool update, const NodeResult &fc) {
    return opt_rpc_insert(options, unfiltered_key, value, update, fc);
}

bool barch::shard::insert(value_type key, value_type value, bool update) {
    return this->opt_insert({},key, value, update, [](const node_ptr &) {}) ;
}
/*
 * The change log's half of an update - TODO 486. INCR, EXPIRE, PERSIST, GETEX,
 * HINCRBY and the rest change a key here, and nothing recorded it, so a restart
 * put back the value from before them. What's recorded is the leaf the update
 * installed, as a `set` with its own expiry and flags, which is what a replay
 * needs to rebuild it; the command that made it doesn't matter.
 */
bool barch::shard::update(value_type unfiltered_key, const std::function<node_ptr(const node_ptr &leaf)> &updater) {
    copy_up(unfiltered_key);            // a key only the source has is updated here - TODO 701
    // a tomb here is a key deleted, or read as missing, through a chain: nothing to update
    if (sources()) {
        const auto mine = raw_leaf(unfiltered_key);
        if (!mine.null() && mine.cl()->is_tomb())
            return false;
    }
    lock_check(unfiltered_key);         // another transaction's locked key - TODO 719
    tx_prior(unfiltered_key);           // what it read, for COMMITTX - TODO 755
    version_prior(unfiltered_key);      // for the open snapshots - TODO 701
    // only paid for when there's a log that could refuse the write, as for SET
    const bool rafting = raft_writing();
    // gathered for a batch, it isn't a write here until the batch commits - TODO 665
    const bool batching = raft_batching();
    prior_state was;
    if (change_log || rafting)
        was = local_state(unfiltered_key);
    node_ptr installed;
    const bool r = update_unlogged(unfiltered_key, [&](const node_ptr& leaf) {
        installed = updater(leaf);
        return installed;
    });
    const bool replicating = repl::capturing();
    if (r && !installed.null() && !replicating && !batching)
        repl::note_unpublished();           // TODO 505
    if (!r || (!change_log && !replicating && !rafting) || installed.null())
        return r;
    const leaf* l = installed.const_leaf();
    const key_options opts((int64_t) l->expiry_ms(), false, l->is_volatile(),
                           l->is_hashed(), l->is_compressed());
    const auto v = l->raw_value();
    if (change_log && !batching) {
        try {
            change_log->append_set(space_name(),
                                   std::string(unfiltered_key.chars(), unfiltered_key.size),
                                   std::string(v.chars(), v.size),
                                   (int64_t) opts.get_expiry(), opts.flags,
                                   (uint32_t) get_shard_number(),
                                   (uint32_t) space_shards.load(std::memory_order_relaxed),
                                   space_routing.load(std::memory_order_relaxed));
        } catch (...) {
            // the client gets an error, so the update can't stay: the same as a
            // refused SET - TODO 460
            undo_refused(unfiltered_key, was);
            throw;
        }
    }
    if (rafting && !raft_commit(aof::record_type::set, unfiltered_key, v, (int64_t) opts.get_expiry(),
                                opts.flags, was, false))
        return r;
    // after the log took it, so a refused update isn't sent - TODO 498
    if (replicating)
        replicate(aof::record_type::set, unfiltered_key, v, (int64_t) opts.get_expiry(), opts.flags);
    return r;
}

bool barch::shard::update_unlogged(value_type unfiltered_key, const std::function<node_ptr(const node_ptr &leaf)> &updater) {
    if (over_memory_limit()) {
        ++statistics::oom_avoided_inserts;
        throw_exception<std::runtime_error>("not enough memory");
    }
    // own the filtered bytes: the updater is caller supplied and the ordered path
    // below re-enters the tree, either of which could otherwise reuse a shared buffer
    std::string kbuf;
    auto key = s_filter_key(kbuf, unfiltered_key);
    cancel_flight(key);
    auto repl_updateresult = [&](const node_ptr &leaf) {
        auto value = updater(leaf);
        if (value.null()) {
            return value;
        }
        return value;
    };
    auto i = h.find(key_query{key});
    if (hash_only(key)){
        if (i != h.end()) {
            node_ptr old = logical_address{i->addr,this};
            bool hashed = old.cl()->is_hashed();
            if (!hashed)
                abort_with("no art caching allowed");
            node_ptr n = repl_updateresult(old);

            if (n == old) {
                wake_key(key);
                return false; // nothing to do
            }
            if (!n.null()) {
                // overwrite the existing slot in place (same key, same hash) and clear
                // tomb only once the replacement is ready - TODO 1173, 1174
                n.l()->set_hashed();
                erase_tomb(old.modify_leaf());
                auto slot = h.find(key_query{key});
                if (slot != h.end())
                    *slot = n;
                else
                    h.insert(n);
                old.free_from_storage();// ok if old is null - nothing will happen
                ++inserts;      // a modification for save_due - TODO 484
            }
            wake_key(key);
            return !n.null();
        }
        wake_key(key);
        return false;
    }
    node_ptr indexed;
    hashed_key saved;
    bool had = false;
    if (hybrid_active()) {
        auto hi = h.find(key_query{key});
        if (hi != h.end()) {
            saved = *hi;
            had = true;
            h.erase(hi);
        }
    }
    auto art_updater = [&](const node_ptr &leaf) {
        auto value = repl_updateresult(leaf);
        indexed = value;
        return value;
    };
    bool r = barch::update(this, key, art_updater);
    if (r)
        ++inserts;      // a modification for save_due - TODO 484
    if (hybrid_active()) {
        if (r && !indexed.null())
            hash_add_leaf(indexed);
        else if (!r && had)
            h.insert_unique(saved);
    }
    wake_key(key);
    return r;
}
bool barch::shard::evict(const leaf* l) {
    if (l->deleted()) return false;
    size_t before = size.load(std::memory_order_relaxed);
    if (l->is_hashed()) {
        auto i = h.find(key_query{l->get_key()});
        if (i != h.end()) { // we don't need to de-count delete ops here
            auto n = i->node(this);
            erase_tomb(n.l());
            h.erase(i);
            n.free_from_storage();
            return true;
        }
        // else ...

        return false;
    }
    if (hybrid_active())
        hash_unindex(l->get_key());
    art::erase(this, l->get_key(), [](const art::node_ptr &){});
    --statistics::delete_ops; // were not counting these deletes
    return size.load(std::memory_order_relaxed) < before;
}
/*
 * keys_evicted is counted here and not in evict() - TODO 535. Plain evict() is also how
 * defrag lifts a key out before putting it back, and how a refused write is
 * undone, and counting there made every key defrag moved an eviction.
 */
bool barch::shard::evict_logged(const leaf* l) {
    if (raft) {
        /*
         * A Raft space - TODO 610. An expired key is gone on every member at the
         * same moment, since its expiry is in the record, so each sweeps its own
         * without a log entry. Evicting a live key for memory is this node's
         * own decision and would leave the members holding different data, so
         * it isn't done.
         */
        if (!eviction_core::raft_may_evict(l->expired()))
            return false;
        if (!evict(l))
            return false;
        ++statistics::keys_evicted;
        return true;
    }
    /*
     * An open snapshot still sees a live key that memory takes - TODO 886. Without the
     * key's before-image a snapshot saw it in a RANGE and then missed it on a GET. An
     * expired key was gone for the snapshot too, so it needs none.
     */
    if (!l->expired()) {
        const auto lk = l->get_key();
        const std::string live(lk.chars(), lk.size);
        version_prior(value_type(live.data(), live.size()));
    }
    // an eviction on the primary is one on the replica too, or a replica with
    // more room keeps keys the primary no longer has - TODO 498
    const bool replicating = repl::capturing();
    if (!replicating)
        repl::note_unpublished();           // TODO 505
    if (!change_log && !replicating) {
        if (!evict(l))
            return false;
        ++statistics::keys_evicted;
        return true;
    }
    // the leaf is freed by the eviction, so the key is copied first. It's the
    // stored key with its terminator, which is what replay's remove filters to
    const auto k = l->get_key();
    const std::string key(k.chars(), k.size);
    if (!evict(l))
        return false;
    ++statistics::keys_evicted;
    if (replicating)
        replicate(aof::record_type::erase, value_type{key.data(), (unsigned) key.size()},
                  value_type{}, 0, 0);
    if (!change_log)
        return true;
    try {
        change_log->append_erase(space_name(), key, (uint32_t) get_shard_number(),
                                 (uint32_t) space_shards.load(std::memory_order_relaxed),
                                 space_routing.load(std::memory_order_relaxed));
    } catch (const std::exception& e) {
        /*
         * Unlike a DEL, an eviction can't be refused and put back: it's what
         * keeps the space under max_memory. So the key stays gone, and a restart
         * will bring it back. Said once per run of failures rather than once per
         * key, since a full log refuses every one of them.
         */
        if (unlogged_evictions.fetch_add(1, std::memory_order_relaxed) == 0)
            barch::err({"the change log refused an eviction, so a restart will bring evicted"
                        " keys back until it takes them again -", e.what()});
        return true;
    }
    unlogged_evictions.store(0, std::memory_order_relaxed);
    return true;
}
bool barch::shard::evict(value_type unfiltered_key) {
    size_t before = size.load(std::memory_order_relaxed);

    std::string kbuf;
    auto key = s_filter_key(kbuf, unfiltered_key);
    node_ptr old = from_unordered_set(key);
    if (!old.null()) {
        auto n = old;
        leaf *dl = n.modify_leaf();
        if (dl->is_hashed()) {
            erase_tomb(dl);
            h.erase(key_query{key});
            n.free_from_storage();
            return true;
        }
    }
    if (hybrid_active())
        hash_unindex(key);
    --statistics::delete_ops; // were not counting these deletes
    art::erase(this, key, [](const art::node_ptr &){});
    return size.load(std::memory_order_relaxed) < before;

}
bool barch::shard::tree_remove(value_type key, const NodeResult &fc) {
    auto sbef = size.load(std::memory_order_relaxed);
    ++deletes;
    if (hybrid_active())
        hash_unindex(key);
    art::erase(this, key, fc);
    return sbef < size.load(std::memory_order_relaxed);
}

void barch::shard::tree_insert_tomb(const key_options &options, value_type key) {
    insert_tomb(options, key, false);
}

/*
 * An empty leaf with the tomb flag, counted once - TODO 1141. The leaf is found
 * again by its key. Callers used to mark last_leaf_added, which hash_insert didn't
 * set for a new leaf, so a DEL in an unordered space marked some other key's leaf.
 * Writing over a tomb takes it off the count first, so this never counts twice.
 */
void barch::shard::insert_tomb(const key_options &options, value_type key, bool in_hash) {
    node_ptr n;
    if (in_hash) {
        hash_insert(options, key, {}, true, [](const node_ptr&) {});
        n = from_unordered_set(key);
    } else {
        tree_insert(options, key, {}, true, [](const node_ptr&) {});
        n = art::search(this, key);
    }
    if (n.null() || !n.is_leaf)
        throw_exception<std::runtime_error>("tombstone not added");
    mark_tomb(n.l());
}

/** the other half of TODO 355: one place, one record, on success only */
bool barch::shard::remove(value_type unfiltered_key, const NodeResult &fc) {
    // deleted here already: the source's key stays hidden, and this is no delete - TODO 701
    if (sources()) {
        const auto mine = raw_leaf(unfiltered_key);
        if (!mine.null() && mine.cl()->is_tomb())
            return false;
    }
    lock_check(unfiltered_key);         // another transaction's locked key - TODO 719
    tx_prior(unfiltered_key);           // what it read, for COMMITTX - TODO 755
    version_prior(unfiltered_key);      // for the open snapshots - TODO 701
    const bool rafting = raft_writing();
    // gathered for a batch, it isn't a write here until the batch commits - TODO 665
    const bool logging = change_log && !raft_batching();
    prior_state was;
    if (change_log || rafting)
        was = local_state(unfiltered_key);
    const bool ok = remove_unlogged(unfiltered_key, fc);
    if (ok && logging) {
        try {
            change_log->append_erase(space_name(),
                                     std::string(unfiltered_key.chars(), unfiltered_key.size),
                                     (uint32_t) get_shard_number(),
                                     (uint32_t) space_shards.load(std::memory_order_relaxed),
                                     space_routing.load(std::memory_order_relaxed));
        } catch (...) {
            // same as a refused SET: a DEL the log didn't take didn't happen
            undo_refused(unfiltered_key, was);
            throw;
        }
    }
    if (ok && rafting && !raft_commit(aof::record_type::erase, unfiltered_key, value_type{}, 0, 0, was))
        return ok;
    if (ok) {
        if (repl::capturing())
            replicate(aof::record_type::erase, unfiltered_key, value_type{}, 0, 0);
        else
            repl::note_unpublished();       // TODO 505
        if (auto* ix = index_to.load(std::memory_order_acquire))
            ix->changed(unfiltered_key, true);
    }
    return ok;
}

bool barch::shard::remove_unlogged(value_type unfiltered_key, const NodeResult &fc) {
    ++deletes;
    size_t before = size.load(std::memory_order_relaxed);
    // this one matters most: key stays live across dependencies->search(key), which
    // filters again, and is still used afterwards by h.erase and the tree paths
    std::string kbuf;
    auto key = s_filter_key(kbuf, unfiltered_key);
    cancel_flight(key);
    struct wake_on_exit {
        shard* s;
        std::string k;
        ~wake_on_exit() { s->call_unblock(k); }
    } wake{this, std::string(key.chars(), key.size)};
    node_ptr old = from_unordered_set(key);
    if (!old.null() && old.cl()->is_hashed()) {
        if (auto src = sources()) {
            // check if exists and insert tombstone else continue with normal erase
            auto dep = through_source(src, key);
            if (!dep.null()) {
                if (old.cl()->is_tomb())
                    return false;   // already deleted here
                fc(old);
                insert_tomb({}, key, true);
                return true;
            }
        }
        auto n = old;
        leaf *dl = n.modify_leaf();
        fc(n);
        erase_tomb(dl);
        h.erase(key_query{key});
        n.free_from_storage();

        return true;
    }
    if (hybrid_active())
        hash_unindex(key);
    /*
     * In a transaction's overlay a removed key is always a tomb, never an erase - TODO
     * 755. The leaf is how COMMITTX finds the key was read, so it stays until the end,
     * and a tomb over a key missing beneath reads the same as nothing. It's read through
     * first when the overlay doesn't have it yet; the read keeps a copy here.
     */
    if (auto* log = tx_reading(); log && log->overlays(this)) {
        if (auto src = sources()) {
            auto mine = art::search(this, key);
            if (mine.null()) {
                through_source(src, key);
                mine = art::search(this, key);
            }
            if (mine.null() || !mine.is_leaf || mine.cl()->is_tomb())
                return false;
            fc(mine);
            tree_insert_tomb({}, key);
            return true;
        }
    }
    if (auto src = sources()) {
        // check if exists and insert tombstone else continue with normal erase
        auto dep = through_source(src, key);
        if (!dep.null()) {
            fc(dep);
            // where a read looks: an unordered space keeps a plain key's tomb in
            // the hash. It went to the tree, and reads went past it - TODO 1141
            insert_tomb({}, key, hash_only(key));
            return true;
        }
    } // else continue

    art::erase(this, key, fc);
    return size.load(std::memory_order_relaxed) < before;
}

int barch::shard::range(art::value_type key, art::value_type key_end, CallBack cb, void *data) {
    return art::range(this, key, key_end, cb, data);
}

int barch::shard::range(art::value_type unused(key), art::value_type unused(key_end), LeafCallBack unused(cb)) {
    //return art::range(this, key, key_end, cb);
    return -1;
}
node_ptr barch::shard::make_leaf(value_type key, value_type v, key_options opts ) {
    return tree_make_leaf(key, v, opts);
}
node_ptr barch::shard::make_leaf(value_type key, value_type v, leaf::ExpiryType ttl , bool is_volatile, bool is_compressed ) {
    return tree_make_leaf(key, v, ttl, is_volatile, is_compressed);
}

bool barch::shard::remove(value_type key) {

    return this->remove(key, [](const node_ptr &) {});
}
barch::shard_ptr barch::shard::sources() {
    return load_dependencies();
}
uint64_t barch::shard::bytes_in_free_list() {
    return get_nodes().get_bytes_in_free_list() + get_leaves().get_bytes_in_free_list();
}
barch::shard_ptr barch::shard::load_dependencies() const {
    if (!has_dependencies.load(std::memory_order_acquire)) return nullptr;
#if BARCH_HAS_ATOMIC_SHARED_PTR
    return dependencies.load(std::memory_order_acquire);
#else
    return std::atomic_load_explicit(&dependencies, std::memory_order_acquire);
#endif
}

/* publish, then walk the chain from a local copy - see TODO 312 */
void barch::shard::set_dependencies(const shard_ptr& source) {
#if BARCH_HAS_ATOMIC_SHARED_PTR
    dependencies.store(source, std::memory_order_release);
#else
    std::atomic_store_explicit(&dependencies, shard_ptr(source), std::memory_order_release);
#endif
    has_dependencies.store(source != nullptr, std::memory_order_release);
}

void barch::shard::depends(const std::shared_ptr<abstract_shard> & source) {

    set_dependencies(source);
    auto current = this->shared_from_this();
    auto test = source;
    while (test && test != current) {
        test = test->sources();
    }
    if (test == current) {
        set_dependencies(nullptr);
        throw_exception<std::invalid_argument>("cannot have cyclic dependencies");
    }
}

void barch::shard::release(const std::shared_ptr<abstract_shard> & unused(source)) {
    set_dependencies(nullptr);
}

art::node_ptr barch::shard::raw_lower_bound(art::value_type key) {
    return art::lower_bound(this, key);
}

art::node_ptr barch::shard::raw_lower_bound(art::trace_list &trace, art::value_type key) {
    return art::lower_bound(trace, this, key);
}

void barch::shard::glob(const keys_spec &spec, value_type pattern, bool value, const std::function<bool(const leaf &)> &cb)  {
    auto src = sources();
    if (!src) {
        art::glob(this, spec, pattern, value, cb);
        return;
    }
    /*
     * Through a chain - TODO 701: each level's matches, but only the keys no level above
     * it has, a tomb there included, and no tombs. It used to hand out the source's and
     * then this shard's, so a key changed here was listed twice and a deleted one still.
     */
    heap::vector<shard_ptr> levels;
    for (shard_ptr s = shared_from_this(); s; s = s->sources())
        levels.push_back(s);
    // inside a transaction, its snapshot's layers between it and its source - TODO 701
    if (auto* log = tx_reading()) {
        heap::vector<shard_ptr> layers;
        log->layers_under(this, layers);
        levels.insert(levels.begin() + 1, layers.begin(), layers.end());
    }
    /*
     * art::glob runs this callback on several iterate_pages workers at once, so the flag
     * they all write is atomic - TODO 780. As a plain bool two workers that matched wrote
     * it together. Once one of them is told to stop, the others stop too.
     */
    std::atomic<bool> going{true};
    /*
     * A look in a level above needs its latch - TODO 1157. Defrag lifts a tomb out and
     * puts it back under the write latch, so a look without it could miss the tomb and
     * list a deleted key, or read a node being freed. A level the caller holds already,
     * as in a transaction, is left alone: a worker's read lock would queue behind a
     * waiting writer, which waits for the caller - TODO 825. The caller stays in here
     * until the workers are done, so its hold covers them.
     */
    heap::vector<char> held;
    for (const auto& level : levels)
        held.push_back(level->get_latch().held_shared_by_this_thread() ? 1 : 0);
    auto has = [&](size_t j, value_type key) -> bool {
        if (held[j])
            return levels[j]->is_present(key);
        std::shared_lock guard(levels[j]->get_latch());
        return levels[j]->is_present(key);
    };
    for (size_t i = 0; i < levels.size() && going.load(std::memory_order_relaxed); ++i) {
        auto* level = dynamic_cast<barch::shard*>(levels[i].get());
        if (!level)
            continue;
        art::glob(level, spec, pattern, value, [&](const leaf& l) -> bool {
            if (!going.load(std::memory_order_relaxed))
                return false;
            if (l.is_tomb())
                return true;
            for (size_t j = 0; j < i; ++j)
                if (has(j, l.get_key()))
                    return true;
            if (cb(l))
                return true;
            going.store(false, std::memory_order_relaxed);
            return false;
        });
    }
}

void barch::shard::raw_leaves(const std::function<void(const leaf&)>& cb) {
    get_leaves().iterate_pages([&cb](size_t s, size_t, auto& data) {
        if (s == 0) return;
        page_iterator(data, s, [&cb](const leaf *l, uint32_t) {
            if (!l->deleted()) cb(*l);
            return true;
        });
    });
}

art::node_ptr barch::shard::raw_leaf(value_type unfiltered_key) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    if (hash_only(key)) {
        return from_unordered_set(key);
    }
    if (hybrid_active()) {
        auto n = from_unordered_set(key);
        if (!n.null()) return n;
    }
    return art::search(this, key);
}

/*
 * The leaf an in-place write starts from - TODO 737. This shard's own, or on a shard
 * over a source (a transaction's overlay, DEPENDS) with nothing here yet, the one
 * beneath, read the way GET reads it: through_source tells a transaction's read log, so
 * COMMITTX checks it, and keeps a copy in the overlay. `mine` is false when the leaf
 * handed back isn't this shard's, so it can only be copied, not written into. A tomb
 * here is a delete and is handed back as it is.
 */
art::node_ptr barch::shard::leaf_to_change(value_type key, bool& mine) {
    mine = true;
    node_ptr n = raw_leaf(key);
    if (!n.null())
        return n;
    auto src = sources();
    if (!src)
        return n;
    n = through_source(src, key);
    if (n.null())
        return n;
    /*
     * through_source may have kept a copy here, a transaction's first read. A live one is
     * written as a second write would be, in place - TODO 917. Rebuilding it and inserting
     * it again was two more copies of the value.
     */
    auto here = raw_leaf(key);
    if (!here.null() && here.is_leaf && !here.const_leaf()->is_tomb() && !here.const_leaf()->expired())
        return here;
    mine = !here.null() && here.is_leaf && n.is_leaf && here.const_leaf() == n.const_leaf();
    return n;
}

bool barch::shard::setBufferAt(value_type unfiltered_key, value_type buf, size_t offset) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    const size_t need = offset + buf.size;
    if (key.size + need > (size_t) maximum_allocation_size)
        return false;

    bool mine = true;
    node_ptr n = leaf_to_change(key, mine);
    const leaf* cl = (!n.null() && n.is_leaf) ? n.const_leaf() : nullptr;
    const bool tomb = cl && cl->is_tomb() && !cl->expired();
    const bool live = cl && !cl->is_tomb() && !cl->expired();

    /*
     * In place only when nothing else has to hear of the write. Written straight into
     * the value, it skips everything opt_insert does: Raft (TODO 662, where the first
     * write to a key reached every member and the rest only this one), and also the
     * change log, replication, the index, another transaction's lock on the key and
     * the open snapshots' versions (TODO 737), so a transaction that had read the key
     * committed over it without a conflict. And only in this shard's own leaf, never
     * one beneath it.
     */
    auto* versions = versions_at.load(std::memory_order_acquire);
    const bool quiet = !raft && !change_log && !repl::capturing() && !index_to.load(std::memory_order_acquire)
                       && !(versions && versions->versioning());
    if (live && mine && quiet && !cl->is_compressed() && cl->val_len() >= need) {
        lock_check(unfiltered_key);     // another transaction's locked key - TODO 719
        tx_prior(unfiltered_key);       // what a transaction read here, before it changes - TODO 755
        if (buf.size)
            memcpy(n.l()->val() + offset, buf.bytes, buf.size);
        last_leaf_added = n;
        ++statistics::keys_replaced;
        ++statistics::set_ops;
        wake_key(key);
        return true;
    }

    if (need == 0 && !live && !tomb)
        return true;

    thread_local heap::vector<uint8_t> s;
    s.clear();
    if (live) {
        auto ov = leaf_state::value(cl, n);
        ov.append_to(s);    // insert() was a byte loop, 44% of a 128 KiB row write - TODO 917
    }
    if (need > s.size())
        s.resize(need, 0);
    if (buf.size)
        memcpy(s.data() + offset, buf.bytes, buf.size);

    art::key_options opts;
    if (live)
        opts = cl->options();
    opts.set_compressed(false);
    value_type written{s.data(), s.size()};
    if (!fits_in_leaf(key.size, written.size))
        return false;
    opt_insert(opts, key, written, true, [](const node_ptr&) {});
    return true;
}

std::pair<art::value_type, bool> barch::shard::getBufferAt(value_type unfiltered_key, size_t offset) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    node_ptr n = raw_leaf(key);
    if (n.null() || !n.is_leaf)
        return {{}, false};
    auto cl = n.const_leaf();
    if (cl->is_tomb() || cl->expired() || cl->is_compressed())
        return {{}, false};
    auto v = cl->raw_value();
    if (offset > v.size)
        return {{}, false};
    return {{v.bytes + offset, v.size - offset}, true};
}

barch::abstract_shard::incr_result barch::shard::incrIntAt(value_type unfiltered_key, size_t offset,
                                                          int width, int64_t by, int64_t init,
                                                          int64_t& out) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    bool found = false;
    int64_t was = 0;
    bool mine = true;
    node_ptr n = leaf_to_change(key, mine);
    const leaf* cl = (!n.null() && n.is_leaf) ? n.const_leaf() : nullptr;
    if (cl && !cl->is_tomb() && !cl->expired()) {
        auto v = leaf_state::value(cl, n);
        if (v.size >= offset + (size_t) width) {
            uint64_t u = 0;
            for (int i = 0; i < width; ++i)
                u |= (uint64_t) v.bytes[offset + i] << (8 * i);
            was = width == 4 ? (int64_t) (int32_t) (uint32_t) u : (int64_t) u;
            found = true;
        }
    }
    // memcached's rule: nothing there means the answer is init, with by not added
    int64_t sum = init;
    if (found) {
        if ((by > 0 && was > INT64_MAX - by) || (by < 0 && was < INT64_MIN - by))
            return incr_result::overflow;
        sum = was + by;
    }
    if (width == 4 && (sum < INT32_MIN || sum > INT32_MAX))
        return incr_result::overflow;
    uint8_t tmp[8]{};
    for (int i = 0; i < width; ++i)
        tmp[i] = (uint8_t) ((uint64_t) sum >> (8 * i));
    if (!setBufferAt(unfiltered_key, {tmp, (size_t) width}, offset))
        return incr_result::too_large;
    out = sum;
    return incr_result::ok;
}

void barch::shard::insert_cached_miss(value_type unfiltered_key, uint64_t ttl_ms) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    // read under the latch, not by the caller before it - TODO 1130
    const bool hashed = hash_only(key);

    node_ptr existing = hashed ? from_unordered_set(key) : (hybrid_active() ? from_unordered_set(key) : art::search(this, key));
    if (existing.null() && hybrid_active() && !hashed)
        existing = art::search(this, key);
    const bool was_tomb = !existing.null() && existing.cl()->is_tomb();
    const bool valid_tomb = was_tomb && !existing.cl()->expired();
    const bool live = !existing.null() && !existing.cl()->is_tomb() && !existing.cl()->expired();
    if (live) {
        wake_key(key);
        return;
    }
    if (valid_tomb && ttl_ms && existing.cl()->is_expiry()) {
        existing.l()->set_expiry(art::now() + static_cast<leaf::ExpiryType>(ttl_ms));
        wake_key(key);
        return;
    }
    if (valid_tomb && !ttl_ms && !existing.cl()->is_expiry()) {
        wake_key(key);
        return;
    }

    art::key_options opts;
    opts.set_keep_ttl(false);
    opts.set_hashed(hashed);
    if (ttl_ms)
        opts.set_expiry(art::now() + static_cast<int64_t>(ttl_ms));
    art::value_type empty{};
    if (hashed)
        hash_insert(opts, key, empty, true, [](const node_ptr&) {});
    else
        tree_insert(opts, key, empty, true, [](const node_ptr&) {});
    node_ptr n = hashed ? from_unordered_set(key) : (hybrid_active() ? from_unordered_set(key) : art::search(this, key));
    if (n.null() && !hashed)
        n = last_leaf_added;
    if (n.null()) {
        wake_key(key);
        return;
    }
    // the insert may have taken a tomb off the count, so mark the leaf as it is now
    mark_tomb(n.l());
    wake_key(key);
}

void barch::shard::cancel_flight(value_type key) {
    // nearly always none, and the key copy below cost every write a malloc - TODO 853
    if (flights.empty())
        return;
    std::string k(key.chars(), key.size);
    auto it = flights.find(k);
    if (it == flights.end())
        return;
    it->second->cancel_if_pending();
}

void barch::shard::fail_foreign(const char* msg, heap::vector<abstract_session_ptr>& sessions) {
    for (auto& [k, fl] : flights) {
        fl->settle_failed(msg);
    }
    for (auto& [k, vec] : blocked_sessions) {
        sessions.insert(sessions.end(), vec.begin(), vec.end());
        statistics::blocked_keys -= (int64_t) vec.size();
    }
    blocked_sessions.clear();
}

bool barch::shard::is_present(value_type unfiltered_key) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    if (hash_only(key)) {
        auto n = from_unordered_set(key);
        return !n.null();
    }
    if (hybrid_active()) {
        auto n = from_unordered_set(key);
        if (!n.null()) return true;
    }

    auto r = art::search(this, key);
    return !r.null();
}


void barch::shard::prefetch_search(value_type unfiltered_key, unsigned stage) const {
    // the ART is not prefetched yet. its top levels stay in cache anyway
    if (opt_ordered_keys && !hybrid_active()) return;
    std::string kbuf;
    value_type key;
    try {
        key = s_filter_key(kbuf, unfiltered_key);
    } catch (std::exception&) {
        // search() refuses the same key, and says why
        return;
    }
    key_query q{key};
    if (stage == 0) h.prefetch_slots(q);
    else if (stage == 1) h.prefetch_leaves(q);
    else h.prefetch_insert(q);
}
/*
 * What a read sees of a leaf this shard holds: nothing for a tomb, and nothing for a
 * key past its expiry - TODO 980. Expiry was only enforced by the sweep in
 * maintenance, which samples keys at random, so until it got to one an overdue key
 * still answered GET and EXISTS and PTTL said 0. An overdue key here still shadows
 * the source beneath, as it would have the moment before it lapsed.
 */
static art::node_ptr visible(const art::node_ptr& n) {
    if (n.null())
        return nullptr;
    if (!n.cl()->live())
        return nullptr;
    return n;
}

art::node_ptr barch::shard::search(value_type unfiltered_key) {
    std::string kbuf;
    value_type key = s_filter_key(kbuf, unfiltered_key);
    // the set takes its own seeded hash, never the routing hash a caller has - TODO 912

    if (hash_only(key)) {
        auto n = from_unordered_set(key);
        // a key this shard doesn't hold is the source's, as in the tree below.
        // EXISTS on a DEPENDS space missed every plain key of the source - TODO 1142
        if (n.null()) {
            if (auto src = sources())
                return through_source(src, key);
            return nullptr;
        }
        return visible(n);
    }
    if (hybrid_active()) {
        auto n = from_unordered_set(key);
        if (!n.null())
            return visible(n);
    }

    auto r = art::search(this, key);
    if (r.null()) {
        if (auto src = sources()) {
            r = through_source(src, key); // this can recurse down
            if (!r.null()) {
                return r;
            }
        }
        // this used to null last_leaf_added and return it, which returns the same
        // nullptr but writes a shard member from the read path - two GETs missing
        // at once raced on it, and it also threw away the leaf an insert had left
        // there for raw_last_added(). See TODO 214.
        // TODO: retrieve if pull is enabled
        return nullptr;
    }
    return visible(r);
}
art::node_ptr barch::shard::raw_minimum() const {
    auto src = load_dependencies();
    auto dmin = src ? src->raw_minimum() : nullptr;
    auto tmin = art::minimum(this);
    if (dmin.is_leaf && tmin.is_leaf) {
        if (dmin.cl()->get_key() < tmin.cl()->get_key()) {
            return dmin;
        }
        return tmin;
    }
    if (dmin.is_leaf) return dmin;
    return tmin;

}
art::node_ptr barch::shard::raw_maximum() const {
    auto src = load_dependencies();
    auto dmax = src ? src->raw_maximum() : nullptr;
    auto tmax = art::maximum(this);
    if (dmax.is_leaf && tmax.is_leaf) {
        if (dmax.cl()->get_key() < tmax.cl()->get_key()) {
            return dmax;
        }
        return tmax;
    }
    if (dmax.is_leaf) {
        return dmax;
    }
    return tmax;
}
void barch::shard::queue_consume() {
}

/**
 * just return the size
 */
uint64_t shard_size(barch::shard *s) {
    ++statistics::size_ops;
    try {
        if (s == nullptr)
            return 0;
        return s->get_size();
    } catch (std::exception &e) {
        barch::err({e.what(), __FILE__, __LINE__});
        ++statistics::exceptions_raised;
    }
    return 0;
}

barch::shard::~shard() {
    for (auto& [k, vec] : blocked_sessions)
        statistics::blocked_keys -= (int64_t) vec.size();
    shard::blocked_sessions.clear();
    // Subtract any remaining owned counters when a shard is destroyed without _clear()
    // (KSPACE DROP or non-pooled scratch shard) - TODO 1221.
    release_owned_stats();
    /*
     * A dropped space's files went at the drop. What is under the name now is a late
     * write of its own, or a new space's if the name was opened since - TODO 945.
     */
    if (opt_drop_on_release && (!dropped_by_name
            || drop_core::deletes_at_release(opens_at_drop, opens_since_drop(space_name())))) {
        delete_files();
    }

}

void barch::shard::delete_files() {
    this->get_leaves().delete_files(EXT);
    this->get_nodes().delete_files(EXT);
}

void barch::shard::merge(merge_options options) {
    merge(sources(), options);
}
/**
 * True when some reader takes this leaf's value as stored and never
 * decompresses it. Such a leaf must never be compressed.
 */
static bool read_raw(const barch::leaf *l) {
    auto k = l->get_key();
    // a meta key is read by barch itself, and the dictionary can't be compressed
    // with itself - TODO 527
    if (k.size && art::is_meta_lead(k.bytes[0])) return true;
    // container entries (sorted sets, hashes, lists) are read by their own APIs.
    // Those read the value raw: member_score, ZSCAN, ZREM by score key. A
    // compressed entry gave wrong ZINTER scores and garbage ZSCAN bytes - TODO 1098
    if (k.size && art::is_container_lead(k.bytes[0])) return true;
    // a function's source is read raw by whatever loads it (read_source, GETF, sync),
    // and it's small and read on every load, so it stays as SETF stored it - TODO 767
    if (barch::functions::is_function_key(k)) return true;
    // hash values are stored as given; the compression path is for plain keys.
    // hash_api.cpp:647 says so and the read paths there do not decompress.
    if (l->is_hashed()) return true;
    return false;
}

void barch::shard::merge(const shard_ptr& into, merge_options options, const merge_route& route) {
    if (!into) return;
    auto &lc = get_leaves();
    // two spaces, two dictionaries: decompress with the source's and compress
    // with the destination's, or the destination stores bytes it cannot read
    const std::string from_space = this->name;
    const std::string to_space = into->space_name();

    lc.iterate_pages([&into, &route, options, &from_space, &to_space](size_t s, size_t , auto& data) {
        page_iterator(data, s, [&](const leaf *l, uint32_t ) {
            // the target's shard for this key, when its layout isn't this space's - TODO 718
            const shard_ptr to = route ? route(l->get_key()) : into;
            if (l->is_tomb()) {
                to->remove(l->get_key());
                return true;
            }
            /*
             * TODO 451. This used to insert l->get_value() whatever it had worked
             * out, with the compressed flag changed to match the recoding it had
             * thrown away. And it only recoded when asked, which nothing asked
             * for, so a compressed value went across as it was and the target
             * read it with its own dictionary: every one came back as a
             * decompression error. A compressed value moving to another space
             * is always decoded with the source's dictionary now, and encoded
             * with the target's when COMPRESS asks. The dictionary answers with
             * a view into a buffer it reuses, so the bytes are copied out.
             */
            std::string plain, packed;
            art::key_options opts;
            try {
                // the source's TTL, never the target's old one - TODO 1132
                opts = barch::carried(l, from_space, to_space, plain, options.is_decompress());
            } catch (const std::exception&) {
                // no way to read it. It used to go across as it was, which the
                // target certainly can't read; now it stays behind - TODO 1132
                barch::err({"merge could not decompress a value from", from_space});
                return true;
            }
            art::value_type v{plain};
            // a leaf some reader takes raw stays raw - TODO 1098
            if (!opts.is_compressed() && options.is_compressed() && !read_raw(l)) {
                auto vcomp = dictionary::compress(to_space, v);
                if (!vcomp.empty()) {
                    packed.assign(vcomp.chars(), vcomp.size);
                    v = art::value_type{packed};
                    opts.set_compressed(true);
                }
            }
            to->insert(opts, l->get_key(), v, true, [](node_ptr){});
            return true;
        });
    });
}
void barch::shard::load_hash() {
    auto &lc = get_leaves();
    size_t encountered = 0;
    scratch::set<std::string> misfiled;   // TODO 1134, see below

    lc.iterate_pages([this,&encountered,&misfiled](size_t s, size_t page, auto& data) {
        page_iterator(data, s, [page,this,&encountered,&misfiled](const leaf *l, uint32_t pos) {

            if (l->is_tomb()) {
                count_loaded_tomb(l);
            }
            // a loaded leaf never went through make_leaf - TODO 843, 1127
            if (l->is_expiry())
                expiry_seen.store(true, std::memory_order_relaxed);
            {
                const auto k = l->get_key();
                art::note_key_lead(k.bytes, k.size);
            }

            if (l->is_hashed()) {

                logical_address lad{page,pos,this};

                h.insert_unique(lad); // only possible because we know all keys are unique or should be at least
                ++encountered;
                const auto k = l->get_key();
                if (k.size && art::is_container_lead(k.bytes[0]) && !old_hash_layout())
                    misfiled.insert(std::string(k.chars(), k.size));
            }
            return true;
        });
    });

    if (encountered != h.size()) {
        abort_with("hashed keys where not unique");
    }
    if (h.size() > 0) {
        opt_ordered_keys = false;
    }
    if (!misfiled.empty())
        refile_hashed_containers(misfiled);
    if (hybrid_active())
        rebuild_hybrid_index();
    if (log_loading_messages == 1)
        log({"loaded hash [",lc.get_name(),"] keys:",h.size(),", bytes per key:",sizeof(hashed_key)});
}
/**
 * Moves container keys from the hash to the tree - TODO 1134.
 *
 * Before TODO 1130 a script field write set the hashed flag, so a save from
 * then can hold a container key in an unordered space's hash. Reads look for
 * container keys in the tree and missed it.
 *
 * Each key keeps its value, expiry, volatile and compressed flags, and a tomb
 * stays a tomb. When the tree has the same key too, the tree's copy stays:
 * every write since TODO 1130 goes to the tree, so it is the newer one.
 */
static void count_range_move() {
    // a rebalance is not user traffic. Left counted it would show up as a delete and an
    // insert that no client asked for, and the key count would look like it grew
    --statistics::insert_ops;
    --statistics::new_keys_added;
    --statistics::delete_ops;
    ++statistics::range_shard_keys_moved;
}

uint64_t barch::leaf_state::tx_hash_of(const art::leaf& l, const std::string& space) {
    if (!l.live())
        return tx_hash(false, {}, 0);
    const auto v = value(&l, space);
    return tx_hash(true, v, (int64_t) l.expiry_ms());
}

uint64_t barch::leaf_state::tx_hash_of(const art::node_ptr& n) {
    if (n.null() || !n.is_leaf)
        return tx_hash(false, {}, 0);
    return tx_hash_of(*n.const_leaf(), art::space_of(n));
}

void barch::leaf_state::fill_record(const art::leaf& l, const std::string& space, aof::record& r) {
    const auto k = l.get_key();
    r.key.assign(k.chars(), k.size);
    if (!l.live()) {
        r.type = aof::record_type::erase;
        r.value.clear();
        r.expiry_ms = 0;
        r.options = 0;
        return;
    }
    const auto v = value(&l, space);
    r.type = aof::record_type::set;
    r.value.assign(v.chars(), v.size);
    r.expiry_ms = (int64_t) l.expiry_ms();
    r.options = art::key_options(r.expiry_ms, false, l.is_volatile(), l.is_hashed(), false).flags;
}

art::node_ptr barch::leaf_state::with_expiry(alloc_pair& ap, const art::node_ptr& n,
                                             art::leaf::ExpiryType ttl) {
    if (n.null()) return n;
    const auto* l = n.const_leaf();
    return art::make_leaf(ap, l->get_key(), l->raw_value(), ttl, l->is_volatile(), l->is_compressed());
}

bool barch::leaf_state::set_compressed(abstract_shard& dst, art::value_type key, bool compress) {
    auto& sh = static_cast<shard&>(dst);
    auto n = sh.raw_leaf(key);
    if (n.null() || !n.is_leaf) return false;
    // peek_leaf: storage changes do not count as a user read for eviction - DONE 297.
    const art::leaf* cl = n.peek_leaf();
    if (!cl->live()) return false;
    // Container, meta, and function leaves stay uncompressed; unordered plain keys
    // are allowed - TODO 1176.
    if (key.size && (art::is_meta_lead(key.bytes[0]) || art::is_container_lead(key.bytes[0])
                     || key.bytes[0] == art::tfunction))
        return false;
    if (cl->is_compressed() == compress) return false;

    auto v = cl->raw_value();
    art::value_type out;
    if (compress) {
        out = dictionary::compress(art::space_of(n), v);
        if (out.empty() || out.size >= v.size) return false;
    } else {
        out = dictionary::decompress(art::space_of(n), v);
        if (out.empty()) return false;
    }

    barch::work::need(out.size);
    heap::vector<uint8_t> held(out.bytes, out.bytes + out.size);
    const bool in_hash = cl->is_hashed();
    art::key_options options;
    options.set_keep_ttl(false);
    options.set_expiry(cl->expiry_ms());
    options.set_volatile(cl->is_volatile());
    options.set_compressed(compress);
    auto fc = [](const node_ptr&) {};
    if (in_hash)
        sh.hash_insert(options, key, {held.data(), (unsigned) held.size()}, true, fc);
    else
        sh.tree_insert(options, key, {held.data(), (unsigned) held.size()}, true, fc);
    --statistics::insert_ops;   // not a user insert
    if (compress)
        statistics::value_bytes_compressed += v.size - held.size();
    return true;
}

void barch::leaf_state::reinsert(shard& dst, const art::leaf& l, bool keep_hash_placement) {
    auto fc = [](const node_ptr&) {};
    key_options options;
    options.set_keep_ttl(false);
    options.set_expiry(l.expiry_ms());
    options.set_volatile(l.is_volatile());
    const bool in_hash = keep_hash_placement && l.is_hashed();
    if (l.is_tomb()) {
        dst.insert_tomb(options, l.get_key(), in_hash);
        return;
    }
    options.set_compressed(l.is_compressed());
    if (in_hash)
        dst.hash_insert(options, l.get_key(), l.raw_value(), true, fc);
    else
        dst.tree_insert(options, l.get_key(), l.raw_value(), true, fc);
}

void barch::leaf_state::move_from_end(const shard_ptr& from, const shard_ptr& to,
                                      size_t count, bool from_top,
                                      size_t batch_bytes, size_t& moved) {
    auto* src = static_cast<shard*>(from.get());
    auto* dst = static_cast<shard*>(to.get());
    auto fc = [](const node_ptr&) {};
    if (!from_top) {
        heap::vector<uint8_t> raw;
        while (moved < count) {
            auto n = art::minimum(src);
            if (!n.is_leaf) break;
            const leaf* l = n.const_leaf();
            if (!l) break;
            l->copy_to(raw);
            const leaf* copy = leaf::from_bytes(raw.data());
            reinsert(*dst, *copy, false);
            try {
                src->tree_remove(copy->get_key(), fc);
            } catch (...) {
                try { dst->tree_remove(copy->get_key(), fc); } catch (...) {}
                throw;
            }
            count_range_move();
            ++moved;
        }
        return;
    }
    leaf_batch batch;
    while (moved < count) {
        batch.clear();
        art::raw_iterator it(from);
        if (!it.last()) break;
        for (; it.ok() && moved + batch.count() < count && batch.byte_size() < batch_bytes; it.previous()) {
            const leaf* l = it.l();
            if (!l) break;
            batch.push(l);
        }
        if (batch.empty()) break;
        size_t inserted = 0;
        try {
            for (size_t i = batch.count(); i-- > 0; ) {
                reinsert(*dst, *batch.at(i), false);
                ++inserted;
            }
        } catch (...) {
            for (size_t i = 0; i < inserted; ++i)
                dst->tree_remove(batch.at(batch.count() - 1 - i)->get_key(), fc);
            throw;
        }
        for (size_t i = 0; i < batch.count(); ++i) {
            src->tree_remove(batch.at(i)->get_key(), fc);
            count_range_move();
            ++moved;
        }
    }
}

void barch::leaf_state::move_routed(const heap::vector<shard_ptr>& shards,
                                    const std::function<size_t(art::value_type)>& dest_of,
                                    size_t batch_bytes,
                                    size_t& moved) {
    struct route_move {
        size_t src;
        size_t dst;
    };
    auto fc = [](const node_ptr&) {};
    leaf_batch batch;
    heap::vector<route_move> moves;
    size_t start_shard = 0;
    while (start_shard < shards.size()) {
        batch.clear();
        moves.clear();
        bool capped = false;
        size_t s = start_shard;
        for (; s < shards.size(); ++s) {
            auto* src = static_cast<shard*>(shards[s].get());
            // Walk src's own leaves only (ignoring pull sources).
            auto first = art::minimum(src);
            if (!first.is_leaf) continue;
            for (art::raw_iterator i(shards[s], first.cl()->get_key()); i.ok(); i.next()) {
                const leaf* l = i.l();
                if (!l) continue;
                const size_t dst_idx = dest_of(l->get_key());
                if (dst_idx == s) continue;
                batch.push(l);
                moves.push_back({s, dst_idx});
                if (batch.byte_size() >= batch_bytes) {
                    capped = true;
                    break;
                }
            }
            if (capped) break;
        }
        if (batch.empty()) break;
        // Phase 1: insert the whole batch into destinations. Roll back on OOM
        // so all shards stay whole and existing routes stay valid - TODO 1195.
        size_t inserted = 0;
        try {
            for (; inserted < batch.count(); ++inserted) {
                const leaf* copy = batch.at(inserted);
                auto* dst = static_cast<shard*>(shards[moves[inserted].dst].get());
                reinsert(*dst, *copy, false);
            }
        } catch (...) {
            for (size_t j = 0; j < inserted; ++j) {
                auto* dst = static_cast<shard*>(shards[moves[j].dst].get());
                try { dst->tree_remove(batch.at(j)->get_key(), fc); } catch (...) {}
            }
            throw;
        }
        // Phase 2: remove the batch from source shards.
        for (size_t k = 0; k < batch.count(); ++k) {
            auto* src = static_cast<shard*>(shards[moves[k].src].get());
            src->tree_remove(batch.at(k)->get_key(), fc);
            count_range_move();
            ++moved;
        }
        if (!capped) break;
        start_shard = s;
    }
}

void barch::shard::refile_hashed_containers(const scratch::set<std::string>& keys) {
    size_t moved = 0, dropped = 0;
    heap::vector<uint8_t> raw;
    for (const auto& k : keys) {
        const value_type key{k};
        auto i = h.find(key_query{key});
        if (i == h.end()) continue;
        const leaf* l = i->node(this).cl();
        l->copy_to(raw);
        evict(l);       // takes it off the hash and the tomb count, and frees it
        if (!art::find(this, key).null()) {
            ++dropped;
            continue;
        }
        leaf_state::reinsert(*this, *leaf::from_bytes(raw.data()), false);
        // a move, not a write
        --statistics::insert_ops;
        --statistics::new_keys_added;
        ++moved;
    }
    log({"moved", moved, "container keys from the hash to the tree in [", get_leaves().get_name(),
         "], dropped", dropped, "the tree already had - TODO 1134"});
}
/**
 * "active" defragmentation: takes all the fragmented pages and removes the not deleted keys on those
 * then adds them back again. it will also attempt to move keys out of the way so that the vm page can
 * be shrunk (if possible)
 * this function isn't supposed to run a lot
 */
static void erase_page(const barch::shard_ptr& shard, const std::pair<heap::buffer<uint8_t>, size_t>& page) {
    page_iterator(page.first, page.second, [shard,page](const leaf *l, uint32_t unused(pos)) {
        bool hashed = l->is_hashed();
        /*
         * evict says whether it found the key and took it out. This used to watch
         * get_size() drop by one instead, which it doesn't always: get_size() is the
         * tree less the tombstones, plus the source's size. Lifting a tombstone takes
         * one off the tree and one off the tombstones, so it didn't move, and a
         * source written meanwhile moves it either way. Both aborted a healthy server
         * here - TODO 364.
         */
        if (!shard->evict(l)) {
            if (hashed)
                barch::err({"hashed key not found"});
            else
                barch::err({"ordered key not found"});
            abort_with("key not marked as deleted but it was not found");
        }
        return true;
    });
}
// the concrete shard, not the interface: a tombstone's count lives on the tree - TODO 364
static void defrag_page(barch::shard* shard, const std::pair<heap::buffer<uint8_t>, size_t>& page) {
    page_iterator(page.first, page.second, [shard](const leaf *l, uint32_t ) {
        const bool expect_tree = !l->is_hashed();
        const size_t c1 = shard->get_tree_size();
        barch::leaf_state::reinsert(*shard, *l, true);
        if (expect_tree && c1 + 1 != shard->get_tree_size()) {
            abort_with(l->is_tomb() ? "tombstone not added" : "key not added");
        }
        --statistics::insert_ops;
        --statistics::new_keys_added;
        return true;
    });

    ++statistics::pages_defragged;
}
void barch::shard::run_defrag() {
    auto &lc = get_leaves();
    constexpr auto defrag_lock_to = std::chrono::milliseconds(100);
    // read before the latch: config_mutex is not taken under it - TODO 847
    const uint64_t max_pages = get_max_defrag_page_count();

    {
        try_unique_latch releaser(this->latch, defrag_lock_to);
        if (!releaser)
            return;
        // shrinking remaps the committed pages, which a transaction's BEGIN-time
        // view and every untouched-page read point straight into - TODO 416.
        // Skip while frozen for save too so defrag does not amplify CoW - TODO 1223.
        if (transacted || saving_view != nullptr)
            return;
        this->shrink();
        // pages freed since the last pass go back to the kernel - TODO 824. Before
        // the size check below, since a shard whose keys were all deleted is the
        // one with the most to give back
        get_ap().release_free_pages(max_pages);
        // get_size() reads size and tomb_stones, which writers update under the
        // latch, so it is read here and not unlatched. See TODO 213.
        if (this->get_size() == 0) return;
    }

    // fragmentation_ratio() reads `allocated` and the emancipated counter, and
    // every insert writes `allocated` under the latch - so this is the same
    // unlocked statistic read as the get_size() one above, a few lines further
    // down the same function. TSan caught it on CI against a SET. Scoped tight
    // for the same reason: a unique latch is taken below and a shared one must
    // not still be held. See TODO 228.
    float logical_frag;
    {
        shared_latch guard(this->latch);
        logical_frag = lc.fragmentation_ratio();
    }
    try {

        if (logical_frag > 0.3) //get_min_fragmentation_ratio())
        {
            heap::vector<size_t> fl;
            {
                try_unique_latch releaser(this->latch, defrag_lock_to);
                if (!releaser)
                    return;
                fl = lc.create_fragmentation_list(max_pages);
            }

            for (auto p: fl) {
                try_unique_latch releaser(this->latch, defrag_lock_to);
                if (!releaser)
                    return;
                // Do not defrag while a transaction or frozen save holds CoW pages - TODO 1223.
                if (transacted || saving_view != nullptr) return;
                auto page = lc.get_page_buffer(p);
                if (!page.second) continue;
                // Lift max_memory while reinserting keys just lifted off this page so
                // hash_insert() cannot throw OOM and wipe the page - TODO 1223.
                barch::lift_memory_limit lift;
                erase_page(this->shared_from_this(), page);
                defrag_page(this, page);
                check_tomb_count("a defrag");
            }
        }
        /*
         * Freed pages back to the kernel - TODO 824. Pages freed by the defrag
         * above, and by deletes since the last pass. Not inside a transaction,
         * whose BEGIN-time view still reads them.
         */
        {
            try_unique_latch releaser(this->latch, defrag_lock_to);
            if (releaser && !transacted)
                get_ap().release_free_pages(max_pages);
        }
        ++statistics::vacuums_performed;
    } catch (std::exception &) {
        ++statistics::exceptions_raised;
    }

}
static uint64_t calc_mem_threshold() {
    auto mm = barch::get_max_module_memory() ;
    return mm * barch::get_pre_evict_thresh() ;
}

void abstract_eviction(const std::function<void(const barch::leaf *l)> &fupdate,
                       const std::function<std::pair<heap::buffer<uint8_t>, size_t> ()> &src) {

    if (!barch::eviction_core::under_pressure(statistics::memory_for_eviction(), calc_mem_threshold())) return;

    auto page = src();
    page_iterator(page.first, page.second, [fupdate](const barch::leaf *l, uint32_t) {
        if (!l->deleted()) {
            fupdate(l);
        }
        return true;
    });

}
/**
 * Keys no eviction policy may take, whatever it says.
 *
 * A stored function is a command, not data: evicting one deletes a command under
 * memory pressure, and since a session keeps whatever it compiled, the connections
 * that already ran it would carry on while new ones met "unknown command". See
 * TODO 98.
 *
 * This sits at the policy level rather than in `shard::evict`, which would be the
 * obvious single place and is the wrong one: `erase_page` calls evict to lift a key
 * out of a fragmented page before adding it back, and aborts if the key does not go.
 * Defragmenting a function is fine and has to keep working - it is eviction that must
 * not happen.
 */
static bool may_evict(const barch::leaf *l) {
    auto k = l->get_key();
    if (k.size && k.bytes[0] == art::tfunction)
        return false;
    // the space's own state: an id counter or a dictionary is nothing the data can
    // do without - TODO 527
    if (k.size && art::is_meta_lead(k.bytes[0]))
        return false;
    /*
     * A stored file is four kinds of key - the name record, the inode, one key per
     * chunk, and the space's `fs:layout` marker - and this sweep sees one leaf at a
     * time with nothing telling it they belong together. Every way it could pick is
     * wrong, and two of them are worse than losing data:
     *
     *   - a chunk out of a live file leaves the name and inode still promising it,
     *     so every read of that file fails from then on with "the file changed
     *     underneath", which is a message about a rewrite and not about this;
     *   - the name record strands the inode and every chunk with nothing able to
     *     name them, so the smallest key of the set is freed and all the big ones
     *     stay resident - under memory pressure it makes memory pressure worse.
     *
     * So none of them go from here. Whole file eviction is `barch::fs::evict_some`,
     * called from the space maintenance thread, which can stage the name, the inode
     * and every chunk into one commit. See TODO 302.
     *
     * The test is on the bytes after the lead type byte rather than on a decoded
     * key, because it has to hold for both shapes the same path can take: a plain
     * string key, and the composite a path containing the space's separator becomes.
     * `fs:` leads either way - the separator can only appear further along.
     *
     * Except a remembered miss, `fs:miss:<path>`: it belongs to no file, so it
     * may go like any other key, and it carries an expiry the expiry sweep here
     * takes it at - TODO 544. Refused with the rest, it could never go at all.
     */
    if (k.size > 8 && memcmp(k.bytes + 1, "fs:miss:", 8) == 0)
        return true;
    if (k.size > 3 && memcmp(k.bytes + 1, "fs:", 3) == 0)
        return false;
    /*
     * A graph node is the same shape of problem with one more table: node and
     * edge records plus the FS inode and chunks a leaf hangs off. Taking one
     * leaf strands the rest the way a half evicted file does, so none of them
     * go from here either. Whole node eviction is future work - see TODO 382;
     * until it exists a graph under memory pressure is not shrinkable this way.
     */
    if (k.size > 6 && memcmp(k.bytes + 1, "graph:", 6) == 0)
        return false;
    /*
     * The id counters as plain keys, `ids:fs` and `ids:graph`, from a store written
     * before they were meta keys (TODO 527) or brought in by IMPORT. One evicted
     * starts its sequence again at 1, so the next file or graph node gets an id
     * that's still live and writes over its inode and chunks - TODO 528. The next
     * reservation moves it into its meta key.
     */
    if (k.size > 4 && memcmp(k.bytes + 1, "ids:", 4) == 0)
        return false;
    return true;
}

/*
 * What the volatile policies mean by volatile: the key has an expiry, as in
 * Redis. Not the leaf's volatile bit - no command sets that one - TODO 893.
 */
static bool has_expiry(const barch::leaf *l) {
    return l->is_expiry();
}

/** what eviction_core decides from: one leaf, as plain values - TODO 940 */
static barch::eviction_core::key facts(const barch::leaf *l, bool lru = false) {
    return {l->deleted(), !may_evict(l), has_expiry(l), l->expired(), lru};
}

static std::function<bool(const barch::leaf *l)> taker(barch::eviction_core::policy p) {
    return [p](const barch::leaf *l) { return barch::eviction_core::takes(p, facts(l)); };
}

void abstract_eviction(barch::shard *t,
                       const std::function<bool(const barch::leaf *l)> &predicate,
                       const std::function<std::pair<heap::buffer<uint8_t>, size_t> ()> &src) {
    auto fc = [](const art::node_ptr & unused(n)) -> void {
    };
    auto updater = [predicate,fc,t](const barch::leaf *l) {
        if (predicate(l)) {
           t->evict_logged(l);     // a sweep's eviction goes in the change log - TODO 483
        }
    };
    abstract_eviction(updater, src);
}

void abstract_random_eviction(barch::shard *t, const std::function<bool(const barch::leaf *l)> &predicate) {
    if (!barch::eviction_core::under_pressure(statistics::memory_for_eviction(), calc_mem_threshold())) return;
    storage_release release(t->shared_from_this());
    auto &lc = t->get_leaves();
    // no pages, nothing to draw: [1, 0] was undefined - TODO 940
    const auto range = barch::eviction_core::page_range(lc.max_allocated_page_num());
    if (!range) return;
    std::uniform_int_distribution<size_t> dist(range->first, range->second);
    size_t random_page = dist(gen);
    abstract_eviction(t, predicate, [&lc, random_page]() { return lc.get_page_buffer(random_page); });

}

// used during sweep lru keys for the `stochastic` lru eviction
void abstract_random_update(barch::shard *t, const std::function<void(const barch::leaf *l)> &updater) {
    if (!barch::eviction_core::under_pressure(statistics::memory_for_eviction(), calc_mem_threshold())) return;
    storage_release release(t->shared_from_this());
    auto &lc = t->get_leaves();
    // no pages, nothing to draw: [1, 0] was undefined - TODO 940
    const auto range = barch::eviction_core::page_range(lc.max_allocated_page_num());
    if (!range) return;
    std::uniform_int_distribution<size_t> dist(range->first, range->second);
    size_t random_page = dist(gen);

    abstract_eviction(updater, [&lc, random_page]() { return lc.get_page_buffer(random_page); });
}
void run_evict_all_keys_random(barch::shard *t) {
    if (!t->opt_evict_all_keys_random) return;
    abstract_random_eviction(t, taker(barch::eviction_core::policy::all_random));
}
void run_evict_volatile_keys_random(barch::shard *t) {
    if (!t->opt_evict_volatile_keys_random) return;
    abstract_random_eviction(t, taker(barch::eviction_core::policy::volatile_random));
}

/*
 * volatile-ttl: the keys that expire soonest go first. There's no index by
 * expiry, so it works a random page at a time, the same as the random policies.
 * Of the keys on the page with an expiry, it takes those at or before the
 * median - the nearer half. Within a page that's exact. Across pages it's as
 * near as the page walk gets. TODO 893.
 */
void run_evict_volatile_ttl_keys(barch::shard *t) {
    if (!t->abstract_shard::opt_evict_volatile_ttl) return;
    if (!barch::eviction_core::under_pressure(statistics::memory_for_eviction(), calc_mem_threshold())) return;
    storage_release release(t->shared_from_this());
    auto &lc = t->get_leaves();
    const auto range = barch::eviction_core::page_range(lc.max_allocated_page_num());
    if (!range) return;
    std::uniform_int_distribution<size_t> dist(range->first, range->second);
    auto page = lc.get_page_buffer(dist(gen));
    const auto takes = taker(barch::eviction_core::policy::volatile_ttl);
    // a plain vector: no more than one page of leaves, never the data's size
    std::vector<barch::leaf::ExpiryType> expiries;
    page_iterator(page.first, page.second, [&](const barch::leaf *l, uint32_t) {
        if (takes(l)) expiries.push_back(l->expiry_ms());
        return true;
    });
    if (expiries.empty()) return;
    auto median = expiries.begin() + barch::eviction_core::ttl_cut(expiries.size());
    std::nth_element(expiries.begin(), median, expiries.end());
    const auto last = *median;
    page_iterator(page.first, page.second, [&](const barch::leaf *l, uint32_t) {
        if (takes(l) && l->expiry_ms() <= last)
            t->evict_logged(l);     // a sweep's eviction goes in the change log - TODO 483
        return true;
    });
}

void run_sweep_expired_keys(barch::shard *t) {
    abstract_random_eviction(t, taker(barch::eviction_core::policy::expired));
}

/*
 * The LRU clock, for the LRU and the LFU policies. LFU had a sweep of its own
 * that read a stub page and took nothing - TODO 456. See eviction_core::on_clock.
 */
static std::optional<barch::eviction_core::policy> clock_policy(const barch::shard *t) {
    using barch::eviction_core::policy;
    const std::pair<bool, policy> set[] = {
        {t->opt_evict_all_keys_lru, policy::all_lru},
        {t->opt_evict_volatile_keys_lru, policy::volatile_lru},
        {t->opt_evict_all_keys_lfu, policy::all_lfu},
        {t->opt_evict_volatile_keys_lfu, policy::volatile_lfu},
    };
    for (const auto& [on, p] : set)
        if (on && barch::eviction_core::on_clock(p))
            return p;
    return std::nullopt;
}

void run_sweep_lru_keys(barch::shard *t) {
    if (!t) return;
    // volatile-lru takes only keys with an expiry. It took any key - TODO 893
    const auto clock = clock_policy(t);
    if (!clock) return;
    if (!barch::eviction_core::under_pressure(statistics::memory_for_eviction(), calc_mem_threshold())) return;
    const auto p = *clock;
    storage_release release(t->shared_from_this());
    auto &lc = t->get_leaves();
    const auto range = barch::eviction_core::page_range(lc.max_allocated_page_num());
    if (!range) return;
    std::uniform_int_distribution<size_t> dist(range->first, range->second);
    const size_t random_page = dist(gen);
    auto page = lc.get_page_buffer(random_page);
    auto &ap = t->get_ap();
    page_iterator(page.first, page.second, [t, p, random_page, &ap](const barch::leaf *l, uint32_t pos) {
        if (l->deleted())
            return true;
        logical_address at{random_page, pos, &ap};
        if (ap.is_lru(at)) {
            ap.unset_lru(at);
        } else if (barch::eviction_core::takes(p, facts(l, false))) {
            t->evict_logged(l); // will get cleaned up by defrag. logged - TODO 483
        }
        return true;
    });
}

/*
 * Background compression, strategy A of TODO 300: one key at a time, chosen by
 * the LRU clock, compressed while readers carry on.
 *
 * Nothing is ever compressed implicitly. A value becomes compressed because
 * this pass picked it after the clock said nobody had read it, or because
 * someone asked for that key by name. A write never compresses what it writes.
 *
 * Mutually exclusive with eviction. A space either evicts its cold keys or
 * compresses them, never both, and the two share the same LRU bits to decide
 * what cold means - see apply_lru_options, which is what turns the stamping on
 * for a space that compresses but does not evict. Doing both in an order
 * (compress first, evict what is still cold afterwards) needs a second bit to
 * tell "cold and compressed" from "cold" and is deliberately not here yet.
 *
 * Why the value cannot be replaced in place. A leaf records its own value
 * length, and byte_size() feeds next_leaf(), which is how the page walker steps
 * from one leaf to the next. Shrink val_len where it sits and every later leaf
 * on that page is read at the wrong offset. So a compressed value has to be
 * reallocated, which insert already does for any value of a different length -
 * is_leaf_direct_replacement (art.cpp:1175) only takes the in-place path when
 * the lengths match exactly. That leaves a hole where the old leaf was, which
 * defrag reclaims. Strategy B in TODO 300 - compress a whole quiet page at once
 * so there is no hole to reclaim - is the alternative this is meant to be
 * measured against.
 */
static bool may_compress(const barch::leaf *l) {
    if (read_raw(l)) return false;
    if (l->is_compressed()) return false;
    if (l->deleted() || l->is_tomb() || l->expired()) return false;
    // below this size zstd is asked not to bother, and the dictionary
    // compressor would answer empty anyway
    if (l->val_len() < barch::get_min_compressed_size()) return false;
    return true;
}

/* whether this space compresses rather than evicts. both need the LRU bits. */
bool barch::shard::compresses_cold_keys() const {
    // the space's own switch, not the server one - `<space>.compression`
    // overrides it, same as .ordered and .hybrid do
    if (!opt_compression.load(std::memory_order_relaxed)) return false;
    return !(opt_evict_all_keys_lru || opt_evict_volatile_keys_lru
          || opt_evict_all_keys_lfu || opt_evict_volatile_keys_lfu
          || opt_evict_all_keys_random || opt_evict_volatile_keys_random
          || opt_evict_volatile_ttl);
}

void run_compress_cold_keys(barch::shard *t) {
    if (!t->compresses_cold_keys()) return;

    // The rebalancer's pattern: bounded by how much lock time a pass may take
    // rather than by how much work is left, so what one pass does not finish
    // the next one continues. Both numbers are guesses and want tuning against
    // a real workload, same caveat as TODO 34.
    constexpr size_t budget = 32;
    constexpr auto lock_to = std::chrono::milliseconds(50);

    heap::vector<std::string> cold;
    /*
     * The clock tick, and it has to come first. Clearing the bit on everything
     * that was read, and collecting what was already clear, are one decision
     * made against one snapshot - do it the other way round and a key read
     * between the two steps gets compressed anyway. This walk only flips bits,
     * so the write latch is held for a page walk and no zstd.
     */
    {
        try_unique_latch releaser(t->latch, lock_to);
        if (!releaser) return; // busy with user traffic, come back next tick
        auto &lc = t->get_leaves();
        auto page_num = lc.max_allocated_page_num();
        if (!page_num) return;
        std::uniform_int_distribution<size_t> dist(1, page_num);
        size_t page = dist(gen);
        if (!lc.is_page_allocated(page)) return;
        auto buf = lc.get_page_buffer(page);
        if (!buf.second) return;
        page_iterator(buf.first, buf.second, [&](const barch::leaf *l, uint32_t pos) {
            logical_address at{page, pos, &t->get_ap()};
            if (t->get_ap().is_lru(at)) {
                // read since the last pass: second chance, not a candidate
                t->get_ap().unset_lru(at);
                return true;
            }
            if (may_compress(l)) {
                auto k = l->get_key();
                cold.emplace_back(k.chars(), k.size);
            }
            return cold.size() < budget;
        });
    }

    /*
     * Now the expensive half, with the write latch dropped. Upgradable lets
     * other readers carry on while zstd runs and keeps writers out, so the
     * value read here cannot be replaced underneath the compressor - that is
     * exactly what debuggable_server_lock.h:793 promises, and what
     * test_writer_blocked_during_upgradable in locktest.cpp holds it to. The
     * write latch is then taken only for as long as it takes to put the shorter
     * value back, and not at all when there was no gain.
     */
    heap::vector<uint8_t> held;
    for (const auto& ks : cold) {
        try_upgradable_latch guard(t->latch, lock_to);
        if (!guard) return;

        value_type key{ks.data(), ks.size()};
        auto n = t->raw_leaf(key);
        if (n.null() || !n.is_leaf) continue;
        // peek_leaf, not const_leaf: the compressor looking at a key must not
        // mark it as read, or the next pass would find it hot and never
        // compress anything. See DONE 297.
        const barch::leaf *cl = n.peek_leaf();
        if (!may_compress(cl) || t->get_ap().is_lru(n.logical)) continue;

        auto v = cl->raw_value();
        auto c = dictionary::compress(t->name, v);
        // empty means the dictionary is still training - the call fed it a
        // sample, which is how it gets ready - or that it did not shrink
        if (c.empty() || c.size >= v.size) continue;

        // the compressor hands back its own reusable buffer, and the insert
        // below runs after the tree has moved things around, so take a copy
        held.assign(c.bytes, c.bytes + c.size);
        const auto was = (uint64_t) v.size;

        if (!guard.upgrade(lock_to)) return;

        /*
         * Shrink in place rather than reallocating - TODO 308. The leaf keeps
         * its address, so the tree and the hash index do not have to be told
         * anything, and only the tail is handed back instead of the whole leaf
         * becoming a hole. That is what stops compression driving defrag: the
         * reallocating version took defrag passes from 1,672 to 63,000 on a
         * workload with writes in it.
         *
         * Order matters. The leaf is shortened first so `byte_size()` is the new
         * one, then the gap is filled so the page still walks, then the
         * allocator is told. The leaf is re-found under the write latch rather
         * than trusting a pointer taken before the upgrade.
         */
        auto wn = t->raw_leaf(key);
        if (wn.null() || !wn.is_leaf) continue;
        barch::leaf *wl = wn.modify_leaf();
        const size_t old_size = wl->byte_size();
        const size_t new_size = old_size - (was - held.size());
        const size_t old_total = alloc_pad(old_size) + test_memory;
        const size_t new_total = alloc_pad(new_size) + test_memory;
        const size_t gap = old_total - new_total;
        // a gap too small, or of a size no leaf header can describe, means this
        // value stays as it is - there is nowhere to put a filler
        // too small to hold even one filler means there is nowhere to record
        // the gap, so this value stays as it is
        if (gap < sizeof(barch::leaf) + 1 + test_memory) continue;

        wl->set_shorter_value(value_type{held.data(), held.size()}, true);
        if (wl->byte_size() != new_size) {
            abort_with("shrunk leaf is not the size it was meant to be");
        }
        std::pair<size_t, size_t> quiet{};
        if (!barch::leaf::fill_gap((uint8_t *) wl + new_total, gap, &quiet)) {
            abort_with("could not fill the gap left by compressing in place");
        }
        t->get_leaves().shrink(wn.logical, old_size, new_size);
        statistics::value_bytes_compressed += was - held.size();
        // nothing reads the large filler's body, so its RAM can go - TODO 824
        if (quiet.second) {
            logical_address body{wn.logical.page(), wn.logical.offset() + new_total + quiet.first, &t->get_ap()};
            t->get_leaves().release_span(body, quiet.second);
        }
    }
}

uint64_t barch::shard::get_modifications() const {
    return deletes + inserts;
}

void barch::shard::start_maintain() {
    this->mods.store(get_modifications(), std::memory_order_relaxed);
    this->start_save_ns.store(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch())
            .count(),
        std::memory_order_relaxed);
}
void run_compress_cold_keys(barch::shard *t);

bool barch::shard::save_due() const {
    auto curr_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::high_resolution_clock::now().time_since_epoch())
                       .count();
    auto last_ns = start_save_ns.load(std::memory_order_relaxed);
    auto last_mods = mods.load(std::memory_order_relaxed);
    const uint64_t changed = get_modifications() - last_mods;
    if (changed == 0)
        return false;
    return (uint64_t) ((curr_ns - last_ns) / 1000000) > get_save_interval()
           || changed > get_max_modifications_before_save();
}

void barch::shard::maintenance() {
    try {
        run_sweep_lru_keys(this);   // the LFU policies too - TODO 456
        run_evict_all_keys_random(this);
        run_evict_volatile_keys_random(this);
        run_evict_volatile_ttl_keys(this);
        run_sweep_expired_keys(this);
        // compression is the other half of the LRU bits - a space either evicts
        // its cold keys or compresses them. See TODO 300.
        run_compress_cold_keys(this);

        // defrag will get rid of memory used by evicted keys if memory is pressured - if its configured.
        // Read every tick, not copied when the shard was built, so CONFIG SET reaches
        // the spaces already there - TODO 605
        if (barch::get_active_defrag()) {
            run_defrag(); // periodic
        }
        if (save_due() && !opt_space_saves.load(std::memory_order_relaxed)) {
            //log({"saving",get_leaves().get_name(), "modifications",get_modifications(),"time",millis(currtime, start_save_time)});
            this->save(with_stats);
            /*
             * No change log checkpoint here, on purpose - TODO 355.
             *
             * A checkpoint says everything before it is in the shard file,
             * and this saves one shard. Writing one here would claim a whole
             * space was saved when the other sixteen shards had not been,
             * and a replay believing it would skip records that are the only
             * copy of what they describe. The checkpoint belongs where the
             * whole space is saved at once, which is
             * `sharded_store::save_space()`.
             *
             * And not at all when the space saves as a whole - TODO 462. Its
             * maintenance sees this shard is due and saves every shard.
             */
        }
    }catch (std::exception& e) {
        barch::err({e.what()});
    }
}
