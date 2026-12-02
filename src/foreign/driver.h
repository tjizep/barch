#ifndef BARCH_FOREIGN_DRIVER_H
#define BARCH_FOREIGN_DRIVER_H

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "sastam.h"
#include "variable.h"

struct lua_State;

namespace barch {
class key_space;
namespace foreign {

struct result {
    enum class status { value, missing, error } status{status::error};
    std::string payload{};
};

struct driver {
    virtual ~driver() = default;
    virtual result fetch(std::string_view space, std::string_view key, uint64_t deadline_ms) = 0;
    // default: run fetch on this thread. Luau overrides so a slice can
    // yield the worker and come back on the foreign pool.
    virtual void fetch_async(std::string_view space, std::string_view key, uint64_t deadline_ms,
                             std::function<void(result)> done) {
        done(fetch(space, key, deadline_ms));
    }
};

driver& fake_driver();
driver& luau_driver();
/** compile and keep the space's script. false means leave foreign off. */
bool prepare_luau(barch::key_space& ks);
bool luau_available();
/**
 * The compiled functions a session holds, one Luau state per key space it has called
 * into. Opaque here because it is full of lua_State, which only the driver may see.
 *
 * Nothing invalidates it: a session runs whatever it compiled the first time, and new
 * code reaches new sessions. See TODO 98 C, and 137 for what that costs.
 */
struct function_states;
typedef std::shared_ptr<function_states> function_states_ptr;
function_states_ptr make_function_states();
/**
 * The same, but every byte its Luau state allocates is added to `into` as well as to
 * the global `statistics::luau_bytes`. The counter is shared and kept alive by the
 * cache, so it is still there to be decremented when the state closes.
 *
 * Counted in the allocator rather than read out of the collector for the reason
 * `luau_alloc` gives: a state belongs to the thread running it, and asking a live
 * state how big it is from another thread is a race.
 */
function_states_ptr make_function_states(std::shared_ptr<std::atomic<uint64_t>> into);

/**
 * Parking a running Luau call while something else finishes - TODO 186.
 *
 * A C function that has to wait on I/O asks to be parked, starts its work, and
 * returns `park_yield(L)`. The coroutine stops where it is and the pool thread
 * it was on goes back to other jobs. When the work lands, on whatever thread it
 * lands on, `complete_call` hands over a function that pushes the results; the
 * coroutine is resumed on a pool thread and those become the return values of
 * the C function.
 *
 * `park_call` answers null when this call cannot yield: a call another script
 * waits for on its own thread, a locked region, a C boundary in the way. A caller
 * that gets null has to wait inline instead. An HTTP handler parks too, and its
 * resume goes through the VM slot it runs on - see http_vm_start.
 *
 * `complete_call` is safe to call from any thread and does nothing after the
 * first call. The pushing function only ever runs on the thread that resumes the
 * coroutine, so no lua_State is touched from a completion thread.
 */
struct parked_call;
typedef std::shared_ptr<parked_call> parked_call_ptr;
typedef std::function<int(lua_State*)> push_results;
parked_call_ptr park_call(lua_State* L);
void complete_call(const parked_call_ptr& parked, push_results push);
/**
 * What a C function returns once `park_call` has parked it: a yield on the call's
 * own coroutine, a break from a coroutine the script made - TODO 875. A yield there
 * would go to the script's own coroutine.resume.
 */
int park_yield(lua_State* L);

/**
 * A wait that couldn't park - TODO 435.
 *
 * When `park_call` answers null the caller blocks its thread instead. That wait
 * isn't running either, so it comes off the deadline the same way a park does:
 * `blocking_wait_start` before it, `blocking_wait_end` after. The thread can't be
 * interrupted while it waits, so the wall ceiling has to be enforced by the I/O
 * itself - `blocking_wait_cap` is the ms left before the ceiling (at least 1), to
 * cut the request's own timeout down to, or 0 when the call has no ceiling.
 */
uint64_t blocking_wait_cap(lua_State* L);
/**
 * The same cut for a wait that parked, which only an HTTP handler needs - TODO 911.
 * Its resume is not interrupted past the ceiling either: it waits for the work to
 * land. 0 for any other call.
 */
uint64_t park_wait_cap(lua_State* L);
int64_t blocking_wait_start(lua_State* L);
void blocking_wait_end(lua_State* L, int64_t started);

/**
 * A key lock a script met held, parked on rather than waited for - TODO 731.
 *
 * A script's command or barch.store call that needs a lock a pessimistic transaction
 * holds used to wait for it right there, which held the thread. On the I/O thread that
 * was the thread the lock's holder might need for its COMMITTX, so both sat there until
 * the function's time limit. Now, where the call can park, the lock is only tried, and
 * when it's held `script_lock_busy` records the parking handle in `lock_wait::pending`
 * and returns without throwing (TODO 987). The driver parks the coroutine on the lock
 * (`park`), and when it's woken it runs the same call again from the top: nothing of it
 * has run, since the locks come first.
 *
 * `script_lock_wait()` is the wait the script call on this thread can park, or null,
 * set by the driver around each call that can. `until` is when the wait gives up, kept
 * across the tries, and unset until the first one finds the lock held.
 */
struct lock_parking {
    virtual ~lock_parking() = default;
    /** the lock waited on, so moving on to another can be told from waiting again */
    [[nodiscard]] virtual const std::string& key() const = 0;
    /**
     * the one in the way is parked waiting to write the same key, and may go on when
     * this can't: a wake this took on it is passed on, as moving on would - TODO 869
     */
    [[nodiscard]] virtual bool behind_parked() const { return false; }
    /** `wake` called once, on any thread, when the lock may be free or the time is up */
    virtual void park(std::function<void()> wake) = 0;
    /** the call it woke went on: the next one waiting on the lock gets its turn */
    virtual void went_on() = 0;
};
typedef std::shared_ptr<lock_parking> lock_parking_ptr;
struct lock_wait {
    lua_State* L{nullptr};
    std::chrono::steady_clock::time_point until{};
    /** a WASM call on a fiber of its own, which parks by leaving it - TODO 822 */
    bool on_fiber{false};
    /** set instead of throwing when a tried lock is held - TODO 987 */
    lock_parking_ptr pending{};
    /** the call can be parked here; when it can't, the lock is waited for as before */
    [[nodiscard]] bool can_park() const;
};
lock_wait*& script_lock_wait();
inline bool lock_wait_pending() {
    auto* w = script_lock_wait();
    return w && w->pending;
}

/** how the driver asks for a function's source, by name.
 *  `space` empty means the function's own space. `exact` true (a dotted
 *  require) looks only there and must not create a space or fall back. */
typedef std::function<bool(const std::string& space, const std::string& name, bool exact,
                           std::string& source)> source_loader;

/**
 * how a script runs an ordinary command - `barch.call("GET", "k")`.
 *
 * The driver knows nothing about commands or callers, so this is handed in. False
 * fills err with something the script sees as a Lua error, which is what a refused
 * command and a failed one both look like from inside.
 *
 * `space` empty runs the command where the function runs, which is `barch.call`.
 * A name runs it in that key space instead - `sp:call(...)` on a `barch.space`
 * handle, TODO 378 - with the caller's rights in that space, and a name that isn't
 * a key space is refused without creating one.
 */
typedef std::function<bool(const std::string& space, const heap::vector<std::string>& argv,
                           Variable& out, std::string& err)> command_runner;

struct store_access;

/**
 * The access the script on this Lua state is running with, or null when there is no
 * script context at all - a foreign fill state, say, which nobody authenticated and
 * which is internal by construction. Implemented in luau_driver.cpp, where the state
 * to space mapping lives.
 */
const store_access* current_access(struct lua_State* L);

/**
 * Whether the script on this state is inside a `locked` region, where a shard lock
 * is held. Something that takes shard locks of its own - reading the configuration
 * space, say - has to refuse there rather than deadlock. See TODO 98 F6.
 */
bool in_locked_region(struct lua_State* L);

/**
 * Push a reply the way barch.call hands one back - the same shapes for the same
 * values, so a reply from another server looks exactly like a local one. For the
 * RESP client, TODO 379. Only on the thread running the state.
 */
void push_reply(struct lua_State* L, const Variable& v);

/**
 * Direct reads of the key space a function is running against, for the things a
 * command cannot say - the ordered-key operations especially.
 *
 * Every one of these finishes with the lock dropped before anything is handed back.
 * That is the rule the whole interface rests on: script code never runs while a shard
 * lock is held, so an iteration copies a bounded batch under the lock and returns it,
 * rather than calling into Luau from inside `sharded_store::range`, whose callback
 * runs under a shared lock. See TODO 98 F.
 */
struct store_access {
    /**
     * whether the user this script is running as may read and write here.
     *
     * Decided once by whoever builds this, because it is their business to know the
     * ACL and the driver's only to enforce it. Both default to false so a store_access
     * that nobody filled in refuses rather than allows.
     *
     * When per space rights land (135) these stop being one pair and become a
     * question asked per space the script touches.
     */
    bool may_read{false};
    bool may_write{false};
    /**
     * whether this user may see stored functions at all.
     *
     * Function keys are ordinary keys in the space, so a walk meets them. Someone
     * without the `function` category has no business knowing what functions exist,
     * so for them the store behaves as though the range is not there. See TODO 98.
     */
    bool may_see_functions{false};
    /**
     * whether this user may reach off the box - `http.request`, and whatever socket
     * client TODO 301 becomes.
     *
     * Not a store right, and it sits here anyway. `store_access` is the only object
     * a running script has that was built from the caller's ACL, so this is where a
     * per call answer can be asked for; a second channel carrying one boolean would
     * be worse than the mild lie in the name. The `outbound` category - see TODO 304.
     */
    bool may_reach_out{false};
    /**
     * present, or why not - see TODO 148.
     *
     * `tombed` means a foreign source was asked for this key and had nothing, and the
     * miss was cached so it is not asked again. That is a different fact from a key
     * nobody has looked for, and a script that treats them the same cannot tell "does
     * not exist" from "not fetched yet".
     */
    enum class read_state { absent, tombed, present };
    /** the stored key spans a range cursor may read - TODO 962 */
    struct cursor_range {
        heap::vector<std::pair<std::string, std::string>> spans{};
    };
    std::function<read_state(const std::string& key, std::string& value)> get{};
    /**
     * `get`, and on a miss in a foreign key space, the fill - waited for. Empty on a
     * space that is not foreign, which is how a caller can tell the two apart.
     *
     * Separate from `get` on purpose. A read that might go to the network and take
     * a timeout is not the same operation as a read that cannot, and a handler that
     * did the first while believing the second would hold its VM slot for the whole
     * fetch without anything saying so. See TODO 259.
     */
    std::function<read_state(const std::string& key, std::string& value,
                             std::string& err)> fetch{};
    std::function<bool(const std::string& key)> exists{};
    std::function<int64_t()> size{};
    std::function<int64_t(const std::string& lo, const std::string& hi)> count{};
    /**
     * count, but always of the space itself: in a transaction it takes no lock, logs no
     * read and doesn't see the transaction's own writes - TODO 810. For a guess at what
     * a range holds, like a query planner's, not for anything the transaction relies on.
     */
    std::function<int64_t(const std::string& lo, const std::string& hi)> loose_count{};
    /** keys in [lo, hi), at most limit of them, copied out before the lock goes */
    std::function<void(const std::string& lo, const std::string& hi, int64_t limit,
                       heap::vector<std::string>& out)> range{};
    /**
     * `range`, leaving out the first `offset` keys of [lo, hi) first. The store
     * reaches the offset by node counts where it can rather than walking it - see
     * TODO 369. Separate from `range` so the C++ callers that page through a space
     * themselves keep their signature. See TODO 372.
     */
    std::function<void(const std::string& lo, const std::string& hi, int64_t limit,
                       int64_t offset, heap::vector<std::string>& out)> range_from{};
    /**
     * `range_from` with each key's value beside it, read in the same walk, so a scan
     * that wants the rows doesn't pay a `get` for each - TODO 764. Values come back as
     * `get` answers them, decompressed.
     */
    std::function<void(const std::string& lo, const std::string& hi, int64_t limit, int64_t offset,
                       heap::vector<std::pair<std::string, std::string>>& out)> range_values{};
    std::function<bool(std::string& key)> min{};
    std::function<bool(std::string& key)> max{};
    /** what the space is configured as, read only */
    std::function<void(heap::vector<std::pair<std::string, std::string>>& out)> config{};
    /** write a key. false fills err - too large, wrong type, refused */
    std::function<bool(const std::string& key, const std::string& value,
                       std::string& err)> set{};
    /** remove a key. false means there was nothing there */
    std::function<bool(const std::string& key)> remove{};
    /**
     * one page of the space at a time, from `after` onwards, ascending.
     *
     * A page is copied under the lock and handed back with the lock dropped, so no
     * script runs while a shard is held and a key erased behind the walk cannot
     * matter - what is being read is nobody's live memory. Empty means the end.
     * See TODO 98 F2.
     */
    struct row {
        std::string type;        // "key", "list", "hash", "orderedset", "function"
        std::string container;   // empty for a plain key
        std::string key;         // empty for a container header
        std::string value;
        bool has_value{false};
    };
    /*
     * `after` and `next` are opaque: the encoded bytes of the last key handed out,
     * not its name. A decoded name cannot be a continuation - re-encoding it puts it
     * back wherever a *plain* key of that name would sort, and a function name lands
     * at the string lead rather than the function one, so the walk starts over and
     * never ends.
     */
    std::function<void(const std::string& after, size_t want,
                       heap::vector<row>& out, std::string& next)> page{};

    /*
     * Containers, which are a different key shape rather than a different store: a
     * list, hash or ordered set is `{lead, name, member}` with one lead per kind, so
     * one set of entry points covers all three once the kind is known. A hash's field
     * and an ordered set's member are the same position; only what the value means
     * differs, and that is the script's business rather than this interface's.
     */
    std::function<std::string(const std::string& name)> container_kind{};
    std::function<bool(const std::string& name, const std::string& member,
                       std::string& value)> container_get{};
    std::function<bool(const std::string& name, const std::string& member,
                       const std::string& value, std::string& err)> container_set{};
    std::function<bool(const std::string& name, const std::string& member)> container_del{};
    /** members from `after` onwards, the same paging the space walk uses */
    std::function<void(const std::string& name, const std::string& after, size_t want,
                       heap::vector<std::pair<std::string, std::string>>& out,
                       std::string& next)> container_page{};

    /**
     * Run `body` with a write lock held on the shard a key routes to, or on the whole
     * space when the key is empty - see TODO 98 F6.
     *
     * This is what makes a read-modify-write atomic. Everything else here copies under
     * the lock and lets it go, so a get followed by a set has a gap another connection
     * can land in; inside here it does not.
     *
     * `body` returns false if the script raised, which is passed back rather than
     * thrown through the lock. The lock goes back either way - the guard is on this
     * side of the boundary so that an error, the instruction cap or the deadline
     * cannot leave a shard locked.
     */
    std::function<bool(const std::string& key, const std::function<bool()>& body,
                       std::string& err)> locked{};

    /**
     * Run `body` holding a lock on `name` in this space, and no shard - TODO 1018.
     *
     * Two bodies with the same name run one at a time; bodies with other names run
     * side by side. The body reads and writes any shard, each call locking its own
     * shard as it would outside. So a script's records spread over many shards can be
     * changed as one, as long as every writer of them takes the same name.
     *
     * Refused inside a locked region or another mutex body, which is what keeps it
     * from a cycle: a holder waits only on shard locks, and a shard holder never
     * waits here. `body` returns false if the script raised.
     */
    std::function<bool(const std::string& name, const std::function<bool()>& body,
                       std::string& err)> mutex{};

    /**
     * Which shard a key routes to, and whether this call already holds its lock.
     *
     * Both exist because the locked region is deliberately restrictive: one shard or
     * the whole space, never two. `shard_number` lets a script find out whether two
     * keys are on one shard *before* it tries to lock them and gets the abort, and
     * `has_lock` lets a helper work either inside a region or outside one without
     * being told which. See TODO 98 F6.
     */
    std::function<int64_t(const std::string& key)> shard_number{};
    std::function<bool(const std::string& key)> has_lock{};

    /**
     * Raw bytes of a key's value from `offset` to the end.
     *
     * `cb` runs under the read lock with a pointer into the leaf (or into a
     * decompressed copy if the leaf was compressed). Copy what you need; the
     * pointer is gone when this returns. Absent, tomb, or offset past the end
     * does not call `cb`. It mustn't call back into the store. It may throw - TODO 961.
     */
    std::function<read_state(const std::string& key, size_t offset,
                             const std::function<void(const void*, size_t)>& cb)> getBufferAt{};
    /**
     * getBufferAt for many keys in one call - TODO 910. `cb` runs once per key, in
     * order, with its index in `keys` and what getBufferAt would answer. The bytes
     * are only there when the state is present, and only for the call, as above.
     * `cb` runs under read locks on as many shards as a run of 32 keys touches, so it
     * mustn't call back into the store. It may throw - TODO 960.
     * In a transaction this is one MGET: one step and one lock request for the lot.
     */
    std::function<void(const std::vector<std::string>& keys, size_t offset,
                       const std::function<void(size_t i, read_state, const void*, size_t)>& cb)> getBuffers{};
    /**
     * barch.store.cursor - TODO 962. Fills `out` with the spans of [lo, hi) and reads no
     * key. In a transaction it records them once and locks them as RANGE does.
     */
    std::function<void(const std::string& lo, const std::string& hi, cursor_range& out)> cursor_open{};
    /**
     * A point read inside a cursor's range. False: `key` is outside it and nothing was
     * looked up. `cb` gets the whole plain value under the read lock, only when it's
     * present. It mustn't touch Luau or the store. Nothing is kept in the overlay.
     */
    std::function<bool(const std::string& key, const cursor_range& range, read_state& state,
                       const std::function<void(const void*, size_t)>& cb)> cursor_read{};
    /**
     * Write `len` bytes at `offset`, growing the value if it has to.
     * false fills err — too large, or the write was refused.
     */
    std::function<bool(const std::string& key, size_t offset,
                       const void* data, size_t len, std::string& err)> setBufferAt{};
    /**
     * Add `by` to the little-endian signed integer `width` bytes wide (4 or 8) at
     * `offset`, under one write lock, and hand back the sum in `out`. A missing key
     * or one too short to hold the number is set to `init` (by not added) and is
     * created or grown like setBufferAt. false fills err - overflow, too large, or refused. TODO 661.
     */
    std::function<bool(const std::string& key, size_t offset, int width, int64_t by,
                       int64_t init, int64_t& out, std::string& err)> incrIntAt{};
    /**
     * Every page of the space's leaf arena (`nodes` false) or node arena, shard by
     * shard in shard order and page number order within a shard - TODO 416. `f`
     * gets the shard number, the page number and the page's bytes up to its write
     * position, with no lock held, and answers false to stop. Inside a transaction
     * the pages are the ones as they were at BEGIN.
     *
     * False fills `err`: no rights, or the transaction ended part way through. A
     * walk `f` stopped is not a failure.
     */
    std::function<bool(bool nodes,
                       const std::function<bool(size_t shard, size_t page,
                                                const void* data, size_t len)>& f,
                       std::string& err)> pages{};
    /**
     * The rest of each shard's file for a backup, shard by shard - TODO 416: the
     * leaf and node arenas' allocator state (free lists, counters, page table) when
     * `free_lists`, the shard's stats block when `stats`, empty otherwise. Inside a
     * transaction, as they were at BEGIN. Same answer and `err` as pages.
     */
    std::function<bool(bool free_lists, bool stats,
                       const std::function<bool(size_t shard, const std::string& leaves,
                                                const std::string& nodes,
                                                const std::string& stats)>& f,
                       std::string& err)> shard_state{};
    /**
     * Streaming save and load of the whole space - TODO 418; see stream_backup.h.
     * save hands over `(data, len, block, shard)` and is the BEGIN-time state; it
     * needs a transaction open and leaves it open (TODO 424). load asks
     * `(block, shard, out)` and is refused inside a transaction. False fills `err`.
     */
    std::function<bool(const std::function<bool(const char* data, size_t len, uint64_t block,
                                                 size_t shard)>& emit,
                       std::string& err)> save_stream{};
    std::function<bool(const std::function<bool(uint64_t block, size_t shard, std::string& out)>& next,
                       std::string& err)> load_stream{};
    /**
     * This space's zstd dictionary, out and back in - TODO 458.
     *
     * The same pair the DICTIONARY command reads and writes, so a backup taken
     * from inside a script can carry the dictionary a compressed value needs.
     * `get_dictionary` fills `out` and answers false when there is none;
     * `set_dictionary` takes one and fills `err` when it is refused. Both are
     * empty on a store_access built with no space, and a caller is expected to
     * answer nil rather than call them when compression is off.
     */
    std::function<bool(heap::vector<uint8_t>& out)> get_dictionary{};
    std::function<bool(const std::string& data, std::string& err)> set_dictionary{};
    /** a transaction is open on the session this store belongs to - TODO 708 */
    std::function<bool()> in_transaction{};
    /** whether a transaction is open, and in `id` the session's latest, open or ended - TODO 962 */
    std::function<bool(std::string& id)> transaction{};
    /**
     * true: the session's next BEGINTX is barch.tx.run's, false takes that back - see
     * tx_session::by_run and run_next, TODO 743, 758
     */
    std::function<void(bool next)> mark_run{};
    /**
     * barch.tx.savepoint - TODO 766. `savepoint_open` opens one in the session's open
     * transaction and answers its depth, or 0 when none is open. `savepoint_close`
     * ends the one at `depth`, keeping what it changed or taking it back; nothing when
     * the transaction it was opened in has ended. False, with why in `err`, when
     * something couldn't be taken back, which leaves the transaction only to be ended.
     */
    std::function<size_t()> savepoint_open{};
    std::function<bool(size_t depth, bool keep, std::string& err)> savepoint_close{};
    /**
     * `get(key, true)`, a read for update - TODO 732: in a pessimistic transaction, the
     * key's exclusive lock taken before the read, as GETFORUPDATE does. Nothing
     * anywhere else. Raises (throws) when the lock can't be had.
     */
    std::function<void(const std::string& key)> for_update{};
    /**
     * barch.ws.send and barch.ws.close - TODO 909: a frame to, or a close of, one of
     * this space's open websockets, by the id its open event gave. 1 is done, 0 is no
     * such socket open on this member, -1 is an error in `err`. They go out at once,
     * outside any transaction and the Raft commit. Empty where there is no space.
     */
    std::function<int(const std::string& id, const std::string& data, bool binary,
                      std::string& err)> ws_send{};
    std::function<int(const std::string& id, int code, const std::string& reason,
                      std::string& err)> ws_close{};
};

/**
 * Open another key space by name, with this user's rights *in that space*.
 *
 * `barch.space.other.k` reaches somewhere the call did not start, so the rights have
 * to be asked for again rather than inherited - which is what per-space ACLs are for,
 * TODO 135. False means no such space, and touching a name must never build one.
 */
typedef std::function<bool(const std::string& space, store_access& out)> space_opener;

/**
 * Everything a script reaches, built once rather than per call.
 *
 * These four are about a dozen std::functions between them and none of them depends
 * on the script or its arguments - only on the key space and the user's rights there.
 * Building them per call was 1.8us, which was 72% of what a one line function cost.
 * See TODO 98 F5.
 */
/**
 * what a nested-call refusal says, so the message can be recognised as it comes back
 * up a chain and passed on whole rather than prefixed at every level - see TODO 98 E
 */
inline constexpr const char* too_deep_marker = "nested calls too deep";

struct call_interface {
    source_loader load{};
    command_runner run_command{};
    store_access store{};
    space_opener open_space{};
    /**
     * spaces `barch.space.NAME` has already opened, held here rather than per call.
     *
     * Building one is not cheap - `store_for` fills in fifteen or so std::functions -
     * and it used to be thrown away at the end of every call, so a function doing one
     * read through a named space paid for the whole interface to serve it. The
     * interface is the right owner: it is already rebuilt when the running space
     * changes, when the defined space changes and on `set_acl`, which are exactly the
     * three things that make a cached store_access wrong. See TODO 141.
     */
    /*
     * Held by pointer, not by value. A dense map keeps its values in one vector, so
     * inserting the second space moves the first one's `store_access` and every
     * pointer already handed out to a script goes stale - `barch.space.a` read after
     * `barch.space.b` was opened threw `bad_function_call`, because the functions in
     * the moved-from object are empty while the flags beside them still look valid.
     * A unique_ptr gives the entry an address that outlives the map's own growth.
     * See TODO 273.
     */
    heap::string_map<std::unique_ptr<store_access>> opened{};
    /** what it was built for, so a call in another space builds its own */
    std::string running_in{};
    std::string defined_in{};
};
typedef std::shared_ptr<call_interface> call_interface_ptr;

/**
 * compile a stored function's source, throwing the result away. SETF asks before it
 * writes, so a script that will not compile is refused rather than saved as a command
 * that cannot run.
 *
 * Done in a real state with `load` installed, not a bare one, because a script's top
 * level may `require` others - in a bare state require is nil and every such script
 * is refused with "attempt to call a nil value". Doing it properly also means a cycle,
 * or a require of something that is not there, is caught at write time rather than at
 * the first call. It does mean a function has to be stored after the ones it requires.
 */
/**
 * One RESP command a `transport()` of kind "resp" exposes - TODO 188.
 *
 *     return {
 *         kind = "resp",
 *         methods = {GETNAME = get_name, SETNAME = set_name},
 *         categories = {GETNAME = {"read"}, SETNAME = {"write", "data"}},
 *     }
 *
 * `name` is what a client types; the table value is the function itself, so the
 * exposed command and the function implementing it are named independently. The
 * categories are the same vocabulary the builtins declare, and they decide both
 * what rights a caller needs and whether the call is replicated onward.
 *
 * `arity` follows the same convention as the script-level one: n exactly n, -n
 * at least n, 0 whatever it is given.
 */
struct resp_method {
    std::string name;
    std::vector<std::string> categories;
    int arity{0};
    /** the export a WASM module runs for it; empty for Luau - TODO 823 */
    std::string export_name;
};

struct resp_spec {
    bool has_transport{false};
    /** transport() was there and said kind = "resp" */
    bool is_resp{false};
    std::vector<resp_method> methods;
};

/**
 * A `transport()` of kind "cron" - TODO 249. Not the work, a schedule pointing at it:
 *
 *     return {
 *         kind = "cron",
 *         space = "media",
 *         call = "COMPACT",
 *         args = {"7"},
 *         every = "5m",        -- or: cron = "0 3 * * *"
 *         user = "jobs",
 *         jitter = "30s",
 *         overlap = "skip",    -- skip | queue | allow
 *         catchup = false,
 *         tz = "UTC",
 *         enabled = true,
 *     }
 *
 * `space` and `call` are where the tick calls into, exactly like CALLF but with no
 * connection behind it - which is why `user` is required: it is who the call runs as,
 * and `space = "default"` names the unnamed space a plain connection writes to,
 * the way `transport().user` names who an HTTP route runs as. Exactly one of `every`
 * or `cron` has to be set; the two schedule forms are documented on cron.h.
 */
struct cron_spec {
    bool has_transport{false};
    /** transport() was there and said kind = "cron" */
    bool is_cron{false};
    std::string space;
    std::string call;
    std::vector<std::string> args;
    std::string every;
    std::string cron;
    std::string user;
    std::string jitter;
    std::string overlap{"skip"};
    bool catchup{false};
    std::string tz{"UTC"};
    bool enabled{true};
};

/**
 * A `kind = "queue"` transport() - TODO 366.
 *
 * A queue declaration is a destination and a handler, and nothing else: the
 * messages arrive from whoever publishes to `name`, so unlike a cron entry
 * there is no schedule and unlike a resp one there are no commands.
 *
 * The handler is called with three arguments, in this order: the message, its
 * sequence as a decimal string, and how many times it has already been tried.
 * They arrive as varargs, the same as every other stored call, so a handler is
 * written
 *
 *     function call(message, sequence, attempts) ... end
 *
 * and one that wants them as a table writes `local argv = {...}`.
 *
 * The sequence is there because delivery is at-least-once - a crash between the
 * handler finishing and the message being removed means it arrives again - so a
 * handler that must not repeat itself has something to recognise. `attempts` is
 * how many times this message has already been handed over and failed, so a
 * handler can behave differently on a retry.
 *
 * `durability` takes the same four words as `aof_durability`: "none", "timer",
 * "each", or a size like "512kb". `poll` is only the backstop for messages a
 * crash left behind; an ordinary publish wakes the consumer directly, so it can
 * be as slow as it likes.
 */
struct queue_spec {
    bool has_transport{false};
    /** transport() was there and said kind = "queue" */
    bool is_queue{false};
    /** what senders publish to */
    std::string name;
    std::string space;
    std::string call;
    std::string user;
    std::string durability{"each"};
    /** where the queue file goes; empty means the server's queue_dir */
    std::string dir;
    /** how long the backstop poll waits, as a duration */
    std::string poll{"30s"};
    /** deliveries before a message is dead lettered */
    uint32_t max_attempts{5};
    /** most messages handed to one call - TODO 1011 */
    uint32_t batch{1};
    bool enabled{true};
};

bool compile_function(const std::string& space, const std::string& name,
                      const std::string& source, const source_loader& load,
                      std::string& err, resp_spec* spec = nullptr,
                      cron_spec* cron = nullptr, queue_spec* queue = nullptr,
                      bool aot = false);

/**
 * run a stored function's `call(argv)` and hand back what it returned.
 *
 * `load` is asked for a function's source by name, and only when that function is not
 * already compiled in `cache`, so a warm call never reads the store. It is asked for
 * other names too when a script requires one. A null cache runs against a state built
 * for this call alone, which is what the contexts without a session do.
 */

/**
 * parked call completion event */
typedef std::function<void(bool ok, Variable out, std::string err)> function_done;

/**
 * Start a stored function and let it run in slices on the foreign pool.
 *
 * The caller does not wait: `done` is called when the script finishes, from whichever
 * thread finished it, which may be before this returns - a script that completes
 * inside its first slice never leaves this thread at all. Everything the script needs
 * - the loader, the command runner, the store - is copied into the job, because the
 * command that started it has returned by then and its stack is gone.
 *
 * `args` reach the script as varargs, so `function call(key)` works and a script that
 * wants them as a table writes `local argv = {...}`.
 *
 * The slice is a slice rather than a cap: the script yields when it runs out and is put
 * back on the pool, so a long script shares the pool instead of owning a thread. The
 * deadline is what actually ends a runaway. See TODO 98 H.
 */
/**
 * What a call may use - TODO 434. The slice and deadline are the space's; a function's
 * own header (`--@barch {...}`, see function_meta) may lower them freely and raise them
 * up to the caps. The deadline counts running time: time parked or queued for a worker
 * is taken off it. The wall ceiling, `wall_factor` times the deadline and fixed when
 * the call starts, is what ends a call that keeps waiting; 0 is none.
 */
struct call_limits {
    uint64_t slice_insns{0};
    uint64_t deadline_ms{0};
    uint64_t slice_max_insns{0};
    uint64_t deadline_max_ms{0};
    uint64_t wall_factor{0};
    /**
     * Run to the end on the thread that started it: slices don't go to the pool
     * and nothing parks - TODO 552. For a function called from another script
     * (CALLF inside barch.call), whose caller waits for it right there and can't
     * be parked; the deadline still ends it.
     */
    bool inline_only{false};
    /**
     * Run from a Raft log, by every member - TODO 673. No wall clock limit: the
     * call stops after `log_insns` counted interrupts, the same point on every
     * member, and native frames keep the hook so they're counted too. math.random
     * starts from `log_seed`. Set with inline_only, and the deadline and wall
     * factor at 0.
     */
    bool from_log{false};
    uint64_t log_seed{0};
    uint64_t log_insns{0};
    /**
     * Set by the caller when it stops waiting - TODO 874. The call raises
     * `call_stopped_error` at its next interrupt, or before its next slice, and
     * ends. The caller waits for that end: the call owns the caller's state until
     * then. Null is a caller that never stops waiting.
     */
    std::shared_ptr<std::atomic<bool>> stop{};
};

/** What a stopped call ends with. Has "FUNCTION timeout" in it, and counts as one */
extern const char* const call_stopped_error;

/**
 * The two clocks a call's deadline is counted with - TODO 445. The thread CPU clock
 * honours the BARCH_TEST_CPU_CLOCK_PERCENT test knob. Defined in luau_driver.cpp and
 * shared with the WASM driver, so both count a deadline the same way - TODO 821.
 */
int64_t call_steady_ns();
int64_t call_thread_cpu_ns();

/**
 * Raise a Luau error when this call is running from a Raft log - TODO 673. For
 * whatever reaches outside the data (a request, a query, a mail, a queue, this node's
 * own storage), which wouldn't do the same on every member. `what` names it.
 */
void refuse_from_log(struct lua_State* L, const char* what);

void start_function(const std::string& space, const std::string& name,
                    const call_interface_ptr& iface,
                    const heap::vector<std::string>& args, const call_limits& limits,
                    const function_states_ptr& cache,
                    const function_done& done, const std::string& entry = {});

/**
 * A stored function's own settings, from a comment in its header - TODO 434:
 *
 *     --@barch {"deadline_ms": 5000, "slice_insns": 200000, "write": false}
 *
 * or the same JSON in a `--[[@barch ... ]]` block. Read from the comments before the
 * first token, the block `--!native` is read from. It's a plain comment, so Luau
 * ignores it and a server that doesn't know it runs the function with the defaults,
 * and the source is its record, so GETF, git sync and a restart all keep it.
 *
 * `present` is false when there is no such comment. A comment that isn't a JSON object,
 * or gives a field that isn't a positive whole number, is refused with `err`. Fields
 * it doesn't know are ignored, so it can grow.
 */
struct function_meta {
    bool present{false};
    uint64_t deadline_ms{0};    // 0: not given
    uint64_t slice_insns{0};
    /**
     * `"write": false` - TODO 672. The function only reads: its store writes and
     * write commands through barch.call are refused, and in a space replicated with
     * Raft a call to it is routed as a read, so a follower can answer it. Without
     * it, or with true, the function may write, and a call to it goes to the leader.
     */
    bool read_only{false};
    /**
     * `"replicate": "effects"` - TODO 673. In a space replicated with Raft, a call
     * to a function that may write goes in the space's log and every member runs it,
     * which needs it to do the same everywhere. One that reaches outside the data
     * (http, sql, mail, a queue) says this instead: it runs on the leader, and its
     * writes are replicated one by one. `"replicate": "log"` is the default.
     */
    bool replicate_effects{false};
    /**
     * `"overtime": false` - TODO 836. A call past its deadline fails there, even
     * with room in the overtime pool. True, or not given, lets it go into overtime.
     */
    bool overtime{true};
};
bool read_function_meta(const std::string& source, function_meta& out, std::string& err);

/**
 * A WASM module's transport, from the `transport` (or `service`) object in its barch
 * section - TODO 823. It's the same table a Luau `service()` returns, as data, so
 * nothing runs to read it. A resp method names the export it runs instead of being a
 * function:
 *
 *     {"transport": {"kind": "resp",
 *       "methods": {"GETNAME": {"export": "get_name", "categories": ["read"], "arity": 1}}}}
 *
 * cron and queue take the same fields as their Luau tables. Fills whichever specs
 * aren't null; a module with no transport, or one of another kind, is not an error.
 * A websocket one is checked here and read by read_wasm_route - TODO 901.
 */
bool read_wasm_transport(const std::string& source, resp_spec* resp, cron_spec* cron, queue_spec* queue,
                         std::string& err);

/**
 * Whether a function's source is a WebAssembly module rather than Luau - TODO 820.
 * A module starts with the bytes `\0asm`, which no Luau source can, so SETF, the call
 * path and the header reader all tell the two apart from the first four bytes.
 */
inline bool is_wasm_module(const std::string& source) {
    return source.size() >= 4 && source[0] == '\0' && source[1] == 'a' &&
           source[2] == 's' && source[3] == 'm';
}

/**
 * What barch needs from a module's sections before WAMR sees it - TODO 820. Its
 * settings are the JSON in a custom section named `barch`, the same JSON a Luau
 * function puts in its `--@barch` header. `has_start` says it has a start section,
 * which SETF refuses: WAMR would run it while instantiating, before any instruction
 * cap is set.
 *
 * False with `err` when the module is cut short, a size runs past its end, or it has
 * more than one `barch` section.
 */
struct wasm_sections {
    bool has_meta{false};
    std::string meta{};
    bool has_start{false};
};
bool read_wasm_sections(const std::string& module, wasm_sections& out, std::string& err);

/**
 * A setting a function's header asked for, against what its space allows: lowering
 * always, raising up to `cap`. `own` 0 means the header didn't give one.
 */
inline uint64_t function_limit(uint64_t own, uint64_t base, uint64_t cap) {
    if (!own)
        return base;
    if (own <= base)
        return own;
    uint64_t ceiling = cap > base ? cap : base;
    return own < ceiling ? own : ceiling;
}

/** one HTTP method advertised by transport().methods */
struct http_method {
    std::string verb;
    int fn_ref{-2}; // LUA_NOREF
};

/**
 * What a function's transport() table said.
 *
 * `kind` is "resource" for a route and "http" for server startup. Missing
 * kind still infers: a route means resource, otherwise http. A function
 * with no transport() is an ordinary stored function. fn_ref values are
 * only valid on the http_vm they were loaded into.
 */
/** one segment of a parsed route: either a literal, or a `{name}` hole */
struct http_route_seg {
    std::string text;  ///< the literal, empty for a hole
    std::string name;  ///< the binding name, empty for a literal
    bool hole{false};
};

/** one `{name}` filled in from the request path */
struct http_binding {
    std::string name;
    std::string value;
};

struct http_route {
    std::string name;
    std::string kind;
    std::string route;
    /*
     * Crow matches the literal prefix and hands us the rest; the segments after
     * it are matched here. `segs` is `route` split up, `crow_route` is what the
     * rule is actually registered as, and both are empty on a plain route,
     * which still goes to Crow whole. See TODO 222.
     */
    std::vector<http_route_seg> segs;
    std::string crow_route;
    bool wild_tail{false};   ///< route ended in `*`: the rest goes in `params["*"]`
    bool templated{false};   ///< has holes or a `*`, so barch does the matching
    std::string accept;
    std::string send;
    std::string cors;
    std::vector<http_method> methods;
    std::vector<std::string> extra_keys;
    uint16_t port{0};
    std::string bind;
    std::string ssl_cert;
    std::string ssl_key;
    std::string ssl_proto;
    /** empty: session then HTTP default. set: this route always runs as that user */
    std::string user;
    /**
     * kind=files only: where under the file store this route serves from, so
     * `/static/*` with root `/assets/` answers `/static/logo.png` out of
     * `fs:m:/assets/logo.png`. Served in C++ without entering luau - see TODO 235.
     */
    std::string root;
    /**
     * what a files route serves when the url names a directory - "index.html",
     * typically. Empty means a directory is a 404, which is what a files route did
     * before there was an entry point to land on. See TODO 253.
     */
    std::string index;
    /**
     * whether this route may ask the space's file source for a file it does not
     * have. Off by default: a fetch can take a source's latency and holds a
     * handler's place while it does, so a route says so rather than a key space
     * deciding it for every reader. See TODO 263.
     */
    bool source{false};
    /**
     * the key space whose file store a files route serves, and fetches into when
     * `source` is on. Empty means the space the HTTP server runs in, which is all
     * a files route could do before. It comes from the transport, never from the
     * url, so a request can't pick a space. Read with the request user's rights in
     * that space. See TODO 371.
     */
    std::string space;
    /**
     * the deadline the handler's own `--@barch` header asks for, 0 when it gives
     * none - TODO 552. Held to the space's cap when the request runs, the same as
     * a stored function's (function_limit).
     */
    uint64_t deadline_ms{0};
    /**
     * kind=websocket only - TODO 901. The stored function each socket event runs,
     * as `call(event, id, data)`; empty means the key that declared the route.
     * `max_payload` caps one incoming message in bytes, 0 is Crow's default.
     */
    std::string call;
    uint64_t max_payload{0};
    bool has_transport{false};
    bool has_route{false};
};

/**
 * A `kind = "websocket"` transport - TODO 901. HTTP START serves it on Crow's
 * websocket rule, beside the space's other routes:
 *
 *     return {kind = "websocket", route = "/chat", call = "CHAT", user = "web",
 *             max_payload = 65536}
 *
 * A WASM module says the same in its barch section. Nothing is held in an HTTP vm:
 * each event runs `call` the way a queue message does, through call_as_async, as
 * the route's `user`, else the request's session user, else the server's default.
 * The handler gets three arguments, `(event, id, data)`:
 *
 *     "open",    id, the peer's address
 *     "message", id, the message
 *     "close",   id, the close reason
 *
 * `id` is the socket's number, decimal. A string an open or message handler
 * returns goes back on the socket, binary when the message was; a list goes back
 * as one frame per item; nil sends nothing. A handler that fails closes the socket
 * with 1011. Events on one socket run one at a time, in order.
 *
 * This checks what both readers share: a route, no `{holes}` or `*` in it, and
 * no methods. Sets has_route.
 */
bool check_websocket_route(http_route& route, std::string& err);

/**
 * The websocket transport in a WASM module's barch section, for HTTP START - TODO
 * 901. `out.has_transport` stays false for a module with no transport or one of
 * another kind, which is not an error.
 */
bool read_wasm_route(const std::string& source, http_route& out, std::string& err);

/** Luau state that holds compiled HTTP functions for one Crow thread */
struct http_vm {
    function_states_ptr cache;
    call_interface_ptr iface;
    std::string space;
    uint64_t deadline_ms{5000};
    /** the wall ceiling is this times the deadline, 0 none - TODO 435 */
    uint64_t wall_factor{10};
};

bool http_vm_load(http_vm& vm, const std::string& name, const std::string& source,
                  http_route& out, std::string& err);
/**
 * Run a repository's package.luau and hand back what its `setup()` returned, as
 * JSON - TODO 582. The chunk runs in a state of its own with only the pure
 * libraries (no barch, no store, no network, no require) and a time limit, because
 * all a package does is describe things. False with `err` set when it does not
 * compile, raises, runs too long, has no setup(), or setup() returns no table.
 */
bool package_setup(const std::string& source, std::string& json, std::string& err);
/**
 * What an HTTP handler call needs from the server that runs it - TODO 911.
 *
 * A handler that waits on I/O parks, and the Crow thread and the VM slot go back
 * to other requests. Other requests run on the slot's state while it waits, so
 * the call may only go on while it holds the slot again. `resume` runs `segment`
 * once it does. `live` is false once the response has gone without it, and then
 * the segment leaves req and res alone.
 *
 * `done` is told once, with the error or "", from inside the first segment or a
 * later one. `stop`, when set, ends the call at its next resume.
 */
struct http_call {
    std::function<void(std::function<void(bool live)> segment)> resume;
    std::function<void(std::string err)> done;
    std::shared_ptr<std::atomic<bool>> stop;
};
/**
 * Start one HTTP handler, and run it until it returns or parks. `params` is the
 * `{name}` bindings matched out of the path, or null for an untemplated route;
 * it reaches the handler as its third argument, with the query string as its
 * fourth. `deadline_ms` 0 is the vm's own - TODO 552.
 *
 * req and res must stay good until `done`, or until a segment runs with `live`
 * false.
 */
void http_vm_start(http_vm& vm, int fn_ref, const void* req, void* res,
                   const std::vector<http_binding>* params, uint64_t deadline_ms,
                   http_call call);
/**
 * Let a handler http_vm_load handed out go. Each method of a route is held by a
 * registry ref on the vm's state until this - TODO 560.
 */
void http_vm_unref(http_vm& vm, int fn_ref);

}
}

#endif
