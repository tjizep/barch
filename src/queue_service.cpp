//
// The queue consumer - TODO 366.
//
// The shape is cron's, because cron already solved the same problem: run stored
// functions on the server's own threads, be stoppable without a detached thread
// nobody can wait for, and survive there being no server yet. A strand
// serialises everything that touches the state, the handler itself is posted to
// the worker context, and `pending` counts handlers that exist so stop() can
// wait for them. See cron.cpp for the long version of that argument.
//
// What is different is what wakes it. A cron job is due at a time, so cron sets
// a timer and sleeps. A message arrives when a sender says so, so a publish
// wakes the consumer directly and the timer is only a backstop for messages a
// crash left behind - which is why `poll` can be minutes and delivery is still
// immediate.
//
#include "thread_safety.h"
#include "queue_service.h"

#include "configuration.h"
#include "cron.h"
#include "function_api.h"
#include "key_space.h"
#include "lzr_log.h"
#include "message_queue.h"
#include "meta_keys.h"
#include "rpc/asio_includes.h"
#include "rpc/server.h"
#include "data_dir.h"
#include "wake_core.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <sstream>
#include <cstring>
#include <sys/stat.h>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace barch {
namespace mq {

namespace {

#if defined(__cpp_lib_atomic_shared_ptr) && __cpp_lib_atomic_shared_ptr >= 201711L
#define QUEUE_HAS_ATOMIC_SHARED_PTR 1
#else
#define QUEUE_HAS_ATOMIC_SHARED_PTR 0
#endif

#if QUEUE_HAS_ATOMIC_SHARED_PTR
template<typename T> using shared_slot = std::atomic<std::shared_ptr<T>>;
template<typename T> std::shared_ptr<T> load_slot(shared_slot<T>& s) {
    return s.load(std::memory_order_acquire);
}
template<typename T> void store_slot(shared_slot<T>& s, std::shared_ptr<T> v) {
    s.store(std::move(v), std::memory_order_release);
}
#else
template<typename T> using shared_slot = std::shared_ptr<T>;
template<typename T> std::shared_ptr<T> load_slot(shared_slot<T>& s) {
    return std::atomic_load_explicit(&s, std::memory_order_acquire);
}
template<typename T> void store_slot(shared_slot<T>& s, std::shared_ptr<T> v) {
    std::atomic_store_explicit(&s, std::move(v), std::memory_order_release);
}
#endif

/** what one queue is: its declaration, and the file that holds its messages */
struct open_queue {
    barch::foreign::queue_spec spec;
    std::shared_ptr<queue> file;
    bool on_timer{false};           // durability = timer: synced by sync_timer_queues
    bool on_checkpoint{false};      // durability = checkpoint: see checkpoint_queues
    /*
     * A delivery of this queue's head is out - TODO 517. Here rather than in
     * the consumer because it has to outlive one: server::start() replaces the
     * consumer, and a handler parked on I/O is still running when it does. The
     * new consumer used to start with nothing marked running and hand the same
     * head out again while the first copy was still working on it.
     */
    bool out{false};
    /*
     * Its declaration is still there - TODO 516. A removed one is marked rather
     * than erased: a delivery still out keeps its claim, and a queue declared
     * again under the same name comes back to this entry and this file instead
     * of a second queue object on the same path.
     */
    bool declared{true};
    std::string apply_err;          // the last reason a redeclaration couldn't be applied
};

/*
 * The open queues, by the name senders publish to.
 *
 * Separate from the consumer on purpose. A publish has to work whether or not
 * the consumer is armed - barch has no listener during a load, and a function
 * running then can still put a message somewhere durable - and the consumer may
 * be stopped and started while the files stay open.
 */
struct registry {
    barch::mutex mut;
    std::unordered_map<std::string, open_queue> queues BARCH_GUARDED_BY(mut);
    /*
     * A delivery of a replicated queue's head is out on this node - TODO 682. Those
     * have no entry in `queues`, which is for ring files.
     */
    std::unordered_set<std::string> replicated_out BARCH_GUARDED_BY(mut);
    /*
     * Every declaration, by queue name, as reconcile() last read them - TODO 682. A
     * replicated queue never opens a file, so it isn't in `queues`, and reading the
     * declarations on every push means compiling them all.
     */
    std::unordered_map<std::string, barch::foreign::queue_spec> declared BARCH_GUARDED_BY(mut);
    bool declared_read BARCH_GUARDED_BY(mut){false};
    /*
     * The same read in full, broken ones too, and when it was made - TODO 1005.
     * A tick works from this. Compiling them on every tick starved a busy queue.
     */
    heap::vector<barch::functions::queue_entry> entries BARCH_GUARDED_BY(mut);
    std::chrono::steady_clock::time_point read_at BARCH_GUARDED_BY(mut){};
};

registry& reg() {
    static auto* r = new registry();
    return *r;
}

/*
 * Times the service compiled the declarations, shown by QUEUE STATUS - TODO 1005.
 * Each read compiles every one of them, so a read per tick starved a busy queue.
 */
std::atomic<uint64_t>& declaration_reads() {
    static std::atomic<uint64_t> n{0};
    return n;
}

heap::vector<barch::functions::queue_entry> read_declarations() {
    declaration_reads().fetch_add(1, std::memory_order_relaxed);
    return barch::functions::queue_declarations();
}

/** take the queue for one delivery; false while one is already out - TODO 517 */
bool claim(const std::string& name) {
    barch::lock_guard lock(reg().mut);
    auto found = reg().queues.find(name);
    if (found == reg().queues.end() || found->second.out)
        return false;
    found->second.out = true;
    return true;
}

void release(const std::string& name) {
    barch::lock_guard lock(reg().mut);
    auto found = reg().queues.find(name);
    if (found != reg().queues.end())
        found->second.out = false;
}

bool is_out(const std::string& name) {
    barch::lock_guard lock(reg().mut);
    if (reg().replicated_out.count(name))
        return true;
    auto found = reg().queues.find(name);
    return found != reg().queues.end() && found->second.out;
}

bool claim_replicated(const std::string& name) {
    barch::lock_guard lock(reg().mut);
    return reg().replicated_out.insert(name).second;
}

void release_replicated(const std::string& name) {
    barch::lock_guard lock(reg().mut);
    reg().replicated_out.erase(name);
}

/** wake whichever consumer is armed now, if any. Defined below the consumer */
void wake_current();

bool make_dir(const std::string& dir, std::string& err) {
    struct stat st{};
    if (::stat(dir.c_str(), &st) == 0) {
        if (S_ISDIR(st.st_mode))
            return true;
        err = dir + " is not a directory";
        return false;
    }
    if (::mkdir(dir.c_str(), 0755) == 0 || errno == EEXIST)
        return true;
    err = "could not create " + dir + ": " + std::strerror(errno);
    return false;
}

/** where this queue's file goes: its own directory, or the server's */
bool dir_for(const barch::foreign::queue_spec& spec, std::string& dir, std::string& err) {
    // a relative one is in the data directory, where it stays - TODO 526
    dir = spec.dir.empty() ? barch::get_queue_dir() : barch::data_path(spec.dir);
    if (dir.empty()) {
        /*
         * No directory anywhere. The message is refused rather than held in
         * memory: a queue whose whole purpose is that an accepted message
         * survives the process must not accept one it cannot write.
         */
        err = "queue '" + spec.name + "' has nowhere to write - set queue_dir, or"
              " name a dir in its service()";
        return false;
    }
    return make_dir(dir, err);
}

/*
 * One opener at a time.
 *
 * Without this, a publish and the consumer's tick can both miss the registry
 * and both open the same path: `queue_file` creates under `<path>.tmp` and
 * renames it into place, so the second one finds its own temporary gone and
 * fails with
 *
 *     could not rename the new queue file into place [.../bad.queue.tmp]:
 *     No such file or directory
 *
 * which is what a publish saw. It also serialises applying a redeclaration
 * (TODO 516), which can open a file too. Both are rare, so serialising all of
 * it costs nothing, and the fast path in queue_for never takes it.
 */
std::mutex& opening() {
    static auto* m = new std::mutex();
    return *m;
}

bool same_declaration(const barch::foreign::queue_spec& a, const barch::foreign::queue_spec& b) {
    return a.name == b.name && a.space == b.space && a.call == b.call && a.user == b.user
        && a.durability == b.durability && a.dir == b.dir && a.poll == b.poll
        && a.max_attempts == b.max_attempts && a.batch == b.batch && a.enabled == b.enabled;
}

/**
 * `opening()` held. Make the entry for `name` match `spec` - TODO 516: open
 * the file if there's no entry, move to a new file if the directory changed,
 * and otherwise change the open queue in place. The consumer and a publish
 * read the spec from the entry, so a new call, user or space applies from the
 * next delivery.
 */
std::shared_ptr<queue> apply_locked(const std::string& name, const barch::foreign::queue_spec& spec,
                                    std::string& err) {
    std::string dir;
    if (!dir_for(spec, dir, err))
        return nullptr;
    sync_policy sync;
    if (!parse_durability(spec.durability, sync)) {
        err = "queue '" + name + "' has a durability this build cannot parse: " + spec.durability;
        return nullptr;
    }
    const std::string path = dir + "/" + name + ".queue";
    std::shared_ptr<queue> current;
    barch::foreign::queue_spec was;
    bool was_declared = true;
    {
        barch::lock_guard lock(reg().mut);
        auto found = reg().queues.find(name);
        if (found != reg().queues.end()) {
            current = found->second.file;
            was = found->second.spec;
            was_declared = found->second.declared;
        }
    }
    if (current && current->where() == path) {
        if (was_declared && same_declaration(was, spec))
            return current;
        try {
            current->set_policy(sync);
            current->set_max_attempts(spec.max_attempts);
        } catch (const std::exception& e) {
            err = std::string("could not apply the new declaration of queue '") + name + "': " + e.what();
            return nullptr;
        }
        barch::lock_guard lock(reg().mut);
        auto& slot = reg().queues[name];
        slot.spec = spec;
        slot.declared = true;
        slot.on_timer = sync.when == sync_when::on_demand;
        slot.on_checkpoint = sync.when == sync_when::checkpoint;
        barch::log({"queue", name, was_declared ? "follows its new declaration:" : "is declared again:",
                    "handing messages to", spec.space + ":" + spec.call, "as", spec.user,
                    "durability", spec.durability});
        return current;
    }
    // new, or moved to another directory
    std::shared_ptr<queue> file;
    try {
        file = std::make_shared<queue>(path, sync, spec.max_attempts);
    } catch (const std::exception& e) {
        err = std::string("could not open queue '") + name + "': " + e.what();
        return nullptr;
    }
    // read old size before taking reg().mut to avoid nesting queue::mut under reg().mut
    const uint64_t old_size = current ? current->size() : 0;
    {
        barch::lock_guard lock(reg().mut);
        auto& slot = reg().queues[name];
        if (current) {
            // what's in the old file stays there: nothing moves messages between
            // directories, and it's said out loud rather than done quietly
            barch::log({"queue", name, "moved from", current->where(), "to", path, "-",
                        old_size, "messages stay in the old file"});
        } else {
            barch::log({"queue", name, "at", dir, "durability", spec.durability,
                        "handing messages to", spec.space + ":" + spec.call});
        }
        // a delivery from the old file still out keeps `out` set, so nothing from
        // the new one goes out until it settles
        slot.spec = spec;
        slot.file = file;
        slot.declared = true;
        slot.on_timer = sync.when == sync_when::on_demand;
        slot.on_checkpoint = sync.when == sync_when::checkpoint;
    }
    return file;
}

/**
 * The queue called `name`, opening its file if this is the first time.
 *
 * The declarations are only consulted on a miss. Reading them means compiling
 * every one of them, which is fine once per queue and not fine per publish.
 * A queue whose declaration was removed is a miss too, and refused - TODO 516.
 */
std::shared_ptr<queue> queue_for(const std::string& name, std::string& err,
                                 barch::foreign::queue_spec* into = nullptr) {
    const auto cached = [&]() -> std::shared_ptr<queue> {
        barch::lock_guard lock(reg().mut);
        auto found = reg().queues.find(name);
        if (found == reg().queues.end() || !found->second.declared)
            return nullptr;
        if (into)
            *into = found->second.spec;
        return found->second.file;
    };
    if (auto f = cached())
        return f;
    std::lock_guard open_one(opening());
    // somebody may have finished opening it while this thread waited
    if (auto f = cached())
        return f;
    barch::foreign::queue_spec spec;
    bool declared = false;
    for (const auto& e : read_declarations()) {
        if (!e.parse_err.empty() || !e.spec.is_queue)
            continue;
        if (e.spec.name == name) {
            spec = e.spec;
            declared = true;
            break;
        }
    }
    if (!declared) {
        err = "no queue called '" + name + "' is declared under configuration:queues/";
        return nullptr;
    }
    auto file = apply_locked(name, spec, err);
    if (file && into)
        *into = spec;
    return file;
}

/**
 * Bring every open queue in line with the declarations - TODO 516. Called on a
 * rescan and by a tick once its copy is a poll old, so a declaration that changes
 * some other way (a LOAD, a replica) is followed within a poll too - TODO 1005.
 *
 * The declarations are read here, under opening(), not handed in. The tick used
 * to read them and then wait for the lock, and a SETF's own rescan could apply
 * a newer declaration in that gap, which the tick then undid with its older copy
 * until the next rescan. A durability changed from timer to each went back to
 * timer for the push straight after - TODO 604. Read under the lock, whoever
 * applies last has read last.
 */
void reconcile() {
    std::lock_guard open_one(opening());
    std::unordered_map<std::string, barch::foreign::queue_spec> want;
    auto all = read_declarations();
    for (const auto& e : all) {
        if (e.parse_err.empty() && e.spec.is_queue)
            want.emplace(e.spec.name, e.spec);      // the first declaration of a name wins
    }
    {
        barch::lock_guard lock(reg().mut);
        reg().declared = want;
        reg().declared_read = true;
        reg().entries = std::move(all);
        reg().read_at = std::chrono::steady_clock::now();
    }
    std::vector<std::string> names;
    {
        barch::lock_guard lock(reg().mut);
        for (const auto& kv : reg().queues)
            names.push_back(kv.first);
    }
    for (const auto& name : names) {
        auto w = want.find(name);
        if (w == want.end()) {
            std::shared_ptr<queue> dropped;
            {
                barch::lock_guard lock(reg().mut);
                auto& slot = reg().queues[name];
                if (slot.declared) {
                    slot.declared = false;
                    dropped = slot.file;
                }
            }
            if (dropped) {
                barch::log({"queue", name, "is no longer declared: pushes to it are refused, and",
                            (uint64_t) dropped->size(), "messages stay in", dropped->where()});
            }
            continue;
        }
        // replicated queues live in the space's log, not a local ring file
        {
            const auto target = w->second.space == "default" ? std::string{} : w->second.space;
            if (barch::keyspace_exists(target)) {
                auto sp = barch::get_keyspace(target);
                if (sp && sp->has_raft()) {
                    barch::lock_guard lock(reg().mut);
                    reg().queues[name].apply_err.clear();
                    continue;
                }
            }
        }
        std::string err;
        const bool ok = apply_locked(name, w->second, err) != nullptr;
        barch::lock_guard lock(reg().mut);
        auto& slot = reg().queues[name];
        if (!ok && err != slot.apply_err)
            barch::err({err});                      // once, not once a tick
        slot.apply_err = ok ? std::string() : err;
    }
}

/** what is known about one queue between ticks */
struct queue_state {
    bool running{false};
    uint64_t delivered{0};
    uint64_t failed{0};
    uint64_t dead{0};
    std::string last_error;
    /*
     * Not handed out before this, on the steady clock - TODO 1015. A failed head
     * waits retry_ms, which starts at first_retry_ms and doubles to the queue's
     * poll; a blocked one waits a poll. Without it a failure went straight back
     * round, and every push woke it again.
     */
    int64_t retry_at_ms{0};
    uint64_t retry_ms{0};
    uint64_t poll_ms{30000};
    // the space, call and user it was last handed out with: a change to any of
    // them may be the fix, so it ends the wait
    std::string handed_with;
};

static constexpr uint64_t first_retry_ms = 10;

static int64_t steady_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}

/** the snapshot status() reads, so it never touches the strand's own state */
struct queue_view {
    bool running{false};
    uint64_t delivered{0};
    uint64_t failed{0};
    uint64_t dead{0};
    uint32_t waiting{0};
    uint32_t in_dead{0};
    std::string last_error;
};

shared_slot<const heap::string_map<queue_view>>& views() {
    static auto* v = new shared_slot<const heap::string_map<queue_view>>();
    return *v;
}

/** how one delivery went */
struct outcome {
    bool handled{false};    // the handler ran and said yes: remove the message
    bool blocked{false};    // nothing to do with the message: leave it, no attempt
    std::string err;
};

/*
 * One message handed out, from the claim to its outcome - TODO 517.
 *
 * Settling it is the queue's business, not the consumer's: remove() on a
 * success, failed() on a failure, then give the claim back. The queue is
 * thread safe and stays open across a server restart, so this can run on
 * whatever thread the handler finished on, whether or not the consumer that
 * fired it is still there. It used to go through that consumer's strand, and
 * after a restart it was thrown away: a success was never removed and a
 * failure never counted.
 *
 * Settled exactly once. If it's dropped without being settled - the handler
 * never ran because its io_context went with a restart - the claim is given
 * back and the message stays for the next delivery, with no attempt counted.
 */
/*
 * A ring file's message is settled on the file, a replicated queue's through the
 * space's log (TODO 682), so what settling does is handed in.
 */
struct delivery {
    std::string name;
    /** the head, and the messages behind it in a batch - TODO 1011 */
    std::vector<message> ms;
    /**
     * Remove the message or count the failure. Sets `dead` when dead lettered.
     * Returns false with `err` when settling itself failed (e.g. Raft error).
     */
    std::function<bool(const outcome&, bool& dead, std::string& err)> settle_message;
    /** give the claim back */
    std::function<void()> give_back;
    /** whether more is waiting, to go straight round again */
    std::function<bool()> more;
    std::atomic<bool> settled{false};

    delivery(std::string name, std::vector<message> ms) : name(std::move(name)), ms(std::move(ms)) {}
    delivery(const delivery&) = delete;
    delivery& operator=(const delivery&) = delete;

    ~delivery() {
        if (!settled.exchange(true)) {
            give_back();
            wake_current();
        }
    }

    /** false when already settled. `dead` says dead lettered; `settled_ok` says settle succeeded */
    bool settle(const outcome& out, bool& dead, bool& settled_ok, std::string& settle_err) {
        dead = false;
        settled_ok = true;
        settle_err.clear();
        if (settled.exchange(true))
            return false;
        try {
            settled_ok = settle_message(out, dead, settle_err);
        } catch (const std::exception& e) {
            settled_ok = false;
            settle_err = e.what();
            barch::err({"queue", name, "could not settle message", ms.front().sequence, e.what()});
        }
        give_back();            // after the remove, so nobody peeks the old head
        return true;
    }
};

/*
 * "default" is how a declaration names the default space, and the default space
 * has no name of its own - the same translation cron's target_space does, and
 * needed for the same reason: without it every declaration that says
 * space = "default" reports that the space is not loaded, forever.
 */
std::string target_space(const std::string& declared) {
    return declared == "default" ? std::string{} : declared;
}

/**
 * Every declaration as reconcile() last read them - TODO 1005. Read again first
 * if that was `max_age_ms` ago or more, or never.
 */
heap::vector<barch::functions::queue_entry> declarations_within(uint64_t max_age_ms) {
    bool stale = false;
    {
        barch::lock_guard lock(reg().mut);
        stale = !reg().declared_read
                || std::chrono::steady_clock::now() - reg().read_at
                   >= std::chrono::milliseconds(max_age_ms);
    }
    if (stale)
        reconcile();
    barch::lock_guard lock(reg().mut);
    return reg().entries;
}

/** the declaration of `name`, from what reconcile() last read */
bool find_declared(const std::string& name, barch::foreign::queue_spec& spec, std::string& err) {
    bool read = false;
    {
        barch::lock_guard lock(reg().mut);
        read = reg().declared_read;
    }
    if (!read)
        reconcile();
    barch::lock_guard lock(reg().mut);
    auto found = reg().declared.find(name);
    if (found == reg().declared.end()) {
        err = "no queue called '" + name + "' is declared under configuration:queues/";
        return false;
    }
    spec = found->second;
    return true;
}

/** the queue's space when it's replicated with Raft, or null - TODO 682 */
barch::key_space_ptr replicated_target(const barch::foreign::queue_spec& spec) {
    const auto name = target_space(spec.space);
    if (!barch::keyspace_exists(name))
        return nullptr;
    auto space = barch::get_keyspace(name);
    return space && space->has_raft() ? space : nullptr;
}

/*
 * A queue kept in its replicated space - TODO 682.
 *
 * The messages are meta keys under `queue/<name>/`: `head` is the eldest message's
 * sequence and `tail` the next one to give out, so the queue is empty when they're
 * equal and a sequence never goes backwards. `m/<seq>` is a message and `a/<seq>`
 * how many deliveries of it have started. Dead letters are `d/<n>` between `dhead`
 * and `dtail`, each "<seq> <message>".
 *
 * Reading is any member's own copy. Writing happens only inside a run from the log,
 * which every member makes at the same place, so the keys are the same everywhere.
 * That's why the writes check the head: a leader that peeked a head it hadn't
 * caught up on asks for a message that's gone, and the entry changes nothing.
 */
namespace replicated {
    /** the shard every key of queue `q` is kept in: its `head` key's - TODO 690 */
    size_t anchor_shard(const barch::key_space_ptr& space, const std::string& q) {
        composite c;
        return space->get_shard_index(barch::meta::key(c, "queue/" + q + "/head"));
    }

    /*
     * A queue's keys all in one shard - TODO 690. In a space split over several groups,
     * an entry in one group's log that wrote keys of another's was made outside that
     * one's log, at a different point on each member (TODO 689). So every key of a
     * queue carries the smallest suffix `#<n>` that lands it in the shard its `head`
     * is in, and the queue's entries go in that shard's group's log. A shard moves to
     * another group whole, so the queue moves with it. Names sort together in a range
     * sharded space, so there `#<n>` is rarely needed and can't help across a range
     * boundary: such a key is refused rather than put in another shard.
     */
    std::string placed(const barch::key_space_ptr& space, const std::string& q, const std::string& plain) {
        auto name = barch::meta::name_in_shard(space, plain, anchor_shard(space, q));
        if (name.empty())
            throw std::runtime_error("queue " + q + ": no name for " + plain + " lands in the queue's shard");
        return name;
    }

    std::string key(const barch::key_space_ptr& space, const std::string& q, const char* what) {
        return placed(space, q, "queue/" + q + "/" + what);
    }

    std::string key(const barch::key_space_ptr& space, const std::string& q, const char* what, uint64_t n) {
        return placed(space, q, "queue/" + q + "/" + what + "/" + std::to_string(n));
    }

    uint64_t number(const barch::key_space_ptr& space, const std::string& k, uint64_t otherwise) {
        std::string v;
        if (!barch::meta::get(space, k, v))
            return otherwise;
        try {
            return std::stoull(v);
        } catch (const std::exception&) {
            return otherwise;
        }
    }

    void put(const barch::key_space_ptr& space, const std::string& k, const std::string& v) {
        std::string err;
        if (!barch::meta::set(space, k, v, err))
            throw std::runtime_error("could not write " + k + ": " + err);
    }

    uint32_t waiting(const barch::key_space_ptr& space, const std::string& q) {
        const auto head = number(space, key(space, q, "head"), 1), tail = number(space, key(space, q, "tail"), 1);
        return tail > head ? (uint32_t) (tail - head) : 0;
    }

    uint32_t dead(const barch::key_space_ptr& space, const std::string& q) {
        const auto head = number(space, key(space, q, "dhead"), 1), tail = number(space, key(space, q, "dtail"), 1);
        return tail > head ? (uint32_t) (tail - head) : 0;
    }

    bool peek(const barch::key_space_ptr& space, const std::string& q, message& m) {
        const auto head = number(space, key(space, q, "head"), 1), tail = number(space, key(space, q, "tail"), 1);
        if (head >= tail || !barch::meta::get(space, key(space, q, "m", head), m.data))
            return false;
        m.sequence = head;
        m.attempts = (uint32_t) number(space, key(space, q, "a", head), 0);
        return true;
    }

    /** from here down, inside a run from the log only */
    uint64_t push(const barch::key_space_ptr& space, const std::string& q, const std::string& data) {
        const auto seq = number(space, key(space, q, "tail"), 1);
        put(space, key(space, q, "m", seq), data);
        put(space, key(space, q, "tail"), std::to_string(seq + 1));
        return seq;
    }

    /** false when `seq` isn't the head */
    bool at_head(const barch::key_space_ptr& space, const std::string& q, uint64_t seq) {
        return number(space, key(space, q, "head"), 1) == seq && seq < number(space, key(space, q, "tail"), 1);
    }

    void drop_head(const barch::key_space_ptr& space, const std::string& q, uint64_t seq) {
        barch::meta::remove(space, key(space, q, "m", seq));
        barch::meta::remove(space, key(space, q, "a", seq));
        put(space, key(space, q, "head"), std::to_string(seq + 1));
    }

    /** a delivery of the head began: counted now, so one that never ends counts too */
    int64_t started(const barch::key_space_ptr& space, const std::string& q, uint64_t seq) {
        if (!at_head(space, q, seq))
            return 0;
        put(space, key(space, q, "a", seq), std::to_string(number(space, key(space, q, "a", seq), 0) + 1));
        return 1;
    }

    int64_t done(const barch::key_space_ptr& space, const std::string& q, uint64_t seq) {
        if (!at_head(space, q, seq))
            return 0;
        drop_head(space, q, seq);
        return 1;
    }

    /**
     * The head failed. Its attempt was counted when it started, so this only dead
     * letters it once `max_attempts` have started. 2 when it was dead lettered.
     */
    int64_t failed(const barch::key_space_ptr& space, const std::string& q, uint64_t seq,
                   uint64_t max_attempts) {
        if (!at_head(space, q, seq))
            return 0;
        if (number(space, key(space, q, "a", seq), 0) < max_attempts)
            return 1;
        std::string data;
        barch::meta::get(space, key(space, q, "m", seq), data);
        const auto at = number(space, key(space, q, "dtail"), 1);
        put(space, key(space, q, "d", at), std::to_string(seq) + " " + data);
        put(space, key(space, q, "dtail"), std::to_string(at + 1));
        drop_head(space, q, seq);
        return 2;
    }
}

/** what the leader's caller gets back from a queue entry */
struct log_reply : barch::cluster::command_reply {
    int64_t value{0};
    std::string err;
    [[nodiscard]] std::string error() const override { return err; }
    [[nodiscard]] std::string result() const override { return std::to_string(value); }
};

/**
 * Put a queue entry in `space`'s log and wait for every member to run it - TODO 682.
 * On a member that doesn't lead the space it's refused with NOTLEADER. `result` is
 * the leader's own run's answer.
 */
bool log_entry(const barch::key_space_ptr& space, const std::vector<std::string>& words,
               int64_t& result, std::string& err) {
    std::vector<std::string> entry{log_word};
    entry.insert(entry.end(), words.begin(), words.end());
    barch::cluster::reply_ptr reply;
    // in the log of the group holding the queue's shard - TODO 690
    const auto via = words.size() > 1 ? space->raft_for_shard(replicated::anchor_shard(space, words[1])) : nullptr;
    if (!barch::cluster::log_server_command(space, entry, reply, err, via))
        return false;
    const auto* r = dynamic_cast<const log_reply*>(reply.get());
    if (!r && reply) {
        // run by the leader of a split space's group led elsewhere - TODO 690
        if (auto e = reply->error(); !e.empty()) {
            err = e;
            return false;
        }
        try {
            result = std::stoll(reply->result());
        } catch (const std::exception&) {
            result = 0;
        }
        return true;
    }
    if (!r) {
        err = "ERR the queue entry ran on every member but its reply here was lost";
        return false;
    }
    if (!r->err.empty()) {
        err = r->err;
        return false;
    }
    result = r->value;
    return true;
}

/*
 * Messages a node held in its ring file before the queue's space was replicated -
 * TODO 682. The member leading the space moves them into the log, eldest first, each
 * one gone from the file once the log has it. Another member's file waits until it
 * leads. Nothing opens a file for a replicated queue otherwise.
 */
void move_file_into_log(const std::string& name, const barch::foreign::queue_spec& spec,
                        const barch::key_space_ptr& space) {
    const std::string dir = spec.dir.empty() ? barch::get_queue_dir() : barch::data_path(spec.dir);
    struct stat st{};
    if (dir.empty() || ::stat((dir + "/" + name + ".queue").c_str(), &st) != 0)
        return;
    std::string err;
    auto file = queue_for(name, err, nullptr);
    if (!file || file->empty())
        return;
    // wait if a local file delivery is still in flight
    if (!claim(name))
        return;
    struct release_guard {
        const std::string& qname;
        ~release_guard() { release(qname); }
    } guard{name};
    const auto had = file->size();
    uint64_t moved = 0;
    message m;
    try {
        while (file->peek(m)) {
            int64_t seq = 0;
            if (!log_entry(space, {"PUSH", name, m.data}, seq, err))
                break;
            file->remove();
            ++moved;
        }
        // commit held removals if the local file used checkpoint durability
        if (moved > 0)
            file->checkpoint(file->removal_mark());
    } catch (const std::exception& e) {
        err = e.what();
    }
    barch::log({"queue", name, "moved", (uint64_t) (had - file->size()), "messages from", file->where(),
                "into", space->get_canonical_name() + "'s log", err.empty() ? "" : "- stopped:", err});
}

std::shared_ptr<delivery> file_delivery(const std::string& name, const std::shared_ptr<queue>& file,
                                        std::vector<message> ms) {
    const auto n = (uint32_t) ms.size();
    const auto head = ms.front(), last = ms.back();
    auto d = std::make_shared<delivery>(name, std::move(ms));
    d->settle_message = [file, n, head, last](const outcome& out, bool& dead, std::string&) {
        if (out.handled)
            file->remove(n);
        else if (out.blocked)
            return true;
        else if (n > 1)
            file->batch_failed(last.sequence);   // counted when they go out alone
        else
            dead = file->failed(head);
        return true;
    };
    d->give_back = [name] { release(name); };
    d->more = [file] { return !file->empty(); };
    return d;
}

/*
 * Settled by an entry in the space's log - TODO 682. A member that stopped leading
 * since has its entry refused, and the message stays at the head for the new leader
 * to hand out: at least once, as with a crash.
 */
std::shared_ptr<delivery> replicated_delivery(const std::string& name, const barch::key_space_ptr& space,
                                              uint32_t max_attempts, const message& m) {
    auto d = std::make_shared<delivery>(name, std::vector<message>{m});
    d->settle_message = [name, space, max_attempts, seq = m.sequence](const outcome& out,
                                                                      bool& dead,
                                                                      std::string& err) {
        if (out.blocked)
            return true;
        int64_t result = 0;
        const bool logged = out.handled
            ? log_entry(space, {"DONE", name, std::to_string(seq)}, result, err)
            : log_entry(space, {"FAILED", name, std::to_string(seq), std::to_string(max_attempts)}, result, err);
        if (!logged) {
            if (err.empty())
                err = "could not settle message in the log";
            barch::err({"queue", name, "could not settle message", seq, "-", err});
            return false;
        }
        dead = result == 2;
        return true;
    };
    d->give_back = [name] { release_replicated(name); };
    d->more = [space, name] {
        try {
            return replicated::waiting(space, name) > 0;
        } catch (const std::exception&) {
            return false;
        }
    };
    return d;
}

/**
 * Check whether `spec` can run right now (target space exists and user may call).
 * Checked before recording STARTED so blocked deliveries never burn attempts or
 * grow the ring/log.
 */
bool can_deliver_now(const barch::foreign::queue_spec& spec, const std::string& head_data,
                     std::string& refused, barch::key_space_ptr* space_out = nullptr) {
    const auto target = target_space(spec.space);
    auto space = barch::keyspace_exists(target) ? barch::get_keyspace(target) : nullptr;
    if (!space) {
        // neither open nor saved: a saved one is opened above - TODO 439
        refused = "target space '" + spec.space + "' does not exist";
        return false;
    }
    if (!barch::functions::may_call(space, spec.user, spec.call, head_data, refused))
        return false;
    if (space_out)
        *space_out = std::move(space);
    return true;
}

/*
 * Hand a message, or a batch of them, to its function. Each message is three
 * arguments - the message, its sequence, its attempts - eldest first, so a
 * handler written for one message reads a batch of one the same way.
 *
 * `blocked` is the distinction that matters here. A handler that throws has
 * failed, and the attempt is counted against the message - enough of those and
 * it is dead lettered. A target space that is not loaded has not failed at all,
 * and counting it would dead letter perfectly good messages during the window
 * where a space has not finished loading. So that case leaves the message and
 * its count exactly as they were, and says so once per tick instead.
 */
void deliver(const barch::foreign::queue_spec& spec, const std::vector<message>& ms,
             std::function<void(outcome)> answer) {
    // exactly one answer, even if something throws after the handler has already
    // answered through the completion
    auto once = std::make_shared<std::atomic<bool>>(false);
    auto reply = [once, answer = std::move(answer)](outcome out) {
        if (!once->exchange(true))
            answer(std::move(out));
    };
    try {
        barch::key_space_ptr space;
        std::string refused;
        if (!can_deliver_now(spec, ms.empty() ? std::string() : ms.front().data, refused, &space)) {
            reply(outcome{false, true, std::move(refused)});
            return;
        }
        heap::vector<std::string> args;
        args.reserve(ms.size() * 3);
        for (const auto& m : ms) {
            args.push_back(m.data);
            args.push_back(std::to_string(m.sequence));
            args.push_back(std::to_string(m.attempts));
        }
        /*
         * A replicated space's handler that runs from the log goes through it, so
         * every member runs it once and the writes land whole - TODO 682. Only the
         * leader gets here. It waits for the commit, on this worker thread, as
         * cron's call does.
         */
        if (space->has_raft()
            && barch::functions::replication_of(space, spec.call) == barch::functions::replication::log) {
            Variable out;
            std::string err;
            if (barch::functions::call_as_logged(space, spec.user, spec.call, args, out, err))
                reply(outcome{true, false, {}});
            else
                reply(outcome{false, false, err.empty() ? "the handler failed" : err});
            return;
        }
        // asynchronous: a handler parked on I/O holds no thread of the consumer's,
        // and its outcome arrives from the function pool when it ends - TODO 436
        barch::functions::call_as_async(space, spec.user, spec.call, args,
            [reply](bool ok, Variable, std::string err) {
                if (ok)
                    reply(outcome{true, false, {}});
                else
                    reply(outcome{false, false, err.empty() ? "the handler failed" : err});
            });
    } catch (const std::exception& e) {
        // this runs on a worker thread, so an exception that escaped would be an
        // uncaught one and take the process down - the one thing a message must
        // not be able to do to an otherwise fine server
        reply(outcome{false, false, e.what()});
    } catch (...) {
        reply(outcome{false, false, "the handler threw something that was not a std::exception"});
    }
}

struct consumer : std::enable_shared_from_this<consumer> {
    explicit consumer(asio::io_context& io)
        : io(io), strand(asio::make_strand(io)), timer(strand) {}

    asio::io_context& io;
    asio::strand<asio::io_context::executor_type> strand;
    asio::steady_timer timer;
    std::atomic<bool> stopping{false};
    /** stop() stopped waiting for handlers, so a late one must not post */
    std::atomic<bool> abandoned{false};
    /*
     * Held from the check of stopping or abandoned to the post it allows, and by
     * stop while it sets them - TODO 941. Apart, a wake or a finished handler could
     * check, then stop set the flag and return, then server::start destroy the
     * io_context, and then the post landed on it. Nothing waits or takes another
     * lock under it: asio::post never runs the handler there.
     */
    std::mutex post_mu;
    std::atomic<int64_t> pending{0};
    /*
     * A wake's tick is posted and has not started - TODO 1005. Every push wakes
     * the consumer, and each wake posted its own tick, so a busy queue had
     * thousands waiting ahead of the deliveries' record(). One serves them all:
     * the tick clears this before it looks, so a push it misses posts again.
     */
    std::atomic<bool> wake_queued{false};
    /** strand only, from here down */
    heap::string_map<queue_state> states;

    std::shared_ptr<void> token() {
        pending.fetch_add(1, std::memory_order_acq_rel);
        auto self = shared_from_this();
        return std::shared_ptr<void>(this, [self](void*) {
            self->pending.fetch_sub(1, std::memory_order_acq_rel);
        });
    }

    void begin() {
        auto self = shared_from_this();
        auto t = token();
        // the registry outlives a consumer, so a new one reads afresh
        asio::post(strand, [this, self, t]() {
            reconcile();
            tick();
        });
    }

    void wake() {
        std::lock_guard g(post_mu);
        if (!barch::wake_core::may_post(barch::wake_core::poster::wake, stopping.load(), abandoned.load()))
            return;
        if (wake_queued.exchange(true, std::memory_order_acq_rel))
            return;             // the tick already posted will see this push
        auto self = shared_from_this();
        auto t = token();
        asio::post(strand, [this, self, t]() {
            // an exchange, not a store: it reads the pusher's exchange, so the
            // message that push wrote is there for this tick to see
            wake_queued.exchange(false, std::memory_order_acq_rel);
            tick();
        });
    }

    /** strand only */
    void publish_views() {
        auto snap = std::make_shared<heap::string_map<queue_view>>();
        for (const auto& kv : states) {
            queue_view v;
            v.running = is_out(kv.first);   // the registry's, which outlives a consumer
            v.delivered = kv.second.delivered;
            v.failed = kv.second.failed;
            v.dead = kv.second.dead;
            v.last_error = kv.second.last_error;
            std::string err;
            barch::foreign::queue_spec spec;
            if (find_declared(kv.first, spec, err)) {
                if (auto space = replicated_target(spec)) {
                    try {
                        v.waiting = replicated::waiting(space, kv.first);
                        v.in_dead = replicated::dead(space, kv.first);
                    } catch (const std::exception&) {
                    }
                    (*snap)[kv.first] = v;
                    continue;
                }
            }
            // read already-open local queues directly; never open files or recompile
            // declarations from publish_views()
            std::shared_ptr<queue> f;
            {
                barch::lock_guard lock(reg().mut);
                auto found = reg().queues.find(kv.first);
                if (found != reg().queues.end())
                    f = found->second.file;
            }
            if (f) {
                v.waiting = f->size();
                v.in_dead = f->dead_size();
            }
            (*snap)[kv.first] = v;
        }
        store_slot<const heap::string_map<queue_view>>(views(), snap);
    }

    /** strand only */
    void arm(uint64_t wait_ms) {
        if (stopping.load())
            return;
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
        armed_until = until;
        timer_armed = true;
        auto self = shared_from_this();
        auto t = token();
        timer.expires_at(until);
        timer.async_wait([this, self, t, until](const std::error_code& ec) {
            if (ec || stopping.load())
                return;
            if (armed_until == until)
                timer_armed = false;
            tick();
        });
    }

    /** strand only: arm only if no earlier wakeup is already scheduled */
    void arm_if_sooner(uint64_t wait_ms) {
        if (stopping.load())
            return;
        const auto target = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
        if (!timer_armed || target < armed_until)
            arm(wait_ms);
    }

    /** strand only */
    void fire(const barch::foreign::queue_spec& spec, const std::shared_ptr<delivery>& d) {
        auto self = shared_from_this();
        auto t = token();
        asio::post(io, [this, self, t, spec, d]() {
            // stopping: `d` goes unsettled, which gives the claim back and
            // leaves the message for the next consumer
            if (stopping.load())
                return;
            // the token rides with the completion, so stop() waits for a handler
            // that is still out on I/O the same as one that is running
            deliver(spec, d->ms, [this, self, t, d](outcome out) {
                bool dead = false;
                bool settled_ok = true;
                std::string settle_err;
                if (!d->settle(out, dead, settled_ok, settle_err))
                    return;
                {
                    std::lock_guard g(post_mu);
                    if (barch::wake_core::may_post(barch::wake_core::poster::completion,
                                                   stopping.load(), abandoned.load())) {
                        record(d->name, std::move(out), dead, settled_ok, std::move(settle_err),
                               d->ms.size(), d->more);
                        return;
                    }
                }
                // stop() gave up waiting and its context may be gone: the message
                // is settled, only this consumer's counters are lost. Outside the
                // lock, since the current consumer may be this one
                wake_current();
            });
        });
    }

    /**
     * any thread: one settled delivery, back to the strand for accounting and
     * scheduling the next pickup. The delivery already settled the message on
     * the queue (or Raft log) before posting here.
     */
    void record(const std::string& name, outcome out, bool dead, bool settled_ok,
                std::string settle_err, size_t count, std::function<bool()> more) {
        auto self = shared_from_this();
        auto t = token();
        asio::post(strand, [this, self, t, name, out = std::move(out), dead, settled_ok,
                            settle_err = std::move(settle_err), count, more = std::move(more)]() {
            auto& s = states[name];
            s.running = false;
            auto apply_backoff = [&]() {
                const uint64_t doubled = s.retry_ms > s.poll_ms / 2 ? s.poll_ms : s.retry_ms * 2;
                s.retry_ms = s.retry_ms ? doubled : std::min(s.poll_ms, first_retry_ms);
                s.retry_at_ms = steady_ms() + (int64_t) s.retry_ms;
            };
            if (!settled_ok) {
                s.last_error = settle_err.empty() ? "could not settle the delivery" : settle_err;
                apply_backoff();
            } else if (out.handled) {
                s.delivered += count;
                s.last_error.clear();
                s.retry_ms = 0;
                s.retry_at_ms = 0;
            } else if (out.blocked) {
                // not the message's fault: no attempt counted, nothing removed
                s.last_error = out.err;
                s.retry_at_ms = steady_ms() + (int64_t) s.poll_ms;
            } else {
                ++s.failed;
                if (dead)
                    ++s.dead;
                s.last_error = out.err;
                // a dead lettered head is gone, so the next one goes at once
                if (dead) {
                    s.retry_ms = 0;
                    s.retry_at_ms = 0;
                } else {
                    apply_backoff();
                }
            }
            publish_views();
            // straight back round while there is more, rather than waiting for a
            // poll: a backlog left by a restart should drain at once. A head that
            // must wait is skipped by the tick, which arms for it
            bool has_more = false;
            try {
                has_more = more();
            } catch (const std::exception&) {
            }
            if (has_more)
                tick();
            else
                arm_if_sooner(idle_wait());
        });
    }

    /** strand only. the shortest poll any declared queue asked for */
    uint64_t idle_wait() const {
        return poll_ms;
    }

    /** strand only */
    void tick() {
        if (stopping.load())
            return;
        /*
         * An open queue follows its declaration, or stops taking pushes - TODO 516.
         * A rescan reconciles at once, so only a change made some other way waits
         * for this, a poll at most. Reading them on every tick starved a busy
         * queue - TODO 1005.
         */
        auto declared = declarations_within(idle_wait());
        uint64_t shortest_poll = 300000;     // five minutes if nothing says otherwise
        uint64_t next_wait = 300000;
        std::unordered_set<std::string> seen_names;
        std::unordered_set<std::string> live_keys;
        for (auto& e : declared) {
            if (!e.spec.is_queue && e.parse_err.empty())
                continue;
            const std::string key = e.spec.name.empty() ? e.name : e.spec.name;
            live_keys.insert(key);
            // first valid declaration of a queue name wins, matching reconcile()
            if (e.parse_err.empty() && !seen_names.insert(e.spec.name).second)
                continue;
            auto& s = states[key];
            if (!e.parse_err.empty()) {
                s.last_error = e.parse_err;
                continue;
            }
            uint64_t ms = 30000;
            std::string perr;
            if (barch::cron::parse_duration(e.spec.poll, ms, perr) && ms > 0) {
                shortest_poll = std::min(shortest_poll, ms);
                next_wait = std::min(next_wait, ms);
            } else {
                ms = 30000;
            }
            s.poll_ms = ms;
            if (!e.spec.enabled || s.running)
                continue;
            std::string with = e.spec.space + '\n' + e.spec.call + '\n' + e.spec.user;
            if (s.retry_at_ms) {
                const int64_t left = s.retry_at_ms - steady_ms();
                if (left > 0 && with == s.handed_with) {
                    next_wait = std::min(next_wait, (uint64_t) left);
                    continue;
                }
                s.retry_at_ms = 0;
            }
            s.handed_with = std::move(with);
            if (auto space = replicated_target(e.spec)) {
                hand_out_replicated(e.spec, space, s, next_wait);
                continue;
            }
            std::string err;
            barch::foreign::queue_spec spec;
            auto file = queue_for(e.spec.name, err, &spec);
            if (!file) {
                s.last_error = err;
                continue;
            }
            // a delivery from before a server restart may still be out - TODO 517
            if (!claim(e.spec.name))
                continue;
            std::vector<message> batch;
            try {
                if (!file->peek_batch(batch, spec.batch)) {
                    release(e.spec.name);
                    continue;           // nothing waiting
                }
            } catch (const std::exception& ex) {
                release(e.spec.name);
                s.last_error = std::string("could not read the queue: ") + ex.what();
                continue;
            }
            std::string refused;
            if (!can_deliver_now(spec, batch.front().data, refused)) {
                release(e.spec.name);
                s.last_error = std::move(refused);
                s.retry_at_ms = steady_ms() + (int64_t) s.poll_ms;
                next_wait = std::min(next_wait, s.poll_ms);
                continue;
            }
            /*
             * On disk before the handler runs, so a handler that takes the
             * process down still counts as an attempt - TODO 511. If it can't
             * be written, the handler doesn't run: an uncounted delivery is how
             * a poison message crash looped.
             */
            try {
                file->started(batch.front());     // the head's: see queue::peek_batch
            } catch (const std::exception& ex) {
                release(e.spec.name);
                s.last_error = std::string("could not record the delivery: ") + ex.what();
                continue;
            }
            s.running = true;
            fire(spec, file_delivery(e.spec.name, file, std::move(batch)));
        }
        for (auto it = states.begin(); it != states.end();) {
            if (!it->second.running && !live_keys.count(it->first))
                it = states.erase(it);
            else
                ++it;
        }
        poll_ms = shortest_poll;
        publish_views();
        // a replicated head that moved under a peek is looked at again soon
        arm(again ? std::min<uint64_t>(next_wait, 10) : next_wait);
        again = false;
    }

    /**
     * strand only. A replicated queue's head, handed out by the member leading its
     * space - TODO 682. The rest hold the same messages and hand nothing out.
     */
    void hand_out_replicated(const barch::foreign::queue_spec& spec, const barch::key_space_ptr& space,
                             queue_state& s, uint64_t& next_wait) {
        // the member leading the group that holds the queue's shard - TODO 690
        const auto via = space->raft_for_shard(replicated::anchor_shard(space, spec.name));
        if (!via || !via->leader())
            return;
        move_file_into_log(spec.name, spec, space);
        if (!claim_replicated(spec.name))
            return;
        message m;
        std::string err;
        int64_t result = 0;
        try {
            if (!replicated::peek(space, spec.name, m)) {
                release_replicated(spec.name);
                return;
            }
            /*
             * Started max_attempts times and never finished, which is how the ring
             * file counts a delivery a crash or a failover cut short: dead
             * lettered rather than handed out again.
             */
            if (m.attempts >= spec.max_attempts) {
                if (log_entry(space, {"FAILED", spec.name, std::to_string(m.sequence),
                                      std::to_string(spec.max_attempts)}, result, err) && result == 2) {
                    ++s.failed;
                    ++s.dead;
                }
                release_replicated(spec.name);
                if (!err.empty())
                    s.last_error = err;
                else
                    again = true;
                return;
            }
            std::string refused;
            if (!can_deliver_now(spec, m.data, refused)) {
                release_replicated(spec.name);
                s.last_error = std::move(refused);
                s.retry_at_ms = steady_ms() + (int64_t) s.poll_ms;
                next_wait = std::min(next_wait, s.poll_ms);
                return;
            }
            /*
             * In the log before the handler runs, so a delivery that never ends
             * still counts. Not the head any more means this member read its copy
             * before it caught up; the commit has caught it up, so look again.
             */
            if (!log_entry(space, {"STARTED", spec.name, std::to_string(m.sequence)}, result, err)
                || result == 0) {
                release_replicated(spec.name);
                if (!err.empty())
                    s.last_error = "could not record the delivery: " + err;
                again = result == 0 && err.empty();
                return;
            }
        } catch (const std::exception& ex) {
            release_replicated(spec.name);
            s.last_error = std::string("could not read the queue: ") + ex.what();
            return;
        }
        s.running = true;
        fire(spec, replicated_delivery(spec.name, space, spec.max_attempts, m));
    }

    /** strand only: tick again shortly */
    bool again{false};
    bool timer_armed{false};
    std::chrono::steady_clock::time_point armed_until{};

    uint64_t poll_ms{30000};
};

shared_slot<consumer>& current() {
    static auto* s = new shared_slot<consumer>();
    return *s;
}

std::mutex& lifecycle_mu() {
    static auto* m = new std::mutex();
    return *m;
}

void wake_current() {
    if (auto c = load_slot(current()))
        c->wake();
}

} // namespace

bool parse_durability(const std::string& text, sync_policy& into) {
    if (text == "checkpoint") {
        into = {sync_when::checkpoint, 0};
        return true;
    }
    aof_sync_setting setting;
    if (!barch::parse_durability(text, setting))
        return false;
    into = policy_of(setting);
    return true;
}

void checkpoint_queues() {
    std::vector<std::pair<std::string, std::shared_ptr<queue>>> due;
    {
        barch::lock_guard lock(reg().mut);
        for (const auto& [name, q] : reg().queues)
            if (q.on_checkpoint)
                due.emplace_back(name, q.file);
    }
    // the marks come first: a removal made after them may have writes that
    // the change log sync below misses
    std::vector<uint64_t> marks;
    marks.reserve(due.size());
    for (const auto& q : due)
        marks.push_back(q.second->removal_mark());
    sync_change_logs();
    for (size_t i = 0; i < due.size(); ++i)
        due[i].second->checkpoint(marks[i]);
}

void sync_change_logs() {
    barch::all_spaces([](const std::string&, const barch::key_space_ptr& space) {
        if (const auto& log = space->get_change_log())
            log->sync_committed();
    });
}

void sync_timer_queues() {
    // every space's maintenance thread calls this; once a poll interval is enough
    static std::atomic<int64_t> last_ms{0};
    const auto now = steady_ms();
    int64_t was = last_ms.load();
    if (now - was < (int64_t) barch::get_maintenance_poll_delay()
        || !last_ms.compare_exchange_strong(was, now))
        return;
    std::vector<std::pair<std::string, std::shared_ptr<queue>>> due;
    {
        barch::lock_guard lock(reg().mut);
        for (const auto& [name, q] : reg().queues)
            if (q.on_timer)
                due.emplace_back(name, q.file);
    }
    // outside the registry lock: a sync can take a while, and publishes need it
    for (const auto& [name, file] : due) {
        try {
            file->sync();
        } catch (const std::exception& e) {
            barch::err({"could not sync queue", name, e.what()});
        }
    }
}

void request_rescan() {
    /*
     * Here and now, not only on the consumer's next tick - TODO 516. There may
     * be no consumer (no server yet), and a push right after the declaration
     * changed must already see the change: that's what makes a removed queue
     * refuse it, and a changed user apply from the next delivery on.
     */
    reconcile();
    wake_current();
}

bool publish(const std::string& name, const std::string& data,
             uint64_t& sequence, std::string& err) {
    barch::foreign::queue_spec spec;
    if (!find_declared(name, spec, err))
        return false;
    /*
     * A replicated space keeps the queue - TODO 682. The push is an entry in its log,
     * on every member's copy before this answers; a member that doesn't lead the
     * space answers NOTLEADER. A run from the log is already in it, on every member,
     * so it pushes here, the same as its other writes, and only to its own space.
     */
    if (auto space = replicated_target(spec)) {
        if (barch::functions::running_from_log()) {
            if (!space->log_run_here()) {
                err = "queue '" + name + "' is on another space, and a run from the log reaches only its own";
                return false;
            }
            if (!barch::cluster::run_takes_shard(replicated::anchor_shard(space, name))) {
                err = "queue '" + name + "' lives in another Raft group of space '" + spec.space
                      + "', and a run from the log reaches only its own group";
                return false;
            }
            try {
                sequence = replicated::push(space, name, data);
            } catch (const std::exception& e) {
                err = std::string("could not write to queue '") + name + "': " + e.what();
                return false;
            }
            wake_current();
            return true;
        }
        int64_t seq = 0;
        if (!log_entry(space, {"PUSH", name, data}, seq, err))
            return false;
        sequence = (uint64_t) seq;
        return true;            // the run woke the consumer
    }
    if (barch::functions::running_from_log()) {
        // every member makes the run, and each would put the message in its own file
        err = "queue '" + name + "' keeps its messages on each node, and a run from the log runs on"
              " every member";
        return false;
    }
    auto file = queue_for(name, err);
    if (!file)
        return false;
    try {
        sequence = file->publish(data);
    } catch (const std::exception& e) {
        err = std::string("could not write to queue '") + name + "': " + e.what();
        return false;
    }
    /*
     * Wake the consumer now the message is on disk, not before. Waking first
     * would let the consumer look, find nothing, and go back to sleep for a
     * whole poll interval with a message sitting there.
     */
    wake_current();
    return true;
}

/** bytes written to an open queue and not yet synced, read now - TODO 515 */
uint64_t unsynced_of(const std::string& name) {
    std::shared_ptr<queue> file;
    {
        barch::lock_guard lock(reg().mut);
        auto found = reg().queues.find(name);
        if (found == reg().queues.end())
            return 0;           // not opened yet, so nothing written
        file = found->second.file;
    }
    return file->unsynced_bytes();
}

std::string status() {
    std::ostringstream o;
    auto declared = barch::functions::queue_declarations();
    auto snap = load_slot(views());
    bool first = true;
    for (const auto& e : declared) {
        if (!first) o << "\n";
        first = false;
        queue_view v;
        if (snap) {
            auto found = snap->find(e.spec.name.empty() ? e.name : e.spec.name);
            if (found != snap->end())
                v = found->second;
        }
        // a replicated queue's counts are read now, from this member's copy - TODO 682
        if (e.parse_err.empty() && e.spec.is_queue) {
            if (auto space = replicated_target(e.spec)) {
                try {
                    v.waiting = replicated::waiting(space, e.spec.name);
                    v.in_dead = replicated::dead(space, e.spec.name);
                } catch (const std::exception&) {
                }
            }
        }
        o << "declared=" << e.name
          << " name=" << e.spec.name
          << " space=" << e.spec.space
          << " call=" << e.spec.call
          << " user=" << e.spec.user
          << " enabled=" << (e.spec.enabled ? "on" : "off")
          << " durability=" << e.spec.durability
          << " max_attempts=" << e.spec.max_attempts
          << " batch=" << e.spec.batch
          << " waiting=" << v.waiting
          << " delivered=" << v.delivered
          << " failed=" << v.failed
          << " dead=" << v.in_dead
          << " unsynced=" << unsynced_of(e.spec.name)
          << " running=" << (v.running ? "yes" : "no")
          << " reads=" << declaration_reads().load(std::memory_order_relaxed);
        if (!e.parse_err.empty())
            o << " error=" << e.parse_err;
        else if (!v.last_error.empty())
            o << " last_error=" << v.last_error;
    }
    if (first)
        return "no queues are configured";
    return o.str();
}

void start() {
    if (load_slot(current()))
        return;                 // already armed, the same as cron::start
    // worker_io() takes srv_mut; call it before lifecycle_mu() to match
    // server::start()/stop() lock order (srv_mut -> lifecycle_mu) - TODO 1293.
    auto* io = barch::server::worker_io();
    if (!io) {
        barch::log({"queues waiting for a server to consume on"});
        return;
    }
    std::shared_ptr<consumer> c;
    {
        std::lock_guard lifecycle(lifecycle_mu());
        if (load_slot(current()))
            return;
        c = std::make_shared<consumer>(*io);
        store_slot<consumer>(current(), c);
    }
    c->begin();
}

namespace {
void stop_consumer(bool wait_for_handlers) {
    std::shared_ptr<consumer> c;
    {
        std::lock_guard lifecycle(lifecycle_mu());
        c = load_slot(current());
        if (!c)
            return;
        store_slot<consumer>(current(), nullptr);
    }
    {
        // no wake decided before this posts after it - TODO 941
        std::lock_guard g(c->post_mu);
        c->stopping.store(true);
    }
    {
        // posted, because the timer belongs to the strand and only the strand
        // may touch it
        auto t = c->token();
        asio::post(c->strand, [c, t]() { c->timer.cancel(); });
    }
    /*
     * Wait for every handler to be gone before letting the consumer go, for the
     * reason cron::stop gives at length: the last reference dropping destroys
     * the timer, and the timer belongs to an io_context the caller is usually
     * about to destroy. Capped, and leaked rather than waited on forever, since
     * a leak at shutdown costs nothing and touching a dead io_context crashes.
     * Wait on use_count() > 1 too: a completion lambda can still hold `self`
     * briefly after releasing its token.
     */
    auto still_live = [&]() {
        return c->pending.load(std::memory_order_acquire) > 0 || c.use_count() > 1;
    };
    for (int i = 0; wait_for_handlers && i < 10000 && still_live(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    if (still_live()) {
        {
            // nor a completion: once this returns, the context may go - TODO 941
            std::lock_guard g(c->post_mu);
            c->abandoned.store(true);
        }
        if (wait_for_handlers)
            barch::err({"queue handlers still outstanding at stop", c->pending.load()});
        else
            barch::log({"queue consumer replaced with", c->pending.load(),
                        "handlers or ticks still out - they settle on their own"});
        new std::shared_ptr<consumer>(c); // deliberately never freed
    }
    /*
     * The files stay open. A publish is allowed with no consumer armed - that is
     * what makes a message written during a load durable - and closing them here
     * would turn a stop into a reason for a publish to fail.
     */
}
} // namespace

void stop() {
    stop_consumer(true);
}

void stop_no_wait() {
    stop_consumer(false);
}

bool run_from_log(const barch::key_space_ptr& space, const std::vector<std::string>& words,
                  barch::cluster::reply_ptr& reply, std::string& err) {
    auto r = std::make_shared<log_reply>();
    auto number = [](const std::string& w) -> uint64_t {
        try {
            return std::stoull(w);
        } catch (const std::exception&) {
            return 0;
        }
    };
    try {
        const std::string op = words.size() > 1 ? words[1] : std::string();
        const std::string name = words.size() > 2 ? words[2] : std::string();
        if (op == "PUSH" && words.size() == 4)
            r->value = (int64_t) replicated::push(space, name, words[3]);
        else if (op == "STARTED" && words.size() == 4)
            r->value = replicated::started(space, name, number(words[3]));
        else if (op == "DONE" && words.size() == 4)
            r->value = replicated::done(space, name, number(words[3]));
        else if (op == "FAILED" && words.size() == 5)
            r->value = replicated::failed(space, name, number(words[3]), number(words[4]));
        else
            r->err = "ERR a queue entry this build doesn't know: " + op;    // the same on every member
    } catch (const std::exception& e) {
        // part written: this member's copy isn't the others'
        err = e.what();
        return false;
    }
    reply = std::move(r);
    wake_current();
    return true;
}

}
}
