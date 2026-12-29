//
// Created by teejip on 10/22/25.
//

#include <mutex>
#include <unordered_map>
#include "thread_safety.h"
#include "perm_index.h"
#include "key_space.h"
#include "data_dir.h"
#include "sharded_store.h"
#include "message_queue.h"
#include "queue_service.h"
#include <sys/stat.h>
#include <unistd.h>
#include "dictionary_compressor.h"
#include <filesystem>
#include "ids.h"
#include <thread>
#include <version.h>

#include "shard.h"
#include "keys.h"
#include "module.h"
#include "swig_api.h"
#include "thread_pool.h"
#include "rpc/server.h"
#include "key_hash.h"
#include "configuration.h"
#include "foreign/driver.h"
#include "foreign/sql.h"
#include "fs.h"
#include "http_api.h"
#include "cron.h"
#include "function_sync.h"
#include "repl_api.h"
#include <algorithm>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <atomic>
#include <queue>
#include <vector>
namespace barch {
    const char* build_time() {
        return __DATE__ " " __TIME__;
    }
    /** the durability setting as a queue file policy - TODO 352, 355 */
    static sync_policy aof_policy() {
        // the same mapping a queue transport's durability goes through - one
        // copy of it, in message_queue.h. See TODO 366
        return barch::mq::policy_of(barch::get_aof_sync());
    }

    /** "off", "none" and friends all mean no directory */
    static bool cfg_off(const std::string& v) {
        return v.empty() || v == "off" || v == "none" || v == "no" || v == "false";
    }

    static std::atomic<uint64_t> scratch_ids{0};

    static std::string lower_copy(std::string s) {
        std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
            return static_cast<char>(std::tolower(c));
        });
        return s;
    }

    static key_space::foreign_kind parse_foreign_kind(const std::string& raw) {
        auto v = lower_copy(raw);
        if (v.empty() || v == "off" || v == "none" || v == "no" || v == "false")
            return key_space::foreign_kind::off;
        if (v == "mysql") return key_space::foreign_kind::mysql;
        if (v == "postgres" || v == "postgresql") return key_space::foreign_kind::postgres;
        if (v == "luau") return key_space::foreign_kind::luau;
        if (v == "fake") return key_space::foreign_kind::fake;
        return key_space::foreign_kind::off;
    }

    const char *key_space::foreign_kind_name() const {
        switch (opt_foreign) {
            case foreign_kind::mysql: return "mysql";
            case foreign_kind::postgres: return "postgres";
            case foreign_kind::luau: return "luau";
            case foreign_kind::fake: return "fake";
            case foreign_kind::off:
            default: return "off";
        }
    }

    uint64_t key_space::waiter_timeout_ms() const {
        if (foreign_timeout_ms != 0) return foreign_timeout_ms;
        return get_foreign_timeout_ms();
    }

    uint64_t key_space::script_insns() const {
        if (foreign_script_insns != 0) return foreign_script_insns;
        return get_foreign_script_insns();
    }

    uint64_t key_space::function_slice() const {
        if (function_slice_insns != 0) return function_slice_insns;
        return get_function_slice_insns();
    }

    uint64_t key_space::function_deadline() const {
        if (function_deadline_ms != 0) return function_deadline_ms;
        return get_function_deadline_ms();
    }

    uint64_t key_space::function_deadline_max() const {
        if (function_deadline_max_ms != 0) return function_deadline_max_ms;
        return get_function_deadline_max_ms();
    }

    uint64_t key_space::function_slice_max() const {
        if (function_slice_max_insns != 0) return function_slice_max_insns;
        return get_function_slice_max_insns();
    }

    uint64_t key_space::pool_max_age_ms() const {
        if (foreign_pool_max_age_ms != 0) return foreign_pool_max_age_ms;
        return get_foreign_pool_max_age_ms();
    }

    void key_space::drop_idle_sql() {
        if (sql)
            sql->drop_idle();
    }

    static bool literal_split_char(const std::string& pat, char& ch) {
        if (pat.size() != 1)
            return false;
        ch = pat[0];
        return true;
    }

    conversion::comparable_key key_space::encode_key(art::value_type v, bool noint) const {
        char ch = 0;
        if (literal_split_char(key_split, ch))
            return conversion::as_composite(v, noint, ch);
        if (key_split_re)
            return conversion::as_composite(v, noint, key_split_re.get());
        return conversion::as_composite(v, noint);
    }

    static void read_u64(KeyValue& kv, const std::string& key, uint64_t& dest) {
        auto s = kv.get(key);
        if (!s.empty())
            conversion::to(s, dest);
    }

    /*
     * Set once the registry below is built - TODO 550. stop_background_threads
     * runs from exit hooks, and asking ksp() for the spaces there built the
     * registry, a function static, while the process was already exiting.
     */
    static std::atomic<bool> registry_built{false};

    /*
     * A space's turn on the maintenance pool - TODO 748. The pass is the space's
     * maintain_once. `running` and `stopped` are guarded by the pool's lock.
     */
    struct maintenance_slot {
        std::function<void()> pass;
        bool running = false;
        bool stopped = false;
        std::thread::id runner{};
    };

    /*
     * Every space's maintenance runs here, on a few threads - TODO 748.
     *
     * It used to be a thread per space, each waking every maintenance_poll_delay.
     * TestTxUse makes 800 spaces, and on a 4 vCPU runner under coverage those 800
     * threads (13,600 shard passes a tick) left the request threads so little CPU
     * that the test's transactions crawled: no command took 20 s, so nothing timed
     * out, and the 300 s ran out with a fifth of the work left.
     *
     * Each space still gets a pass about every poll delay, timed from the end of
     * its last one, and never two at once. What changes is that the passes queue
     * for a few threads: with too much to do they fall behind, rather than taking
     * the CPU from everything else. A long pass (a save, say) holds one of them.
     */
    class maintenance_pool {
    public:
        maintenance_pool() {
            live.store(this, std::memory_order_release);
        }

        ~maintenance_pool() {
            close();
            live.store(nullptr, std::memory_order_release);
        }

        /**
         * Every pass under way finishes, then the threads go, and none start again.
         * stop_background_threads does this, while the process is still whole -
         * TODO 799. Left to the destructor, a Windows DLL's statics go at
         * DLL_PROCESS_DETACH, after ExitProcess has already killed the threads, and
         * joining them there hung every test that loads _barch.pyd.
         */
        void close() {
            std::vector<std::thread> going;
            {
                barch::lock_guard l(m);
                closing = true;
                going.swap(workers);
            }
            wake.notify_all();
            for (auto& t : going) {
                if (t.get_id() == std::this_thread::get_id())
                    t.detach();         // a pass closing its own pool can't wait for itself
                else if (t.joinable())
                    t.join();
            }
        }

        /** null once the pool is gone, at exit - a space that outlives it has nothing to stop */
        static maintenance_pool* get() {
            return live.load(std::memory_order_acquire);
        }

        void add(const std::shared_ptr<maintenance_slot>& s) {
            {
                barch::lock_guard l(m);
                if (closing)
                    return;
                if (workers.empty()) {
                    // started with the first space, so a process that opens none has none
                    const size_t n = how_many();
                    for (size_t i = 0; i < n; ++i)
                        workers.emplace_back([this] { work(); });
                }
                queue_at(s, std::chrono::steady_clock::now() + poll_delay());
            }
            wake.notify_one();
        }

        /**
         * No pass of `s` starts after this, and one under way has finished when it
         * returns - unless this is that pass's own thread (its space let go of
         * from inside it), which can't wait for itself.
         */
        void remove(const std::shared_ptr<maintenance_slot>& s) {
            barch::unique_lock l(m);
            s->stopped = true;
            if (s->runner != std::this_thread::get_id())
                while (s->running)
                    idle.wait(l.std_lock());
        }

    private:
        struct queued {
            std::chrono::steady_clock::time_point due;
            uint64_t order;
            std::shared_ptr<maintenance_slot> slot;
            bool operator>(const queued& o) const {
                return due != o.due ? due > o.due : order > o.order;
            }
        };

        static size_t how_many() {
            if (barch::get_use_minimum_threads())
                return 1;
            // a quarter of the cores, two to eight: a pass is mostly waiting on
            // latches, and the point is to leave the rest to the requests
            const size_t cores = std::max<size_t>(1, std::thread::hardware_concurrency());
            return std::clamp<size_t>(cores / 4, 2, 8);
        }

        static std::chrono::milliseconds poll_delay() {
            // 0 would spin the pool; a thread per space did that to itself only
            return std::chrono::milliseconds(std::max<uint64_t>(1, barch::get_maintenance_poll_delay()));
        }

        void queue_at(const std::shared_ptr<maintenance_slot>& s, std::chrono::steady_clock::time_point at)
                BARCH_REQUIRES(m) {
            queue.push({at, ++order, s});
        }

        void work() {
            barch::unique_lock l(m);
            while (!closing) {
                if (queue.empty()) {
                    wake.wait(l.std_lock());
                    continue;
                }
                if (queue.top().slot->stopped) {
                    queue.pop();            // its space is gone or going
                    continue;
                }
                // a copy: the queue can change while this waits
                const auto due = queue.top().due;
                if (due > std::chrono::steady_clock::now()) {
                    wake.wait_until(l.std_lock(), due);
                    continue;
                }
                auto s = queue.top().slot;
                queue.pop();
                s->running = true;
                s->runner = std::this_thread::get_id();
                l.unlock();
                try {
                    s->pass();
                } catch (const std::exception& e) {
                    // the old thread stopped for good on one of these; the pool goes on
                    barch::err({"shard maintenance pass error:", e.what()});
                } catch (...) {
                    barch::err({"shard maintenance pass error"});
                }
                const auto next = std::chrono::steady_clock::now() + poll_delay();
                l.lock();
                s->running = false;
                s->runner = {};
                bool sooner = false;
                if (!s->stopped) {
                    sooner = queue.empty() || next < queue.top().due;
                    queue_at(s, next);
                }
                idle.notify_all();
                if (sooner)
                    wake.notify_one();
            }
        }

        static inline std::atomic<maintenance_pool*> live{nullptr};
        barch::mutex m;
        std::condition_variable wake;   // something new is due, or the pool is closing
        std::condition_variable idle;   // a pass has ended
        std::priority_queue<queued, std::vector<queued>, std::greater<>> queue BARCH_GUARDED_BY(m);
        std::vector<std::thread> workers BARCH_GUARDED_BY(m);
        uint64_t order BARCH_GUARDED_BY(m) = 0;
        bool closing BARCH_GUARDED_BY(m) = false;
    };
    struct key_spaces {
        key_spaces() {
            registry_built.store(true);
            barch::log({"Starting Barch",
                "\n",
                "\n\tversion","[",BARCH_PROJECT_VERSION,"]","built","[",build_time(),"]",
                "\n\tpage_size","[",(size_t)page_size,"] bytes",
                "maximum_allocation_size [",(size_t)maximum_allocation_size,"] bytes",
                "\n\tshards","[",get_shard_count().size(),"]",
                "\n\tactive_defrag","[",get_active_defrag(),"]",
                "ordered_keys","[",get_ordered_keys(),"]",
                "\n\tmax_module_memory","[",get_max_module_memory()/(1024.0f*1024.0f*1024.0f),"] GB"
                "\n\tsave_interval","[",get_save_interval(),"] ms"
                "\n\tmin_threads","[",thread_pool::get_min_threads(),"]",
                "\n\tresp service threads","[",(thread_pool::get_system_threads()*resp_pool_factor)/100.0f,"] "
                "socket accept threads","[",(thread_pool::get_system_threads()*tcp_accept_pool_factor)/100.0f,"]"
                "\n\tdefault eviction policy","[",get_eviction_policy(),"]",
                "\n\tcompression","[",get_compression_enabled(),"]","\n"});

        };
        /*
         * Every space's maintenance stops before any space goes - TODO 438.
         *
         * A pass can look another space up (pindex reads the configuration space,
         * fs eviction its own), and if the map had already let go of that space the
         * pass held the last reference and ran its destructor on the thread doing
         * the pass, which waited there forever. Stopped first, while the map is
         * whole, nothing is left to look anything up. The lock isn't held while
         * waiting, since a pass in progress may need it to finish.
         */
        ~key_spaces() {
            std::vector<key_space_ptr> all;
            {
                std::unique_lock l(lock);
                for (auto& kv : spaces)
                    if (kv.second)
                        all.push_back(kv.second);
            }
            for (auto& s : all)
                s->stop_maintain();
        }
        /*
         * The dictionaries, declared before `spaces` on purpose - TODO 330.
         *
         * Members are destroyed in reverse declaration order, so `spaces` goes
         * first and `~key_space` stops each one's maintenance, then the pool's
         * threads are joined (TODO 748), and only then do the dictionaries go.
         * The compression pass runs on those threads and
         * reaches the dictionaries, so that order is the whole point.
         *
         * It used to be a static in dictionary_compressor.cpp, which gets this
         * exactly backwards: it is built on the first compression, later than
         * this registry, and statics are destroyed in reverse order of
         * construction - so it was freed while the clock was still ticking. TSan
         * reported twenty one use-after-frees at the end of a test, every one
         * inside a correctly held lock, because the lock was never the problem.
         * An explicit `dictionary::shutdown()` called from here was worse: by the
         * time this destructor runs, that static is already gone, so the call was
         * itself a use after free - 126 reports and seven red tests.
         */
        dictionary::store dictionaries{};
        /*
         * Where every space's maintenance runs - TODO 748. After the dictionaries and
         * before `spaces`, for the reason above: the spaces stop their maintenance as
         * they go, then the pool's threads go, and only then the dictionaries.
         */
        maintenance_pool pool{};
        std::recursive_mutex lock{};
        std::string ks_pattern = "[0-9,A-Z,a-z,_]+";
        std::string ks_pattern_error = "space name does not match the "+ks_pattern+" pattern";
        std::regex name_check{ks_pattern};
        heap::map<std::string, key_space_ptr> spaces{};

    };

    key_spaces& ksp() {
        static key_spaces _ksp;
        return _ksp;
    }

    dictionary::store& ks_dictionaries() {
        return ksp().dictionaries;
    }


    static std::string decorate(const std::string& name_) {
        if (name_.empty() || name_ == "0")
            return "node";
        return name_ + "_"; // so that system stores dont get clobbered
    }

    static std::string undecorate(const std::string& name_) {
        if (name_ == "node")
            return "";
        std::string r = name_;
        if (!r.empty())
            r.resize(r.size()-1);
        return r;
    }

    std::string ks_undecorate(const std::string& name) {
        return undecorate(name);
    }

    const std::string& get_ks_pattern_error() {
        return ksp().ks_pattern_error;
    }

    void all_shards(const std::function<void(const barch::shard_ptr&)>& cb ) {

        heap::map<std::string, key_space_ptr> spaces;
        {
            std::unique_lock l(ksp().lock);
            spaces = ksp().spaces;
        }
        for (auto &ks : spaces) {
            auto shards = ks.second->get_shards();
            for (auto &shard_ : shards) {
                cb(shard_);
            }
        }
    }

    bool set_space_ordered(const key_space_ptr& spc, bool on, bool latched) {
        if (!spc) return true;
        if (!latched && config_held_by_this_thread())   // TODO 847
            throw_exception<std::logic_error>("shard latches taken under config_mutex");
        // shared is enough: every write takes the latch unique, and the flags are atomic
        ordered_lock<read_lock> held;
        if (!latched) held.lock_space(spc);
        bool same = spc->opt_ordered_keys == on;
        bool empty = true;
        for (const auto& s : spc->get_shards()) {
            if (s->opt_ordered_keys != on) same = false;
            if (s->get_tree_size() != 0 || s->get_hash_size() != 0) empty = false;
        }
        if (same) return true;
        // range sharding depends on ART trees; refuse turning ordered off - TODO 1186
        if (!on && spc->is_range_sharded()) return false;
        if (!empty) return false;
        spc->opt_ordered_keys = on;
        for (const auto& s : spc->get_shards())
            s->opt_ordered_keys = on;
        return true;
    }

    void all_spaces(const std::function<void(const std::string& name, const barch::key_space_ptr&)>& cb ) {
        heap::map<std::string, key_space_ptr> spaces;
        {
            std::unique_lock l(ksp().lock);
            spaces = ksp().spaces;
        }
        for (auto ks : spaces) {
            auto un = undecorate(ks.first);
            if (un.empty()) un = "(default)";
            cb(un, ks.second);
        }
    }

    bool check_ks_name(const std::string& name_) {
        auto name = decorate(name_);
        return std::regex_match(name, ksp().name_check);
    }
    bool is_keyspace(const std::string &name_) {
        if (!check_ks_name(name_)) {
            return false;
        }
        std::unique_lock l(ksp().lock);
        std::string name = decorate(name_);
        auto s = ksp().spaces.find(name);
        return  (s != ksp().spaces.end());
    }
    namespace {
        // how deep this thread is in building spaces: one can need another, configuration
        thread_local int building_depth = 0;
    }

    bool building_space() { return building_depth > 0; }

    namespace {
        /*
         * The opens of each dropped name since its drop - TODO 945. The last holder of
         * a dropped space deletes the files under its name, and an open since means
         * they are a new space's. Only dropped names are here. Never freed: a holder
         * can let go after the registry is gone, at exit.
         */
        struct drop_opens_t {
            barch::mutex lock;
            std::unordered_map<std::string, uint64_t> opens BARCH_GUARDED_BY(lock);
        };
        drop_opens_t& drop_opens() {
            static auto* d = new drop_opens_t;
            return *d;
        }
    }

    uint64_t note_drop(const std::string& space_name) {
        auto& d = drop_opens();
        barch::lock_guard g(d.lock);
        return d.opens[space_name];
    }

    uint64_t opens_since_drop(const std::string& space_name) {
        auto& d = drop_opens();
        barch::lock_guard g(d.lock);
        auto i = d.opens.find(space_name);
        return i == d.opens.end() ? 0 : i->second;
    }

    key_space_ptr get_keyspace(const std::string &name_) {
        if (!check_ks_name(name_)) {
            throw_exception<std::invalid_argument>(get_ks_pattern_error().c_str());
        }
        std::unique_lock l(ksp().lock);
        std::string name = decorate(name_);
        auto s = ksp().spaces.find(name);
        if (s != ksp().spaces.end()) {
            return s->second;
        }

        heap::allocator<key_space> alloc;
        // the commands building it runs don't take a tx_gate under this lock - TODO 714
        struct building {
            building() { ++building_depth; }
            ~building() { --building_depth; }
        } marked;
        // cannot create keyspace without memory
        auto ks = std::allocate_shared<key_space>(alloc, name);
        /*
         * Its dictionary, before anyone can read through it - TODO 527. It's a key
         * in the space, and a value is decompressed under its own shard's latch, so
         * it can't be read lazily there. Under this lock, like the replay the
         * constructor just did; it's recursive, and nothing here takes it before a
         * shard latch.
         */
        dictionary::load(ks);
        ksp().spaces[name] = ks;
        {
            // a name dropped before: its files are this space's now - TODO 945
            auto& d = drop_opens();
            barch::lock_guard g(d.lock);
            auto i = d.opens.find(name);
            if (i != d.opens.end())
                ++i->second;
        }
        return ks;
    }

    key_space_ptr loaded_keyspace(const std::string &name_) {
        if (!check_ks_name(name_))
            return nullptr;
        std::unique_lock l(ksp().lock);
        auto s = ksp().spaces.find(decorate(name_));
        return s == ksp().spaces.end() ? nullptr : s->second;
    }

    bool unload_keyspace(const std::string& name) {
        return flush_keyspace(name);
    }

    void snapshot_arenas() {
        /*
         * No global check here: a space can map while the server default is off, so
         * the only honest answer is to ask every arena. One that is not mapped has
         * no `backing_path` and says no straight away. TODO 268.
         */
        size_t written = 0;
        all_shards([&written](const barch::shard_ptr& s) {
            if (s && s->save_snapshot())
                ++written;
        });
        if (written)
            barch::log({"wrote", written, "arena snapshots"});
    }

    /*
     * Set once, never cleared: a space opened after the stop - by something still
     * finishing - doesn't join the maintenance pool - TODO 533
     */
    static std::atomic<bool> background_stopped{false};

    void stop_background_threads() {
        background_stopped.store(true);
        // the restarters first, so nothing starts a listener again
        stop_configuration_restarts();
        stop_repl_restarts();
        // barchd has stopped its own by now; under Valkey or Python it's still up
        server::stop();
        cron::stop();
        mq::stop();
        stop_function_sync();
        stop_http_servers();
        // as ~key_spaces does, and for the same reason: every one stopped while
        // the map is whole, without its lock, since a pass may need it to finish.
        // Nothing to stop in a registry that was never built - TODO 550
        if (!registry_built.load())
            return;
        std::vector<key_space_ptr> all;
        {
            std::unique_lock l(ksp().lock);
            for (auto& kv : ksp().spaces)
                if (kv.second)
                    all.push_back(kv.second);
        }
        for (auto& s : all)
            s->stop_maintain();
        // and the pool's own threads, now, not at static destruction - TODO 799
        if (auto* pool = maintenance_pool::get())
            pool->close();
    }

    bool flush_keyspace(const std::string& name_) {
        bool r = false;
        if (!check_ks_name(name_)) {
            throw_exception<std::invalid_argument>(get_ks_pattern_error().c_str());
        }
        std::string name = decorate(name_);
        key_space_ptr held;
        {
            std::unique_lock l(ksp().lock);
            auto s = ksp().spaces.find(name);
            if (s != ksp().spaces.end()) {
                held = s->second;
                ksp().spaces.erase(s);
                r = true;
            }
        }
        if (held) {
            held->mark_unloaded();
            held->fail_foreign_flights();
        }
        // the space is going away and will be rebuilt from disk if it comes back, so
        // a cached id block belongs to a counter that may no longer exist - TODO 253
        barch::forget_sequences(undecorate(name));
        // and what it asked of its arenas, so a space that comes back reads it fresh
        barch::forget_space_arena(name);
        return r; // destruction happens in callers thread - so hopefully no dl because shared ptr
    }


/**
 * How many shards a saved store for this space was written with, or 0 when
 * there is nothing on disk yet.
 *
 * Taken from the file names rather than from inside them, because that is what
 * covers a store written before anything recorded the count - which is every
 * store that exists today. A shard's arenas are saved as
 * `leaves_<space><n>.dat`, so the highest n plus one is the count.
 *
 * See TODO 314 for why this has to be checked. Loading a store with a different
 * shard count than it was written with does not fail, it silently half works:
 * measured on 5,000 keys written at 347 and loaded at 37, DBSIZE came back 529,
 * `KEYS` listed those 529, and `GET` on every one of them answered empty -
 * because routing hashes modulo the *current* count, so a key that lived in
 * shard 200 now looks in 200 % 37 and finds nothing. The rest of the data is
 * still on disk in the files nobody opened.
 */
/**
 * Refuse to load a space whose shard count is not the one configured - TODO 314,
 * and one message rather than two since TODO 328.
 *
 * Said the same way from both places that can notice: the names on disk, and the
 * count a shard file carries inside it. The two differ only in where `saved`
 * came from, and a message kept in step by hand is a message that drifts.
 */
[[noreturn]] static void refuse_shard_count(const std::string& name, uint64_t saved,
                                            size_t wanted) {
    const bool is_default = (name == "node");
    const std::string knob = is_default
        ? std::string("internal_shards")
        : barch::ks_undecorate(name) + ".shards";
    // undecorate("node") is the empty string - the default space has no name of
    // its own, so say the one it is known by
    const std::string shown = is_default ? std::string("node") : barch::ks_undecorate(name);
    const std::string msg =
        "space '" + shown + "' was saved with " + std::to_string(saved)
        + " shards and this server wants " + std::to_string(wanted)
        + ". Loading it would leave most of its keys unreachable. Set "
        + knob + " to " + std::to_string(saved)
        + ", or move the shard files aside.";
    throw_exception<std::runtime_error>(msg.c_str());
}

/**
 * Whether any shard holds a key of a list, hash or ordered set - TODO 569.
 *
 * Container leads are one span of the key order, so the first key at or above
 * the lowest of them answers it, one lookup a shard.
 */
static bool holds_containers(const heap::vector<shard_ptr>& shards) {
    const uint8_t lowest[1] = {art::tcomposite_list};
    for (auto& s : shards) {
        auto n = s->raw_lower_bound(art::value_type{lowest, 1u});
        if (n.null() || !n.is_leaf) continue;
        auto k = n.const_leaf()->get_key();
        if (k.size && art::is_container_lead(k.bytes[0])) return true;
    }
    return false;
}

/**
 * Refuse to route by hash a space whose files were saved range sharded - TODO 570.
 *
 * Said the way refuse_shard_count says it, naming the option to set. When range
 * sharding was asked for and dropped because the space isn't ordered, that's
 * `ordered`; otherwise it's `range_sharded`.
 */
[[noreturn]] static void refuse_routing(const std::string& name, bool needs_order) {
    const std::string shown = name == "node" ? std::string("node") : barch::ks_undecorate(name);
    const std::string knob = needs_order ? shown + ".ordered" : shown + ".range_sharded";
    const std::string msg =
        "space '" + shown + "' was saved range sharded and this server would route it"
        " by hash" + std::string(needs_order ? ", since range sharding needs ordered keys" : "")
        + ". Loading it would leave most of its keys unreachable. Set " + knob
        + " to 1, or move the shard files aside.";
    throw_exception<std::runtime_error>(msg.c_str());
}

static size_t shards_on_disk(const std::string& decorated_name) {
    const std::string prefix = "leaves_" + decorated_name;
    const std::string ext = ".dat";
    size_t highest = 0;
    std::error_code ec;
    // the data directory, where the shard files are - TODO 526
    std::filesystem::directory_iterator it(barch::data_dir(), ec);
    if (ec)
        return 0;
    for (const auto& entry : it) {
        auto fn = entry.path().filename().string();
        if (fn.size() <= prefix.size() + ext.size())
            continue;
        if (fn.compare(0, prefix.size(), prefix) != 0)
            continue;
        if (fn.compare(fn.size() - ext.size(), ext.size(), ext) != 0)
            continue;
        // the shard number, and nothing but - `leaves_node2_5.dat` belongs to a
        // space called `node2`, not to shard "2_5" of this one
        auto digits = fn.substr(prefix.size(), fn.size() - ext.size() - prefix.size());
        if (digits.empty() || digits.find_first_not_of("0123456789") != std::string::npos)
            continue;
        highest = std::max<size_t>(highest, std::stoull(digits) + 1);
    }
    return highest;
}

    /*
     * A space counts as existing if it's open, or if it has shards saved in the data
     * directory - TODO 439. The callers that ask are the ones that must not create a
     * space just because a name was mentioned (a dotted call, require, cron, a
     * queue). They used to ask is_keyspace, which only knows about open spaces, so
     * after a restart a space nobody had read from yet was "not loaded" and its
     * functions were unknown until something happened to touch it.
     */
    bool keyspace_exists(const std::string& name_) {
        if (is_keyspace(name_))
            return true;
        if (!check_ks_name(name_))
            return false;
        return shards_on_disk(decorate(name_)) > 0;
    }

    key_space::key_space(const std::string &name) :name(name), canonical_name(undecorate(name)) {
        if (shards.empty()) {
            // everything allocated while this space is built counts towards startup memory
            uint64_t memory_before = get_total_memory();
            decltype(shards) shards_out;
            if (name == "configuration" || name == "configuration_") {
                opt_shard_count = 1;
            }
            if (name != "configuration_" && name != "node") {
                // cannot configure configuration or the default ns "node" it is what it is
                std::string real = undecorate(name);
                KeyValue kv("configuration"); // this will also be replicated
                auto sc = kv.get(real+".shards");
                if (!sc.empty())
                    conversion::to(sc, opt_shard_count);
                // a replicated space: the cluster's count wins, since this node's
                // configuration can be behind its record of the space - TODO 631
                if (const size_t cluster_count = cluster::space_shards(real); cluster_count > 0)
                    opt_shard_count = cluster_count;
                auto ordered = kv.get(real+".ordered");
                if (!ordered.empty())
                    opt_ordered_keys = ordered != "0";
                auto hybrid = kv.get(real+".hybrid");
                if (!hybrid.empty())
                    opt_hybrid_keys = hybrid != "0";
                auto compression = kv.get(real+".compression");
                if (!compression.empty()) {
                    auto c = lower_copy(compression);
                    opt_compression = !(c == "0" || c == "off" || c == "none"
                                     || c == "no" || c == "false");
                }
                auto ranged = kv.get(real+".range_sharded");
                if (!ranged.empty())
                    opt_range_sharded = ranged != "0";
                auto foreign = kv.get(real+".foreign");
                if (!foreign.empty()) {
                    auto kind = lower_copy(foreign);
                    bool explicit_off = kind == "off" || kind == "none" || kind == "no" || kind == "false";
                    opt_foreign = parse_foreign_kind(foreign);
                    if (opt_foreign == foreign_kind::off && !explicit_off) {
                        barch::err({"unknown foreign source - ignoring it for space", name, foreign});
                    }
                }
                foreign_dsn = kv.get(real+".foreign_dsn");
                foreign_host = kv.get(real+".foreign_host");
                foreign_user = kv.get(real+".foreign_user");
                foreign_password = kv.get(real+".foreign_password");
                foreign_database = kv.get(real+".foreign_database");
                foreign_query = kv.get(real+".foreign_query");
                foreign_script = kv.get(real+".foreign_script");
                /*
                 * Where this space's arenas map from, if it wants something other
                 * than the server default - TODO 268. Registered before a shard
                 * exists, because an arena reads it the first time it allocates.
                 */
                arena_dir = kv.get(real+".arena_dir");
                arena_map = kv.get(real+".arena_map");
                aof_dir = kv.get(real+".aof_dir");
                aof_on = kv.get(real+".aof");
                if (!arena_map.empty() && arena_map != "all" && arena_map != "leaves"
                    && arena_map != "nodes" && arena_map != "off") {
                    barch::err({"arena_map is all, leaves, nodes or off - ignoring it for space",
                                name, arena_map});
                    arena_map.clear();
                }
                barch::set_space_arena(name, arena_dir, arena_map);
                fs_source = kv.get(real+".fs_source");
                fs_source_list = kv.get(real+".fs_source_list");
                read_u64(kv, real+".fs_cache_bytes", fs_cache_bytes);
                read_u64(kv, real+".fs_chunk_size", opt_fs_chunk_size);
                read_u64(kv, real+".foreign_port", foreign_port);
                read_u64(kv, real+".missing_ttl", missing_ttl);
                read_u64(kv, real+".foreign_timeout_ms", foreign_timeout_ms);
                read_u64(kv, real+".foreign_query_timeout_ms", foreign_query_timeout_ms);
                read_u64(kv, real+".foreign_max_inflight", foreign_max_inflight);
                read_u64(kv, real+".foreign_pool_size", foreign_pool_size);
                read_u64(kv, real+".foreign_pool_max_age_ms", foreign_pool_max_age_ms);
                read_u64(kv, real+".foreign_script_insns", foreign_script_insns);
                read_u64(kv, real+".function_slice_insns", function_slice_insns);
                read_u64(kv, real+".function_deadline_ms", function_deadline_ms);
                read_u64(kv, real+".function_deadline_max_ms", function_deadline_max_ms);
                read_u64(kv, real+".function_slice_max_insns", function_slice_max_insns);
                key_split = kv.get(real+".key_split");
                if (!key_split.empty()) {
                    try {
                        key_split_re = std::make_shared<std::regex>(
                            key_split, std::regex::ECMAScript | std::regex::optimize);
                    } catch (const std::regex_error& e) {
                        barch::err({"key_split is not a regex - ignoring it for space",
                                    name, key_split, e.what()});
                        key_split_re.reset();
                    }
                }
                if (opt_foreign == foreign_kind::mysql || opt_foreign == foreign_kind::postgres) {
                    if (foreign_dsn.empty() && foreign_host.empty()) {
                        barch::err({"foreign source needs a dsn or host - ignoring it for space", name});
                        opt_foreign = foreign_kind::off;
                    } else if (foreign_query.empty()) {
                        barch::err({"foreign source needs a query - ignoring it for space", name});
                        opt_foreign = foreign_kind::off;
                    } else if (!foreign::query_has_placeholder(foreign_query)) {
                        barch::err({"foreign query needs ? or $n or $$ - ignoring it for space", name});
                        opt_foreign = foreign_kind::off;
                    } else if (opt_foreign == foreign_kind::mysql
                               && !foreign::prepare_mysql(*this)) {
                        opt_foreign = foreign_kind::off;
                    } else if (opt_foreign == foreign_kind::postgres
                               && !foreign::prepare_postgres(*this)) {
                        opt_foreign = foreign_kind::off;
                    }
                } else if (opt_foreign == foreign_kind::luau) {
                    if (foreign_script.empty()) {
                        barch::err({"luau foreign source needs a script - ignoring it for space", name});
                        opt_foreign = foreign_kind::off;
                    } else if (!foreign::prepare_luau(*this)) {
                        opt_foreign = foreign_kind::off;
                    } else if (!foreign_dsn.empty() || !foreign_host.empty()) {
                        std::string err;
                        auto resolved = foreign::resolve_dsn(*this, err);
                        auto look = resolved.empty() ? foreign_dsn : resolved;
                        auto dsn_looks_pg = look.find("postgres") != std::string::npos
                            || look.find("dbname=") != std::string::npos;
                        if (dsn_looks_pg)
                            foreign::prepare_postgres(*this);
                        else
                            foreign::prepare_mysql(*this);
                    }
                }
            }
            // set when range sharding is dropped below, so a store saved range
            // sharded can be refused with the option that actually needs changing
            bool range_needs_order = false;
            if (opt_range_sharded && !opt_ordered_keys) {
                // a range only means something where the keys are in order. Refused
                // rather than quietly ignored, so that reading the option back tells
                // the truth about what the space is doing
                barch::err({"range sharding needs ordered keys - ignoring it for space",
                            name});
                opt_range_sharded = false;
                range_needs_order = true;
            }
            opt_shard_count = std::max<size_t>(opt_shard_count, 1);
            /*
             * Refuse a store that was written with a different number of shards,
             * rather than coming up with most of its keys unreachable - TODO 314.
             * Nothing migrates yet: a rehash into a new count is a rebuild of
             * the space, and saying so is the useful half.
             *
             * This half only catches a count that shrank, and deliberately: a
             * shard with nothing in it writes no file at all, so the highest
             * index on disk is a lower bound on what the space was cut into, not
             * the count. A space of 7 that only ever filled shards 0 and 2
             * leaves files up to 2, and refusing that would be a false alarm.
             * Files *above* what is about to be loaded are not ambiguous - they
             * hold keys nothing will open. The exact count comes off the file
             * itself, checked below once a shard has read it.
             */
            if (const size_t written = shards_on_disk(name);
                written > opt_shard_count) {
                refuse_shard_count(name, written, opt_shard_count);
            }
            shards_out.resize(opt_shard_count);
            /*
             * The change log, before the shards, because each of them is handed
             * the same one - TODO 355.
             *
             * Opt in per space - TODO 357. `<space>.aof_dir` names a directory
             * for this space and is itself the asking; `<space>.aof` on opts in
             * to the server's `aof_dir` instead. A bare `aof_dir` says where
             * logs would go and gives none, so no space - the internal ones
             * least of all - keeps a log it was not asked to keep.
             *
             * The default space reads no per space settings, so it asks with
             * the server's `node_aof` instead - TODO 1004.
             */
            if (name == "node" && barch::get_node_aof())
                aof_on = "on";
            const bool own_dir = !aof_dir.empty() && !cfg_off(aof_dir);
            // a space replicated with Raft has the Raft log, and two logs that
            // can disagree are worse than one - TODO 610
            const auto raft_list = cluster::bindings_for(canonical_name);
            const bool rafted = !raft_list.empty();
            const bool wants_log = own_dir || (!aof_on.empty() && !cfg_off(aof_on));
            if (rafted && wants_log)
                barch::err({"space", name, "is replicated with Raft, which is its log - its change"
                            " log setting is ignored"});
            const bool asked = wants_log && !rafted;
            // a relative one is in the data directory, like the shard files - TODO 526
            const std::string dir = own_dir ? barch::data_path(aof_dir) : barch::get_aof_dir();
            if (asked && dir.empty()) {
                // asking and getting nothing silently is the one outcome nobody
                // wants: the records were the point of asking
                barch::err({"space", name, "asks for a change log and neither",
                            "<space>.aof_dir nor the server's aof_dir names anywhere",
                            "to put one - it will run without one"});
            }
            /*
             * A log this space did not ask for, sitting where its log would be
             * - TODO 359.
             *
             * `<space>.aof` is a key in the `configuration` space, so it is
             * data: a server killed before that space is saved comes back
             * without it, and this space then quietly stops keeping a history
             * and quietly ignores the one it already has. Every other per space
             * setting is data in the same way - there are thirty of them, and
             * losing `.shards` matters far more - but the others announce
             * themselves. A space with no foreign source plainly does not fetch;
             * a shard count that does not match is refused outright by
             * `refuse_shard_count`. This one just goes missing, and the records
             * sit in a file nobody opens.
             *
             * So it is said out loud. The check only covers the server's own
             * directory: a space that named its own in `<space>.aof_dir` and
             * then lost that setting leaves nowhere to look, which is worth
             * knowing as a limit rather than pretended away.
             */
            if (!asked) {
                if (const auto server_dir = barch::get_aof_dir(); !server_dir.empty()) {
                    const std::string orphan = server_dir + "/" + name + ".aof";
                    if (::access(orphan.c_str(), F_OK) == 0) {
                        barch::err({"space", name, "has a change log at", orphan,
                                    "but was not asked to keep one, so it is not being"
                                    " read. If it should be, set", name + ".aof",
                                    "on and restart before anything saves - the opt in"
                                    " lives in the configuration space and is lost if that"
                                    " space is not saved. The first save moves the file"
                                    " aside, since its records are older than what that"
                                    " save writes - TODO 522"});
                        orphan_log = std::make_shared<abstract_shard::orphan_log_state>();
                        barch::lock_guard l(orphan_log->mut);
                        orphan_log->path = orphan;
                    }
                }
            }
            if (asked && !dir.empty()) {
                ::mkdir(dir.c_str(), 0755);                  // already there is fine
                // one process to a change log directory, like the data one - TODO 571.
                // Two writers on one log interleave their records
                if (std::string why; !barch::hold_dir(dir, why)) {
                    throw_exception<std::runtime_error>(
                        ("space '" + barch::ks_undecorate(name) + "' can't keep its change log: "
                         + why).c_str());
                }
                try {
                    change_log = std::make_shared<aof::log>(dir + "/" + name + ".aof",
                                                            aof_policy());
                    barch::log({"change log for", name, "in", dir,
                                "durability", barch::get_aof_durability()});
                    // a torn tail is cut off as the log opens - TODO 466
                    if (const auto& cut = change_log->cut_at_open(); cut.stopped_early) {
                        barch::err({"change log for", name, "had a bad record after sequence",
                                    cut.at_sequence, "-", aof::describe(cut.why), "- it and",
                                    cut.records - 1, "records after it were cut off. A crash"
                                    " under a durability weaker than `each` leaves one"});
                    }
                } catch (const std::exception& e) {
                    // a space that cannot log still works; it just does not log
                    barch::err({"no change log for space", name, "-", e.what()});
                    change_log.reset();
                    // and the file it couldn't use goes aside at the first save,
                    // for the reason above - TODO 522
                    const std::string failed = dir + "/" + name + ".aof";
                    if (::access(failed.c_str(), F_OK) == 0) {
                        orphan_log = std::make_shared<abstract_shard::orphan_log_state>();
                        barch::lock_guard l(orphan_log->mut);
                        orphan_log->path = failed;
                    }
                }
            }

            heap::allocator<barch::shard> alloc;
            // what the configuration asked for, before the files say otherwise
            const bool configured_ordered = opt_ordered_keys.load();
            const bool configured_hybrid = opt_hybrid_keys.load();
            auto start_time = std::chrono::high_resolution_clock::now();
            size_t shards_loaded = shard_thread_processor(shards_out.size(),[&](size_t shard_num) {
                shard_ptr& shard = shards_out[shard_num];
                shard = std::allocate_shared<barch::shard>(alloc,  name, 0, shard_num);
                shard->opt_ordered_keys = opt_ordered_keys.load();
                shard->opt_hybrid_keys = opt_hybrid_keys.load();
                shard->opt_compression = opt_compression.load();
                // the log is handed over *after* a replay, not here - see below
                shard->space_shards = opt_shard_count;   // recorded on save - TODO 314
                shard->space_routing = opt_range_sharded ? aof::routing_range
                                                         : aof::routing_hash;  // TODO 503
                shard->apply_lru_options();  // compression shares the LRU bits
                shard->cross_shard = cross_shard;    // TODO 519
                shard->orphan_log = orphan_log;      // TODO 522
                shard->load(true);
            });
            if (shards_out.size() != shards_loaded) {
                abort_with("shard loading threads invalid count");
            }
            // each shard file carries ordered/hybrid in its extra; load puts those
            // on the shard. SET uses the space flag and GET uses the shard, so the
            // space has to take the loaded fact or a HashBenchy save (ordered off)
            // comes up with SET writing ART and GET looking in the hash.
            // the default space "node" is not configured from KV. See TODO 218.
            /*
             * The exact count, off the files rather than their names. Any shard
             * that carried one is authoritative; a file written before this was
             * recorded says 0 and is left to the name based check above.
             */
            for (const auto& s : shards_out) {
                const uint64_t saved = s->saved_space_shards.load();
                if (saved != 0 && saved != opt_shard_count) {
                    refuse_shard_count(name, saved, opt_shard_count);
                }
            }
            /*
             * Files with no keys in them have no layout to keep, so the
             * configuration decides - TODO 551. The flags used to be put back
             * from the configuration by whatever setting opened the space as the
             * process started; now nothing opens it then, and an empty default
             * space saved unordered (HashBenchy clears and saves one) came up
             * unordered for every server after it.
             */
            /*
             * Stored entries, not visible keys. A space that holds only tombs
             * shows no keys, but its tombs sit in the layout it was saved with.
             * The configuration's layout put them where reads don't look, and
             * DBSIZE failed with "invalid tombstone count" - TODO 1141.
             */
            uint64_t loaded_keys = 0;
            for (const auto& s : shards_out)
                loaded_keys += s->get_hash_size() + s->get_tree_size();
            /*
             * A store saved range sharded, about to be routed by hash - TODO 570.
             * Its keys sit by range, so hashing finds about one in shard count of
             * them, and a write to one of the rest lands beside the old copy. The
             * other way round, hash into range, is fine: the range index
             * repartitions. An empty store has no layout to keep, as above.
             */
            if (loaded_keys > 0 && !opt_range_sharded) {
                for (const auto& s : shards_out) {
                    if (s->saved_space_routing.load() == aof::routing_range)
                        refuse_routing(name, range_needs_order);
                }
            }
            if (loaded_keys == 0) {
                for (const auto& s : shards_out) {
                    s->opt_ordered_keys = configured_ordered;
                    s->opt_hybrid_keys = configured_hybrid;
                }
            }
            opt_ordered_keys = shards_out[0]->opt_ordered_keys.load();
            opt_hybrid_keys = shards_out[0]->opt_hybrid_keys.load();
            statistics::shards = shards_out.size();
            auto end_time = std::chrono::high_resolution_clock::now();
            double millis = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
            shards.swap(shards_out);
            barch::log({"Loaded",shards.size(),"shards in", millis/1000.0f, "s", shards_loaded});
            // nothing else has the shards yet - TODO 904
            fail_space_on_failed_load(shards, true);
            // one line for all of them, not one each - see arena::mapped_count
            if (auto mapped = arena::mapped_count().exchange(0); mapped > 0)
                barch::log({"mapped", mapped, "arenas back rather than loading them"});
            if (opt_range_sharded) {
                build_range_index();
            }
            /*
             * Replay what the shard files do not have yet - TODO 356.
             *
             * The order here is the whole argument, and three parts of it are
             * not interchangeable.
             *
             * After the swap and after the range index, because routing a record
             * goes through `get_shard_index`, which divides by
             * `get_shard_count()` - and that counts `shards`, which is empty
             * until the swap above. Replaying before it divided by zero and took
             * the process down with SIGFPE.
             *
             * After the shard files are loaded, because they are the state as of
             * the last checkpoint and the log holds what happened after it. The
             * files first, the log over the top, eldest first.
             *
             * And before the shards are given the log, which is the line below.
             * A shard holding it during a replay records every replayed write
             * back into the same log: it would grow by its own length on every
             * start, and nothing would look wrong until the disk filled.
             *
             * Replaying twice is harmless, which matters because nothing removes
             * these records until a save writes the next checkpoint - so a crash
             * before that save replays the same records again. A `set` of a
             * value already there and an `erase` of a key already gone both
             * leave the space as it is.
             */
            if (change_log) {
                replay_change_log();
                // routing by the table keeps the partition, but check it the
                // way a load does rather than trust that - TODO 461
                if (opt_range_sharded) {
                    build_range_index();
                }
            }
            /*
             * A space converted from hash sharding, or written before containers
             * were refused here, can hold some - TODO 569. Every command for them
             * refuses this space, so say once at load that they're there. After the
             * replay, so containers the log brings back are counted too.
             */
            if (opt_range_sharded && holds_containers(shards)) {
                barch::err({"key space", name, "is range sharded and holds lists, hashes or"
                            " ordered sets, which aren't supported on a range sharded space."
                            " Their commands refuse it, and their keys stay where they are"});
            }
            // the newest checkpoint is what every shard file holds, so it's
            // where each shard starts from for checkpoint_saved - TODO 484
            const uint64_t on_file = change_log ? change_log->covered_through() : 0;
            const uint64_t log_id = change_log ? change_log->id() : 0;
            shard_raft.assign(shards.size(), nullptr);
            size_t at = 0;
            for (auto& shard : shards) {
                shard->change_log = change_log;      // null when there is none
                // and so is this - TODO 610, each shard its own group's - TODO 615
                for (const auto& sb : raft_list)
                    if (at >= sb.from && at < sb.to) shard_raft[at] = sb.b;
                shard->raft = shard_raft[at];
                ++at;
                // or further, when its file says so against this log - TODO 520
                uint64_t through = on_file;
                if (log_id && shard->file_stamped && shard->file_log_id == log_id)
                    through = std::max(through, std::min(shard->file_log_mark, change_log->mark()));
                shard->log_saved_through.store(through, std::memory_order_relaxed);
            }
            /*
             * Files the log was behind - TODO 520.
             * Saved again now, before anything writes, so each names this log
             * and a mark it holds. Until that's on disk a later record for one
             * of those shards could be skipped as already in its file.
             */
            if (change_log && resave_after_replay) {
                size_t failed = 0;
                for (auto& shard : shards) {
                    if (shard && !shard->save(true))
                        ++failed;
                }
                if (failed) {
                    barch::err({"could not save", failed, "shards of", name, "after its change log"
                                " replay. Until a SAVE works, a crash can skip writes to them"
                                " on the next replay"});
                } else {
                    try {
                        change_log->checkpoint(name, change_log->mark());
                        change_log->trim_to_last_checkpoint();
                    } catch (const std::exception& e) {
                        barch::err({"saved", name, "after its replay, but could not checkpoint"
                                    " the change log:", e.what()});
                    }
                }
                resave_after_replay = false;
            }
            // other threads allocate concurrently so only a growth is meaningful here
            uint64_t memory_after = get_total_memory();
            if (memory_after > memory_before) {
                add_startup_memory(memory_after - memory_before);
            }
        }
        // a space with indexes has its writes queued for them from the first one -
        // TODO 422. Before its maintenance starts, which is what applies them
        try {
            barch::pindex::on_open(canonical_name, shards);
        } catch (const std::exception& e) {
            barch::err({"could not attach the indexes of", name, e.what()});
        }
        start_maintain();
    }
    /**
     * The index is a function of the shards, so a load rebuilds it rather than reading
     * it back - there is no index file, nothing to write atomically and nothing to find
     * out of step with the data it describes.
     *
     * The rebuild only works if the shards are already an ordered partition, which they
     * are if this space was range sharded the last time it was written. If it was hash
     * sharded then every shard holds keys from all over the order, and routing by the
     * boundaries of that would lose most of them. That case is repartitioned: nearly
     * every key moves, which is why it happens once, at load, and says so in the log.
     */
    void key_space::build_range_index() {
        if (rindex.rebuild(shards)) {
            return;
        }
        uint64_t keys = 0;
        for (auto& s : shards) keys += s->get_tree_size();
        barch::log({"key space", name, "is range sharded but its", keys,
                    "keys are not in shard order - repartitioning"});
        auto start_time = std::chrono::high_resolution_clock::now();
        size_t moved = rindex.repartition(shards);
        auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::high_resolution_clock::now() - start_time).count();
        if (rindex.rebuild(shards)) {
            barch::log({"repartitioned", name, "moving", moved, "keys in",
                        (double) millis / 1000.0, "s"});
        } else {
            // the space still works - every route lands somewhere - but it is not the
            // ordered partition the option asked for, so say so rather than let the
            // ordered operations quietly return partial answers
            barch::err({"could not repartition key space", name,
                        "- range routing will not find every key"});
        }
    }

    key_space::key_space(scratch_t)
        : name("-s" + std::to_string(++scratch_ids)),
          canonical_name(name) {
        opt_shard_count = 1;
        opt_ordered_keys = barch::get_ordered_keys();
        opt_hybrid_keys = barch::get_hybrid_keys();
        opt_range_sharded = false;
        shards.resize(1);
        heap::allocator<barch::shard> alloc;
        shards[0] = std::allocate_shared<barch::shard>(alloc, name, barch::shard::scratch_t{});
        shards[0]->opt_ordered_keys = opt_ordered_keys.load();
        shards[0]->opt_hybrid_keys = opt_hybrid_keys.load();
        shards[0]->opt_compression = opt_compression.load();
        shards[0]->apply_lru_options();
        shards[0]->opt_drop_on_release = true;
    }

    namespace {
        /*
         * What's kept for reuse - TODO 711. Their pages stay mapped and count as memory
         * in use, so a few scratch spaces, small ones, and overlays with up to
         * tx_overlay_pool_bytes in RAM between them (see resident_estimate). A shard an
         * overlay has written maps about 1.5 MB, and a key can land in any shard, so a
         * kept overlay soon maps that for most of its shards.
         *
         * An overlay that doesn't fit goes in without its pages - TODO 773. Making one
         * makes a shard for each of the space's, and with only one kept, every other
         * transaction open at the time made and dropped a whole set: in a space of 64
         * shards that was most of what a commit cost. A kept one with no pages costs a
         * few kilobytes a shard, and enough are kept for the clients a server usually
         * has with transactions open at once.
         */
        constexpr size_t kept_scratch = 16;
        constexpr size_t kept_scratch_bytes = 4u << 20;
        constexpr size_t kept_overlays = 64;
        constexpr size_t kept_keys = 1024;

        std::mutex& scratch_pool_mu() {
            static auto* m = new std::mutex;    // never freed: spaces go back at exit
            return *m;
        }
        heap::vector<key_space_ptr>& scratch_pool() {
            static auto* p = new heap::vector<key_space_ptr>;
            return *p;
        }

        size_t mapped_bytes(const key_space_ptr& space) {
            size_t bytes = 0;
            for (const auto& t : space->get_shards()) {
                auto* sh = dynamic_cast<barch::shard*>(t.get());
                if (!sh)
                    return SIZE_MAX;
                bytes += sh->get_leaves().get_bytes_allocated() + sh->get_nodes().get_bytes_allocated();
            }
            return bytes;
        }

        /*
         * Every key out, the way any erase takes one, so the shards keep their pages for
         * the next use. Not one that holds more than kept_keys: the keys are collected
         * first, and a big one costs little to make again next to what it held. True
         * when it comes out empty.
         *
         * Each shard is write locked once and its keys removed straight from it - TODO
         * 754. Going through sharded_store::remove routed and locked every key on its
         * own, about 0.3 us a key, and a transaction pays it twice (overlay and read log)
         * for each key it read. Nothing else holds the space by now (give_back checks
         * the use count), and an overlay over a range sharded space keeps its table:
         * a key taken out of its shard leaves no route to fix - TODO 771.
         */
        /** one shard's keys out, its write lock held; `keys` is room to collect them in */
        bool emptied_locked(barch::shard* sh, heap::vector<std::string>& keys) {
            keys.clear();
            if (sh->get_hash_size() > 0) {
                // Unordered/hybrid scratch spaces hold hashed keys outside the ART tree - TODO 1210.
                sh->raw_leaves([&](const art::leaf& l) {
                    if (keys.size() <= kept_keys) {
                        const auto k = l.get_key();
                        keys.emplace_back(k.chars(), k.size);
                    }
                });
                if (keys.size() > kept_keys)
                    return false;
                for (const auto& k : keys)
                    sh->remove(art::value_type{k.data(), k.size()}, [](art::node_ptr) {});
                return sh->get_tree_size() == 0 && sh->get_hash_size() == 0 && art::minimum(sh).null();
            }
            art::each_leaf(sh, [&](const art::leaf& l) -> bool {
                const auto k = l.get_key();
                keys.emplace_back(k.chars(), k.size);
                return keys.size() <= kept_keys;
            });
            if (keys.size() > kept_keys)
                return false;
            for (const auto& k : keys)
                sh->remove(art::value_type{k.data(), k.size()}, [](art::node_ptr) {});
            return art::minimum(sh).null();
        }

        /** one shard's keys out, as above */
        bool emptied_shard(const shard_ptr& t, heap::vector<std::string>& keys) {
            auto* sh = dynamic_cast<barch::shard*>(t.get());
            if (!sh)
                return false;
            storage_release release(t);
            return emptied_locked(sh, keys);
        }

        /*
         * What a kept shard has in RAM - TODO 773. Its mapping is no measure: a shard
         * written with a couple of keys maps 1.5 MB, and an emptied one used again
         * touches the same few system pages of it, so 64 of them map ~100 MB and hold a
         * few hundred KB. Budgeting the pools on the mapping meant dropping most written
         * shards and faulting fresh pages in for the next transaction, a third of a
         * commit in a space of 64 shards.
         *
         * mincore walks page tables, so it's asked again only when the mapping changed
         * or `again` says so, which a caller does now and then so a shard that crept up
         * doesn't stay hidden for long. Asking every time was 7% of a commit; a mapping
         * changes about once in a hundred uses.
         */
        size_t resident_estimate(barch::shard& sh, bool again) {
            const size_t mapped = sh.get_leaves().get_bytes_allocated() + sh.get_nodes().get_bytes_allocated();
            if (mapped != sh.kept_mapped || again) {
                sh.kept_mapped = mapped;
                sh.kept_resident = mapped ? sh.get_leaves().resident_bytes() + sh.get_nodes().resident_bytes() : 0;
            }
            return sh.kept_resident;
        }

        /** the same for every shard of an overlay, one of them asked again every 16th time */
        size_t resident_estimate(const key_space_ptr& space) {
            const auto& shards = space->get_shards();
            const size_t turn = space->next_measured++;
            const size_t again = turn % 16 == 0 ? (turn / 16) % shards.size() : SIZE_MAX;
            size_t bytes = 0;
            for (size_t i = 0; i < shards.size(); ++i) {
                auto* sh = dynamic_cast<barch::shard*>(shards[i].get());
                if (!sh)
                    return SIZE_MAX;
                bytes += resident_estimate(*sh, i == again);
            }
            return bytes;
        }

        /** this thread's lane in an overlay pool: threads are dealt them in turn - TODO 777 */
        size_t my_lane() {
            static std::atomic<size_t> next{0};
            thread_local const size_t lane = next++ % key_space::overlay_lanes;
            return lane;
        }

        /** `n` more on `total`, unless that takes it past `most` */
        bool reserve(std::atomic<size_t>& total, size_t n, size_t most) {
            size_t was = total.load(std::memory_order_relaxed);
            do {
                if (was + n > most)
                    return false;
            } while (!total.compare_exchange_weak(was, was + n, std::memory_order_relaxed));
            return true;
        }

        bool emptied(const key_space_ptr& space) {
            size_t total = 0;
            for (const auto& t : space->get_shards()) {
                if (!dynamic_cast<barch::shard*>(t.get()))
                    return false;
                total += t->get_tree_size() + t->get_hash_size();
            }
            if (total > kept_keys)
                return false;
            heap::vector<std::string> keys;
            for (const auto& t : space->get_shards()) {
                // an empty one isn't latched: in a space of 64 most are - TODO 773
                if (t->get_tree_size() == 0 && t->get_hash_size() == 0)
                    continue;
                if (!emptied_shard(t, keys))
                    return false;
            }
            return true;
        }
    }

    key_space::key_space_ptr key_space::make_scratch() {
        {
            std::lock_guard lock(scratch_pool_mu());
            auto& pool = scratch_pool();
            while (!pool.empty()) {
                auto s = std::move(pool.back());
                pool.pop_back();
                // made under other settings: as good as gone
                if (s->opt_ordered_keys == barch::get_ordered_keys() && s->opt_hybrid_keys == barch::get_hybrid_keys())
                    return s;
            }
        }
        heap::allocator<key_space> alloc;
        auto s = std::allocate_shared<key_space>(alloc, scratch_t{});
        s->reusable_scratch = true;
        return s;
    }

    void key_space::give_back(key_space_ptr&& space) {
        auto s = std::move(space);
        if (!s || s.use_count() != 1 || (!s->reusable_scratch && !s->reusable_overlay))
            return;
        key_space_ptr origin;
        if (s->reusable_overlay) {
            origin = s->source();
            if (!origin)
                return;
            // let go of the origin first, so a remove takes the key rather than leaving
            // a tomb, and so the origin holding it in its pool isn't a cycle
            s->depends(nullptr);
        }
        if (!origin) {
            if (mapped_bytes(s) > kept_scratch_bytes || !emptied(s))
                return;
            std::lock_guard lock(scratch_pool_mu());
            if (scratch_pool().size() < kept_scratch)
                scratch_pool().push_back(std::move(s));
            return;
        }
        const size_t most = (size_t) barch::get_tx_overlay_pool_bytes();
        if (most == 0)
            return;
        // a first look, so a full pool doesn't empty this for nothing; reserve below is the
        // check that counts
        if (origin->idle_overlay_count.load(std::memory_order_relaxed) >= kept_overlays)
            return;
        const bool empty = emptied(s);
        size_t bytes = empty ? resident_estimate(s) : SIZE_MAX;
        const bool fits = bytes <= most && origin->idle_overlay_bytes.load(std::memory_order_relaxed) + bytes <= most;
        if (!fits) {
            // kept without its pages, so the pool still holds no more than the setting:
            // a shard that has some is swapped for a new one, which maps nothing until
            // it's written. A clear would leave a page in each arena
            for (size_t i = 0; i < s->shards.size(); ++i) {
                auto* sh = dynamic_cast<barch::shard*>(s->shards[i].get());
                if (!sh)
                    return;
                if (sh->get_leaves().get_bytes_allocated() + sh->get_nodes().get_bytes_allocated() > 0)
                    s->shards[i] = s->overlay_shard(i);
            }
            bytes = resident_estimate(s);
            if (bytes > 0)
                return;
        }
        if (!reserve(origin->idle_overlay_count, 1, kept_overlays))
            return;
        if (!reserve(origin->idle_overlay_bytes, bytes, most)) {
            origin->idle_overlay_count.fetch_sub(1, std::memory_order_relaxed);
            return;
        }
        s->pooled_bytes = bytes;
        auto& lane = origin->idle_overlays[my_lane()];
        barch::lock_guard lock(lane.mu);
        lane.idle.push_back(std::move(s));
    }

    key_space::key_space_ptr key_space::take_idle_overlay() {
        if (idle_overlay_count.load(std::memory_order_relaxed) == 0)
            return nullptr;
        // this thread's lane, then the others: a client's transactions may run on more
        // than one thread, and with the Raft pool they do
        const size_t mine = my_lane();
        for (size_t i = 0; i < overlay_lanes; ++i) {
            auto& lane = idle_overlays[(mine + i) % overlay_lanes];
            barch::lock_guard lock(lane.mu);
            if (lane.idle.empty())
                continue;
            auto o = std::move(lane.idle.back());
            lane.idle.pop_back();
            idle_overlay_count.fetch_sub(1, std::memory_order_relaxed);
            idle_overlay_bytes.fetch_sub(o->pooled_bytes, std::memory_order_relaxed);
            o->pooled_bytes = 0;
            return o;
        }
        return nullptr;
    }

    key_space::key_space(overlay_t, const key_space_ptr& origin)
        : name("-o" + std::to_string(++scratch_ids)),
          canonical_name(name) {
        opt_shard_count = origin->get_shard_count();
        opt_ordered_keys = origin->opt_ordered_keys.load();
        // a plain ordered tree: a transaction's first reads are kept straight in it
        opt_hybrid_keys = false;
        // routed as the origin routes, so its shard N holds what the origin's does: a
        // range sharded one takes the origin's table in depends below - TODO 771
        opt_range_sharded = origin->opt_range_sharded;
        // keys encode the same as the origin's, so they're the same stored keys
        key_split = origin->key_split;
        key_split_re = origin->key_split_re;
        shards.resize(opt_shard_count);
        for (size_t i = 0; i < opt_shard_count; ++i)
            shards[i] = overlay_shard(i);
        depends(origin);
    }

    shard_ptr key_space::overlay_shard(size_t i) const {
        heap::allocator<barch::shard> alloc;
        auto t = std::allocate_shared<barch::shard>(alloc, name, i, barch::shard::scratch_t{});
        t->opt_ordered_keys = opt_ordered_keys.load();
        t->opt_hybrid_keys = opt_hybrid_keys.load();
        t->opt_compression = false;
        t->apply_lru_options();
        // nothing saves an overlay, so it has no files to remove, and looking for
        // them was a fifth of what a small transaction cost - TODO 710
        t->opt_drop_on_release = false;
        return t;
    }

    key_space::key_space_ptr key_space::make_overlay(const key_space_ptr& origin, std::string& why) {
        if (!origin) {
            why = "no space to lay over";
            return nullptr;
        }
        if (!origin->opt_ordered_keys) {
            why = "a space without ordered keys doesn't read through to a space beneath it, which a "
                  "transaction's overlay needs (TODO 701)";
            return nullptr;
        }
        while (auto o = origin->take_idle_overlay()) {
            // the origin changed shape since this was made: as good as gone. A table
            // that moved since is fine: depends fits the overlay to the new one
            if (o->get_shard_count() != origin->get_shard_count() || o->key_split != origin->key_split
                || o->is_range_sharded() != origin->is_range_sharded())
                continue;
            o->depends(origin);
            return o;
        }
        ++statistics::tx_overlays_made;
        heap::allocator<key_space> alloc;
        auto o = std::allocate_shared<key_space>(alloc, overlay_t{}, origin);
        o->reusable_overlay = true;
        return o;
    }

    /*
     * Is the server both over its pre-eviction threshold and running a policy that
     * was asked to take keys with no expire set? Both have to be true before a
     * stored file goes - see TODO 302.
     */
    static bool fs_evictable(const barch::shard_ptr& s) {
        if (!s)
            return false;
        /*
         * The space's own switch, not the global one. `CONFIG SET eviction_policy`
         * only reaches the default space's shards; a named space is switched with
         * `KSPACE OPTION SET LRU ON`, which writes these. Whole file eviction has to
         * follow whatever governs the key level sweep for this space, or the two
         * disagree about whether the space is being evicted at all.
         *
         * All-keys only: a volatile policy was asked to touch keys with an expire
         * set, and a stored file has none.
         */
        if (!(s->opt_evict_all_keys_lru || s->opt_evict_all_keys_lfu
              || s->opt_evict_all_keys_random))
            return false;
        auto mm = barch::get_max_module_memory();
        if (mm == 0)
            return false;
        // the sweep's own count, so the two agree - TODO 1056
        return statistics::memory_for_eviction() >= (uint64_t) (mm * barch::get_pre_evict_thresh());
    }

    size_t key_space::place(const aof::record& r, placed& how) {
        const art::value_type key{r.key.data(), (unsigned) r.key.size()};
        if (opt_range_sharded) {
            /*
             * By the key, always - TODO 461. The recorded shard is where the
             * key was when it was written, and the rebalancer may have moved
             * that boundary since. The table was built from the shard files,
             * which are as of the last checkpoint, so it says where the key
             * belongs now. The rebalancer places a leaf by its own key, so
             * the key is also the right thing to route a container entry by.
             */
            how = placed::by_key;
            return get_shard_index(key);
        }
        /*
         * The recorded shard, when it means here what it meant there: the same
         * count, and not worked out by range boundaries this space doesn't have -
         * TODO 503. A record that doesn't say is taken the way it always was.
         */
        if (r.shard_count == shards.size() && r.routing != aof::routing_range) {
            how = placed::recorded;
            return r.shard;
        }
        how = placed::rerouted;
        return get_shard_index(key);
    }

    void key_space::replay_change_log() {
        // no log was asked for - the ordinary case, and it says nothing
        if (!change_log)
            return;
        if (shards.empty()) {
            // a space with a log and no shards cannot happen from here: the caller
            // replays after `shards.swap`. If it ever does, the log is not applied
            // and the space silently loses every write since the last checkpoint,
            // so say it rather than return into the dark
            barch::err({"change log for", name, "was not replayed because the space has"
                        " no shards. Every write after its last checkpoint is still in"
                        " the log and is not in this space"});
            return;
        }

        /*
         * Does this log belong to this space at all - TODO 358.
         *
         * Every record carries the key space it was written for, so a record
         * naming another one is proof rather than suspicion: a file renamed, a
         * log copied in from somewhere else. That is checked first and on its
         * own, before anything is applied, because applying half of somebody
         * else's history and then noticing is worse than not starting - the
         * space would look right and be wrong.
         */
        uint32_t foreign = 0;
        std::string other;
        change_log->replay([&](const aof::record& r) {
            if (!r.space.empty() && r.space != name) {
                ++foreign;
                if (other.empty())
                    other = r.space;
            }
        });
        if (foreign) {
            barch::err({"change log for", name, "holds", foreign, "records written for",
                        other, "- not applying any of it. The file may have been renamed"
                        " or copied from another space; move it aside. This space has"
                        " loaded from its shard files alone"});
            return;
        }

        /*
         * What each shard's file already holds - TODO 520.
         *
         * Replaying everything past the checkpoint over the files is only
         * harmless while no file is ahead of the log. One can be: a shard saved
         * on its own writes no checkpoint (TODO 355), so its file holds records
         * the log may lose if a crash takes its unsynced tail, and a file saved
         * while no log was attached holds writes the log never saw. Replaying
         * then puts an older value back over a newer one, key by key.
         *
         * So each file says which log it was saved against and how far into it
         * (shard::write_extra), and a shard only takes records past that:
         *   - this log's id: records up to its mark are already in the file.
         *     A mark past the end of the log means the log lost its tail after
         *     the file was saved, and the file is the newer of the two
         *   - another log's id, or 0 for none: its numbers mean nothing here,
         *     so it's replayed as before. 0 can't be read as "saved while this
         *     log was off": a RETRIEVE installs files from a primary that may
         *     keep no log, and every write after it is in this log
         *   - no stamp at all: a file from before TODO 520, replayed as before
         */
        change_log->ensure_identity(name);
        const uint64_t log_id = change_log->id();
        const uint64_t log_end = change_log->mark();
        std::vector<uint64_t> in_file(shards.size(), 0);
        uint32_t ahead = 0;
        uint64_t newest_stamp = 0;
        for (size_t i = 0; i < shards.size(); ++i) {
            const auto& s = shards[i];
            if (!s || !s->file_stamped)
                continue;
            if (s->file_log_id == log_id) {
                in_file[i] = s->file_log_mark;
                newest_stamp = std::max(newest_stamp, s->file_log_mark);
                if (s->file_log_mark > log_end)
                    ++ahead;
            }
        }
        uint32_t already = 0;

        /*
         * Whether a recorded placement can be checked - TODO 358. Where routing
         * is a hash of the key it is a pure function of the key, so a record
         * that says which shard it went to can be verified against it. Range
         * routing is not: `rindex` moves keys between shards while the space
         * runs, so a disagreement would mean nothing at all.
         */
        const bool routing_is_a_function_of_the_key = !opt_range_sharded;

        uint32_t applied = 0, erased = 0, cleared = 0, rerouted = 0, agreed = 0, disagreed = 0;
        // records that reached the callback and were not applied. Each one is a
        // write this space is missing, so each is counted and the first is named
        uint32_t off_the_end = 0, no_shard = 0, not_a_write = 0;
        size_t first_off_the_end = 0;
        bool off_the_end_seen = false;
        std::string first_dropped_key;
        bool dropped_key_seen = false;
        uint8_t first_odd_type = 0;
        // the first one named, not the last, and a flag rather than "is it empty"
        // because an empty key is a key
        const auto note_dropped = [&](const art::value_type& key) {
            if (!dropped_key_seen) {
                first_dropped_key.assign(key.chars(), key.size);
                dropped_key_seen = true;
            }
        };
        /*
         * Over max_memory is allowed while this replays - TODO 483. A refused
         * write threw out of here and out of the constructor, so the space didn't
         * open, and nothing could evict to make room because maintenance hadn't
         * started. The log says what the space held, so it all goes back, and
         * the first maintenance pass trims it.
         */
        const lift_memory_limit lifted;
        const auto outcome = change_log->replay([&](const aof::record& r) {
            if (r.type == aof::record_type::clear) {
                // FLUSHDB or FLUSHALL, at this point in the writes - TODO 478.
                // The space, not a key, so there's nothing to route. The shards
                // don't hold the log yet, so this isn't logged again. Not a
                // shard whose file was saved after it - TODO 520
                for (size_t i = 0; i < shards.size(); ++i) {
                    if (shards[i] && r.sequence > in_file[i])
                        shards[i]->clear();
                }
                ++cleared;
                return;
            }
            const art::value_type key{r.key.data(), (unsigned) r.key.size()};
            /*
             * Where the record says it went, when that still means something.
             *
             * A key does not say which shard it belongs to. A container's
             * entries live on the shard its *name* routes to, and the composite
             * `container|field` keys are written into that shard - so routing a
             * composite key by itself puts it somewhere else, and the read,
             * which routes by the container, never finds it. Nothing recovers a
             * container name from a composite key, so the record carries the
             * placement instead.
             *
             * With a different shard count those numbers mean nothing, so the
             * key is routed instead. Right for plain keys, wrong for container
             * entries, which is counted and reported rather than left for a read
             * that returns nothing.
             */
            placed how;
            const size_t at = place(r, how);
            if (how == placed::recorded && routing_is_a_function_of_the_key) {
                // a plain key has to hash to where it says it went. a
                // container entry is placed by its container's name and will
                // not, so this is read as a shape at the end rather than
                // acted on one record at a time
                if (get_shard_index(key) == at) {
                    ++agreed;
                } else {
                    ++disagreed;
                }
            } else if (how == placed::rerouted) {
                ++rerouted;
            }
            if (at >= shards.size()) {
                // the record names a shard this space does not have. Only reachable
                // when the count matched and the recorded number was out of range,
                // which means the file is not what it claims to be
                ++off_the_end;
                if (!off_the_end_seen) {
                    first_off_the_end = at;
                    off_the_end_seen = true;
                }
                note_dropped(key);
                return;
            }
            const auto& shard = shards[at];
            if (!shard) {
                // a hole in the shard vector. Nothing here creates one, so this is
                // a load that went wrong upstream rather than anything about the log
                ++no_shard;
                note_dropped(key);
                return;
            }
            if (r.sequence <= in_file[at]) {
                ++already;              // the shard's file has it, or something newer
                return;
            }
            unique_latch release(shard->get_latch());
            if (r.type == aof::record_type::set) {
                // the options as recorded, so a compressed value goes back as a
                // compressed value rather than as its bytes - TODO 355
                const art::key_options opts(r.options, (uint64_t) r.expiry_ms);
                const art::value_type value{r.value.data(), (unsigned) r.value.size()};
                shard->insert(opts, key, value, true, [](const art::node_ptr&) {});
                ++applied;
            } else if (r.type == aof::record_type::erase) {
                shard->remove(key, [](const art::node_ptr&) {});
                ++erased;
            } else {
                // replay() is meant to hand over writes and deletes only - it
                // skips checkpoints, so a checkpoint here is a bug in it, and
                // any other type is a record this build does not know
                ++not_a_write;
                if (!first_odd_type)
                    first_odd_type = (uint8_t) r.type;
                note_dropped(key);
            }
        });

        if (already) {
            barch::log({"skipped", already, "change log records for", name,
                        "that were already in their shard files"});
        }
        if (ahead) {
            /*
             * Files the log is behind. They're kept as they are, and the space
             * saves once before it takes a write, so every file names this log
             * and a mark it has again. Until then, the next numbers the log hands
             * out must not be ones a file already claims.
             */
            barch::err({"change log for", name, "ends at sequence", log_end, "but", ahead,
                        "shard files were saved at up to", newest_stamp, "- its tail was lost"
                        " after they were saved. Those shards keep what their files hold"});
            change_log->advance_past(newest_stamp);
            resave_after_replay = true;
        }
        if (applied || erased || cleared) {
            barch::log({"replayed", applied, "writes,", erased, "deletes and", cleared,
                        "clears into", name, "from its change log"});
            if (const auto mm = barch::get_max_module_memory();
                statistics::logical_allocated() > mm) {
                barch::log({"the replay left", name, "over max_memory -",
                            statistics::logical_allocated(), "of", mm,
                            "bytes. Eviction will bring it back under, if a policy is set"});
            }
        } else if (outcome.records) {
            // read something and applied none of it. Not normal - a record that
            // is neither a write nor a delete is the only way here
            barch::log({"change log for", name, "read", outcome.records,
                        "records after its last checkpoint and applied none of them"});
        } else {
            // nothing after the last checkpoint, which is what a clean shutdown
            // leaves. Said out loud because it is also what a log being written
            // somewhere else looks like, and one line per space at start is cheap
            barch::log({"change log for", name,
                        "holds nothing after its last checkpoint - nothing to replay"});
        }
        if (off_the_end) {
            barch::err({"change log for", name, "has", off_the_end, "records naming shard",
                        first_off_the_end, "or higher, and this space has", shards.size(),
                        "- those writes were not applied. The first was for key",
                        first_dropped_key, ". A log saying that is not this space's log"});
        }
        if (no_shard) {
            barch::err({"change log for", name, "could not be applied for", no_shard,
                        "records because the shard they route to is not there. The first"
                        " was for key", first_dropped_key,
                        "- the space did not load completely, so this is not about the log"});
        }
        if (not_a_write) {
            barch::err({"change log for", name, "holds", not_a_write, "records that are"
                        " neither a write nor a delete - the first is type",
                        (int) first_odd_type, ". They were not applied. Either the replay"
                        " handed over a checkpoint, which is a bug in it, or the file was"
                        " written by a newer build of barch"});
        }
        if (agreed == 0 && disagreed >= 8) {
            barch::err({"change log for", name, "has", disagreed, "records and not one of"
                        " them hashes to the shard it says it went to. That is what a log"
                        " from another space or a changed key_split looks like - it has"
                        " been applied, but check it is the right file"});
        }
        if (rerouted) {
            barch::err({"change log for", name, "was written at a different shard count,"
                        " so", rerouted, "records were routed by key instead of by where"
                        " they were. Plain keys are fine; entries of a hash, list or"
                        " ordered set may be on the wrong shard and unreadable. Load this"
                        " space at the count it was written with, or rebuild it"});
        }
        if (outcome.stopped_early) {
            /*
             * The log ended in something that did not verify, which is what a
             * crash under a durability weaker than `each` leaves behind. What
             * came before it has been applied and is sound; what follows cannot
             * be trusted and is not guessed at.
             */
            barch::err({"change log for", name, "stops at sequence", outcome.at_sequence,
                        "-", aof::describe(outcome.why),
                        "- later records, if any, were not applied"});
        }
    }

    void key_space::start_maintain() {
        if (background_stopped.load())
            return;
        exiting = false;
        // on the shared pool, not a thread of this space's own - TODO 748
        maintenance = std::make_shared<maintenance_slot>();
        maintenance->pass = [this] { maintain_once(); };
        ksp().pool.add(maintenance);
    }

    void key_space::maintain_once() {
        auto tshards = this->get_shards();
        repl::distribute();
        // the writes queued for this space's indexes - TODO 422
        try {
            barch::pindex::tick(canonical_name, tshards, index_checked);
        } catch (const std::exception& e) {
            barch::err({"could not update the indexes of", name, e.what()});
        }
        ++statistics::maintenance_cycles;
        // snapshots open longer than tx_max_age_ms let go of - TODO 701
        {
            std::shared_ptr<tx_versions> v;
            {
                barch::lock_guard lock(versions_mu);
                v = versions;
            }
            if (v)
                statistics::tx_expired += v->expire(barch::get_tx_max_age_ms());
        }

        /*
         * Bound the process's own cgroup to the working set plus
         * headroom - TODO 348. Off unless asked for, rate limited
         * inside, and it says why rather than failing quietly: the
         * usual reason is that the process does not own a writable
         * cgroup, which is a deployment fact and not an error here.
         */
        /*
         * `aof_durability = timer` means the log is pushed to the
         * device on this tick and not per record - TODO 355. Only
         * for timer: `each` is already synchronous, `none` asked for
         * no syncing at all, and a byte threshold does its own.
         */
        if (change_log
            && barch::get_aof_sync().mode == aof_sync_setting::timer) {
            try {
                change_log->sync();
            } catch (const std::exception& e) {
                barch::err({"could not sync the change log for", name, e.what()});
            }
        }
        // and the message queues declared `durability = timer` - TODO 515
        barch::mq::sync_timer_queues();

        if (barch::get_cgroup_memory_control()) {
            std::string why;
            // it says why itself, once per distinct reason - a shared
            // cgroup or an unwritable one is a deployment fact that
            // should be stated once and not once a tick
            heap::apply_cgroup_memory_max(why);
        }

        // not a replicated space: each member would move keys between its
        // shards on its own schedule, while the log applies writes shard by
        // shard. Its members keep the layout the log gives them - TODO 663
        if (opt_range_sharded && !has_raft()) {
            // rebalancing lives here rather than on the insert path. Two
            // reasons, and the second is the one that matters: an insert that
            // has to move a block of keys is a latency spike a background
            // sweep does not have, and putting every write to the table on
            // one thread is what lets a router validate its route by simply
            // re-reading the table under the lock it just took.
            //
            // A sweep is bounded by how many pairs of shard locks it may
            // take, not by how much work is left, so it cannot hold up this
            // thread; what it does not finish, the next one continues
            try {
                // nor while a dependant shares the boundaries - TODO 716.
                // Nor while a shard's load failed: that shard saves nothing, so
                // keys moved onto it are lost when the others save - TODO 903
                bool failed = std::any_of(tshards.begin(), tshards.end(),
                                          [](const shard_ptr& s) { return s && s->holds_failed_load(); });
                if (!failed && !rebalance_held())
                    rindex.sweep(tshards, get_range_shard_budget(),
                                 get_range_shard_tolerance(), tshards.size() * 64,
                                 [this] { return rebalance_held(); });
            } catch (std::exception& e) {
                barch::err({"exception rebalancing range shards:", e.what()});
            }
        }
        // past the rebalancer, so two of these mean one whole sweep ran - TODO 903
        passes.fetch_add(1, std::memory_order_release);

        /*
         * Whole file eviction - see TODO 302.
         *
         * The key level sweep in shard.cpp is refused `fs:` keys, because
         * a stored file is a name record, an inode and one key per chunk
         * and that sweep sees one leaf at a time. So the memory it is not
         * allowed to take comes back here, where a file can be staged
         * into one commit and either goes entirely or not at all.
         *
         * It runs on the same terms the key level sweep does: only over
         * the pre-eviction threshold, and only when an all-keys policy is
         * on, since a volatile policy has not been asked to touch
         * anything without an expire and a stored file has none. Budgeted
         * at a few files a pass rather than "until it fits", the way the
         * range rebalancer above is - what this one does not finish, the
         * next cycle continues.
         */
        try {
            if (!fs_source.empty() && !tshards.empty()
                && fs_evictable(tshards[0])) {
                auto self = barch::get_keyspace(get_canonical_name());
                if (self)
                    statistics::files_evicted += barch::fs::evict_some(self, 8);
            }
        } catch (std::exception& e) {
            barch::err({"exception evicting files:", e.what()});
        }

        // in a Raft space only the leader samples and trains - TODO 1055
        if (!exiting) {
            bool sample = !has_raft();
            if (!sample) {
                const auto groups = raft_groups();
                sample = !groups.empty() && groups[0]->leader();
            }
            dictionary::set_sampling(get_name(), sample);
        }
        // a dictionary trained under a shard's latch is stored here,
        // where none is held, and only then used - TODO 527. Not while
        // the process exits, like the saves below: storing one saves
        // the space, and what a save reads is being torn down
        if (!exiting && dictionary::has_pending(get_name())) {
            if (auto self = barch::get_keyspace(get_canonical_name()))
                dictionary::persist_pending(self);
        }

        // read once per tick, so every shard agrees on whose save it is.
        // Also after a write that changed two shards as one, until a
        // whole save covers it - TODO 519. One that comes in during
        // the tick makes the shards refuse to save alone, and they're
        // still due on the next one
        const bool space_saves = is_stateful_sharding()
                                 || (cross_shard && cross_shard->unsaved());
        bool save_due = false;
        for (auto s : tshards) {
            s->opt_space_saves.store(space_saves, std::memory_order_relaxed);
            try {
                s->maintenance();
            }catch (std::exception& e) {
                barch::err({"exception in maintenance:",e.what()});
            }
            if (space_saves && s->save_due())
                save_due = true;
            if (exiting) break;
        }

        /*
         * A hash-sharded space saves one shard at a time, above, and
         * none of those saves checkpoints: each covers one shard.
         * Between them they may cover the log up to some point,
         * though, and that's the checkpoint - TODO 484. Without it
         * only SAVE ever trimmed the log, so it grew for as long as
         * the space ran and a restart replayed all of it.
         *
         * Not for a stateful space: the rebalancer moves keys between
         * shards without a record, so one shard's mark says nothing
         * about where its keys are. Its saves are whole-space ones
         * below, which checkpoint themselves.
         */
        if (!space_saves && !exiting) {
            try {
                if (const auto log = get_change_log()) {
                    std::vector<uint64_t> saved(tshards.size(), 0);
                    for (const auto& s : tshards) {
                        const size_t at = s->get_shard_number();
                        if (at < saved.size())
                            saved[at] = s->log_saved_through.load(std::memory_order_relaxed);
                    }
                    if (log->checkpoint_saved(space_name(), saved))
                        log->trim_to_last_checkpoint();
                }
            } catch (std::exception& e) {
                barch::err({"could not checkpoint the change log of", name, ":", e.what()});
            }
        }

        /*
         * One shard due means every shard saves, frozen - TODO 462.
         * The rebalancer moves keys between shards, so saving only the
         * shard that's due can leave a moved key in neither file. This
         * is SAVE's own path, so it checkpoints and trims the change
         * log too.
         */
        if (save_due && !exiting) {
            try {
                if (auto self = barch::get_keyspace(get_canonical_name())) {
                    if (sharded_store(self).save_space() > 0)
                        barch::err({"interval save of", name, "failed for some shards"});
                }
            } catch (std::exception& e) {
                barch::err({"exception saving", name, ":", e.what()});
            }
        }

        try {
            drop_idle_sql();
        } catch (const std::exception& e) {
            barch::err({"exception dropping idle sql:", e.what()});
        }
    }

    void key_space::fail_foreign_flights() {
        heap::vector<abstract_session_ptr> sessions;
        for (auto& sh : shards) {
            if (!sh) continue;
            // DROP used to hold these already; try_lock_for then fails at once
            // (EDEADLK / false) on a non-recursive mutex. Still fail the
            // flights: the space is going away either way.
            std::unique_lock lck(sh->get_latch(), std::defer_lock);
            if (!lck.try_lock_for(std::chrono::milliseconds(sh->lock_to_ms)))
                barch::warn({"foreign unload lock busy", name});
            auto* s = static_cast<shard*>(sh.get());
            s->fail_foreign("FOREIGN space unloaded", sessions);
            for (auto& [k, fl] : s->flights) {
                if (!fl->owns_inflight) continue;
                fl->owns_inflight = false;
                if (foreign_inflight > 0)
                    --foreign_inflight;
            }
        }
        // a space being unloaded wakes every waiter it has, and there is no key behind
        // this one - the block is being failed, not satisfied, so there is no turn to
        // pass on
        for (auto& sess : sessions)
            sess->do_block_continue(std::string());
    }

    void key_space::stop_maintain() {
        exiting = true;
        if (!maintenance)
            return;
        // the pool is gone only at exit, after every space in the registry stopped
        if (auto* pool = maintenance_pool::get())
            pool->remove(maintenance);
    }

    key_space::~key_space() {
        barch::stop_http_server(canonical_name);
        stop_maintain();
        fail_foreign_flights();
        if (src)
            src->release_rebalance();
        // a shard can outlive its space for a moment; it saves no more versions. A write
        // that loaded a pointer first still has it: the shard owns both - TODO 882
        for (auto& t : shards)
            if (auto* sh = dynamic_cast<barch::shard*>(t.get()))
            {
                sh->versions_at.store(nullptr, std::memory_order_release);
                sh->locks_at.store(nullptr, std::memory_order_release);
            }
        shards.clear();
    }

    std::shared_ptr<tx_versions> key_space::versions_for_tx(const key_space_ptr& self) {
        barch::lock_guard lock(versions_mu);
        if (!versions)
            versions = std::make_shared<tx_versions>(self);
        // every BEGINTX: a shard put in since (a load, a reload) gets it too
        for (auto& t : shards)
            if (auto* sh = dynamic_cast<barch::shard*>(t.get())) {
                if (!sh->versions_owner)
                    sh->versions_owner = versions;
                sh->versions_at.store(versions.get(), std::memory_order_release);
            }
        return versions;
    }

    std::shared_ptr<tx_locks> key_space::locks_for_tx() {
        barch::lock_guard lock(versions_mu);
        if (!locks) {
            locks = std::make_shared<tx_locks>();
            has_locks.store(true, std::memory_order_release);
        }
        for (auto& t : shards)
            if (auto* sh = dynamic_cast<barch::shard*>(t.get())) {
                if (!sh->locks_owner)
                    sh->locks_owner = locks;
                sh->locks_at.store(locks.get(), std::memory_order_release);
            }
        return locks;
    }

    tx_versions::~tx_versions() {
        statistics::tx_layers -= (int64_t) layers.size();
        for (const auto& [v, l] : layers)
            for (const auto& t : l)
                if (t)
                    --statistics::tx_layer_shards;
    }

    uint64_t tx_versions::begin() {
        barch::lock_guard lock(mu);
        const uint64_t s = ++current;
        open.emplace(s, std::chrono::steady_clock::now());
        any_open.store(true, std::memory_order_release);
        return s;
    }

    void tx_versions::trim(std::map<uint64_t, layer>& dropped) {
        if (open.empty()) {
            any_open.store(false, std::memory_order_release);
            dropped.swap(layers);
            return;
        }
        // a layer below the oldest snapshot holds nothing anyone still reads
        const uint64_t oldest = open.begin()->first;
        while (!layers.empty() && layers.begin()->first < oldest)
            dropped.insert(layers.extract(layers.begin()));
    }

    /*
     * A layer shard comes from the spares when there's one for its number, else it's
     * made - TODO 773. Made like an overlay's: plain ordered, no compression, nothing
     * beneath it, no files.
     */
    shard_ptr tx_versions::spare_or_new(size_t shard) {
        {
            barch::lock_guard lock(spare_mu);
            if (shard < spare.size() && !spare[shard].empty()) {
                auto t = std::move(spare[shard].back());
                spare[shard].pop_back();
                spare_bytes -= std::min(spare_bytes, shard_bytes(t));
                return t;
            }
        }
        auto b = base.lock();
        if (!b)
            return nullptr;
        static std::atomic<uint64_t> ids{0};
        heap::allocator<barch::shard> alloc;
        auto t = std::allocate_shared<barch::shard>(alloc, "-l" + std::to_string(++ids), shard,
                                                    barch::shard::scratch_t{});
        t->opt_ordered_keys = b->opt_ordered_keys.load();
        t->opt_hybrid_keys = false;
        t->opt_compression = false;
        t->apply_lru_options();
        t->opt_drop_on_release = false;
        ++statistics::tx_layer_shards_made;
        return t;
    }

    size_t tx_versions::shard_bytes(const shard_ptr& t) {
        auto* sh = dynamic_cast<barch::shard*>(t.get());
        if (!sh)
            return SIZE_MAX;
        return sh->kept_resident;
    }

    /*
     * The shards of the layers dropped, emptied and kept for the next ones - TODO 773.
     * Making one maps arena pages and dropping it unmaps them, which with a layer for
     * every BEGINTX was most of what a commit cost. Kept up to two a shard number and
     * tx_overlay_pool_bytes in all, counted by what they have in RAM rather than what
     * they map; one somebody still holds (a read that took it from layers_from) just
     * goes, when they let it go.
     */
    void tx_versions::recycle(std::map<uint64_t, layer>& dropped) {
        heap::vector<std::string> keys;
        const size_t most = (size_t) barch::get_tx_overlay_pool_bytes();
        for (auto& [v, l] : dropped) {
            for (auto& t : l) {
                if (!t)
                    continue;
                --statistics::tx_layer_shards;
                if (most == 0 || t.use_count() != 1)
                    continue;
                auto* sh = dynamic_cast<barch::shard*>(t.get());
                if (!sh)
                    continue;
                const size_t n = t->get_shard_number();
                {
                    barch::lock_guard lock(spare_mu);
                    if (n < spare.size() && spare[n].size() >= 2)
                        continue;
                }
                /*
                 * The shard's write lock before its counters are read - TODO 1150. Out
                 * of layers, nothing can take the shard again, and use_count() == 1
                 * says every holder let go. A writer wrote it under this lock, so taking
                 * it orders those writes before the reads here, in a way TSan sees. The
                 * acquire fence used before (TODO 1086) was right, but TSan doesn't model
                 * fences and kept reporting it.
                 */
                storage_release hold(t);
                const size_t bytes = resident_estimate(*sh, ++measured % 16 == 0);
                {
                    barch::lock_guard lock(spare_mu);
                    if (bytes > most || spare_bytes + bytes > most || (n < spare.size() && spare[n].size() >= 2))
                        continue;
                }
                if (!emptied_locked(sh, keys))
                    continue;
                sh->set_tomb_count(0);
                barch::lock_guard lock(spare_mu);
                if (spare.size() <= n)
                    spare.resize(n + 1);
                if (spare[n].size() >= 2 || spare_bytes + bytes > most)
                    continue;
                spare_bytes += bytes;
                spare[n].push_back(std::move(t));
            }
        }
    }

    void tx_versions::end(uint64_t snapshot) {
        // the layers dropped go once the lock is let go: a shard's destructor isn't quick
        std::map<uint64_t, layer> dropped;
        {
            barch::lock_guard lock(mu);
            open.erase(snapshot);
            claimed.erase(snapshot);
            gone.erase(snapshot);
            trim(dropped);
        }
        statistics::tx_layers -= (int64_t) dropped.size();
        recycle(dropped);
    }

    bool tx_versions::claim(uint64_t snapshot) {
        barch::lock_guard lock(mu);
        if (!open.count(snapshot))
            return false;
        claimed.insert(snapshot);
        return true;
    }

    bool tx_versions::expired(uint64_t snapshot) {
        barch::lock_guard lock(mu);
        return gone.count(snapshot) > 0;
    }

    size_t tx_versions::expire(uint64_t max_age_ms) {
        if (max_age_ms == 0 || !versioning())
            return 0;
        std::map<uint64_t, layer> dropped;
        size_t n = 0;
        {
            barch::lock_guard lock(mu);
            const auto too_old = std::chrono::steady_clock::now() - std::chrono::milliseconds(max_age_ms);
            for (auto it = open.begin(); it != open.end();) {
                if (it->second < too_old && !claimed.count(it->first)) {
                    gone.insert(it->first);
                    it = open.erase(it);
                    ++n;
                } else {
                    ++it;
                }
            }
            if (n)
                trim(dropped);
        }
        statistics::tx_layers -= (int64_t) dropped.size();
        recycle(dropped);
        return n;
    }

    shard_ptr tx_versions::layer_shard(size_t shard) {
        {
            barch::lock_guard lock(mu);
            if (open.empty())
                return nullptr;
            auto it = layers.find(current);
            if (it != layers.end() && shard < it->second.size() && it->second[shard])
                return it->second[shard];
        }
        /*
         * Got without mu, which every BEGINTX and COMMITTX takes - TODO 773. Only the
         * writers of base shard `shard` get here for it, under that shard's write lock,
         * so the slot is still empty after; if it isn't, this one goes back to the
         * spares. A BEGINTX may have moved current on meanwhile, and the before-image
         * goes in the layer of the version current is now.
         */
        auto made = spare_or_new(shard);
        if (!made)
            return nullptr;
        shard_ptr out;
        {
            barch::lock_guard lock(mu);
            if (!open.empty()) {
                auto [it, fresh] = layers.try_emplace(current);
                if (fresh)
                    ++statistics::tx_layers;
                auto& l = it->second;
                if (l.size() <= shard)
                    l.resize(shard + 1);
                if (!l[shard]) {
                    l[shard] = std::move(made);
                    ++statistics::tx_layer_shards;
                }
                out = l[shard];
            }
        }
        if (made) {
            // not needed after all, and empty: back with the spares within the pool cap
            const size_t most = (size_t) barch::get_tx_overlay_pool_bytes();
            const size_t bytes = shard_bytes(made);
            if (most > 0 && bytes <= most) {
                barch::lock_guard lock(spare_mu);
                const size_t n = made->get_shard_number();
                if (spare.size() <= n)
                    spare.resize(n + 1);
                if (spare[n].size() < 2 && spare_bytes + bytes <= most) {
                    spare_bytes += bytes;
                    spare[n].push_back(std::move(made));
                }
            }
        }
        return out;
    }

    heap::vector<shard_ptr> tx_versions::layers_from(uint64_t s, size_t shard) {
        heap::vector<shard_ptr> out;
        barch::lock_guard lock(mu);
        for (auto it = layers.lower_bound(s); it != layers.end(); ++it)
            if (shard < it->second.size() && it->second[shard])
                out.push_back(it->second[shard]);
        return out;
    }

    bool tx_versions::changed_since(uint64_t s, size_t shard, art::value_type key) {
        for (const auto& t : layers_from(s, shard)) {
            auto* layer = dynamic_cast<barch::shard*>(t.get());
            if (!layer)
                continue;
            read_lock hold(t);
            if (!art::search(layer, key).null())
                return true;
        }
        return false;
    }

    bool tx_versions::changed_in(uint64_t s, art::value_type lo, art::value_type hi) {
        heap::vector<shard_ptr> from;
        {
            barch::lock_guard lock(mu);
            for (auto it = layers.lower_bound(s); it != layers.end(); ++it)
                for (const auto& t : it->second)
                    if (t)
                        from.push_back(t);
        }
        for (const auto& t : from) {
            read_lock hold(t);
            if (lo.empty()) {
                // from the first key: an iterator from an empty key doesn't stand on it
                auto* sh = dynamic_cast<barch::shard*>(t.get());
                const auto m = sh ? art::minimum(sh) : art::node_ptr{};
                if (m.is_leaf && (hi.empty() || m.const_leaf()->get_key() < hi))
                    return true;
                continue;
            }
            art::raw_iterator i(t, lo);
            if (i.ok() && (hi.empty() || i.key() < hi))
                return true;
        }
        return false;
    }

    size_t tx_versions::layer_count() {
        barch::lock_guard lock(mu);
        return layers.size();
    }

    shard_ptr key_space::get_local() {
        static std::atomic<uint64_t> sid;
        thread_local shard_ptr shard;
        if (!shard) {
            heap::allocator<key_space> alloc;
            ++sid;
            shard = std::allocate_shared<barch::shard>(alloc,  name + std::to_string(sid.load()), 0, 0);
            //shard->load(true);
        }
        return shard;
    }
    shard_ref key_space::get_ref(size_t shard) {
        if (shards.empty()) {
            abort_with("shard configuration is empty");
        }
        auto r = shards[shard % shards.size()].get();
        if (r == nullptr) {
            abort_with("shard not found");
        }
        return r;
    }


    std::shared_ptr<abstract_shard> key_space::get(size_t shard) {
        if (shards.empty()) {
            abort_with("shard configuration is empty");
        }
        auto r = shards[shard % shards.size()];
        if (r == nullptr) {
            abort_with("shard not found");
        }
        return r;
    }

    bool key_space::attach_raft(const cluster::binding_ptr& b, size_t from, size_t to, std::string& err) {
        barch::lock_guard l(raft_lock);
        if (b && change_log) {
            err = "space " + canonical_name + " keeps a change log, so it can't also be replicated with Raft";
            return false;
        }
        const auto& all = get_shards();
        shard_raft.resize(all.size());
        bool any = false;
        for (size_t i = 0; i < all.size(); ++i) {
            if (i >= from && i < to && all[i]) {
                storage_release release(all[i]);
                all[i]->raft = b;
                shard_raft[i] = b;
            }
            any = any || shard_raft[i] != nullptr;
        }
        raft_on.store(any);
        // no samples until the tick finds this node leads it - TODO 1055
        if (any)
            dictionary::set_sampling(get_name(), false);
        return true;
    }

    cluster::binding_ptr key_space::get_raft() const {
        barch::lock_guard l(raft_lock);
        cluster::binding_ptr one;
        for (const auto& b : shard_raft) {
            if (!b) continue;
            if (one && one != b) return nullptr;    // split over several
            one = b;
        }
        return one;
    }

    cluster::binding_ptr key_space::raft_for_shard(size_t shard) const {
        barch::lock_guard l(raft_lock);
        return shard < shard_raft.size() ? shard_raft[shard] : nullptr;
    }

    std::vector<cluster::binding_ptr> key_space::raft_groups() const {
        barch::lock_guard l(raft_lock);
        std::vector<cluster::binding_ptr> out;
        for (const auto& b : shard_raft)
            if (b && std::find(out.begin(), out.end(), b) == out.end()) out.push_back(b);
        return out;
    }

    size_t key_space::get_shard_index(art::value_type key) {
        return get_shard_index(key.chars(), key.size);
    }
#if 0
    static uint64_t hash_fun(const char *str, size_t size) {
        uint64_t hash = 5381;
        int c;
        for (size_t s = 0; s < size; s++) {
            c = str[s];
            hash = ((hash << 5) + hash) + c; // hash * 33 + c
        }
        return hash;
    }
#else
    static uint64_t hash_fun(const char *str, size_t size) {
        return barch::key_hash(str, size);
    }
#endif
    size_t key_space::get_shard_index(const char* key, size_t key_len) {
        const size_t n = get_shard_count();
        if (n == 1) {
            return 0;
        }
        auto shard_key = art::value_type{key,key_len};

        if (opt_range_sharded) {
            // a binary search of at most shard_count boundaries, against a table that is
            // replaced rather than mutated, so this takes no lock and never sees a half
            // written one. It can still be overtaken by a rebalance - see route_moved
            return rindex.route(shard_key);
        }
        return shard_index_of_hash(hash_fun(shard_key.chars(), shard_key.size), n);
    }

    shard_ptr key_space::get(art::value_type key, uint64_t h) {
        const size_t n = get_shard_count();
        if (n == 1 || opt_range_sharded)
            return get(get_shard_index(key.chars(), key.size));
        return get(shard_index_of_hash(h, n));
    }

    size_t key_space::shard_index_of_hash(uint64_t h, size_t n) {
#if defined(__SIZEOF_INT128__)
        if (n > UINT32_MAX) [[unlikely]]
            return h % n;
        /*
         * h % n without the divide - TODO 846. The divide was 2% of a GET. This
         * is Lemire's fastmod: exact for any 64 bit h and n below 2^32, so every
         * key lands in the shard it always did and old files still load. The
         * magic number is per thread and worked out again when n changes.
         */
        thread_local uint64_t mod_n = 0;
        thread_local __uint128_t mod_m = 0;
        if (mod_n != n) [[unlikely]] {
            mod_m = ~(__uint128_t) 0 / n + 1;
            mod_n = n;
        }
        const __uint128_t low = mod_m * h;
        const __uint128_t lo = (__uint128_t) (uint64_t) low * n;
        const __uint128_t hi = (__uint128_t) (uint64_t) (low >> 64) * n;
        return (size_t) ((hi + (lo >> 64)) >> 64);
#else
        return h % n;
#endif
    }

    bool key_space::is_stateful_sharding() const {
        // hash routing is a function of the key. range routing is not: the table
        // and which shard holds which key change while the space runs. SAVE,
        // LOAD, RELOAD and SAVEALL freeze the space when this is true. a later
        // method that can move a key returns true here. today only range does.
        return opt_range_sharded;
    }

    bool key_space::route_moved(art::value_type key, const shard_ptr& t) {
        if (!opt_range_sharded || !t) return false;
        return get_shard_index(key) != t->get_shard_number();
    }

    size_t key_space::get_shard_index(const std::string& key) {
        return get_shard_index(key.c_str(), key.size());
    }

    size_t key_space::get_shard_index(ValkeyModuleString **argv) {
        size_t nlen = 0;
        const char *n = ValkeyModule_StringPtrLen(argv[1], &nlen);
        if (key_ok(n, nlen) != 0) {
            abort_with("invalid shard key");
        }
        return get_shard_index(n,nlen);
    }

    shard_ptr key_space::get(ValkeyModuleString **argv) {
        return get(get_shard_index(argv));
    }

    shard_ptr key_space::get(art::value_type key) {
        return get(get_shard_index(key.chars(), key.size));
    }
    shard_ref key_space::get_ref(art::value_type key) {
        return get_ref(get_shard_index(key.chars(), key.size));
    }
    shard_ref key_space::get_ref(art::value_type key, uint64_t h) {
        const size_t n = get_shard_count();
        if (n == 1 || opt_range_sharded)
            return get_ref(get_shard_index(key.chars(), key.size));
        return get_ref(shard_index_of_hash(h, n));
    }
    shard_ref key_space::get_ref(ValkeyModuleString **argv) {
        return get_ref(get_shard_index(argv));
    }

    [[nodiscard]] std::string key_space::get_name() const {
        return name;
    };
    [[nodiscard]] std::string key_space::get_canonical_name() const {
        return undecorate(name);
    };

    const heap::vector<shard_ptr>& key_space::get_shards() {
        return shards;
    };
    void key_space::merge(merge_options options) {
        merge(source(), options);
    }
    void key_space::each_shard(std::function<void(shard_ptr)> f) {
        for (auto& s: shards) {
            f(s);
        }
    }
    size_t key_space::get_shard_count() const {
        return shards.size();
    }
    size_t key_space::hash_buf_size() const {
        return 0;
    }

    bool key_space::buffer_insert(const std::string &key, const std::string &value) {
        try {
            auto fc = [&](const art::node_ptr &) -> void {};
            auto k = encode_key(art::value_type{key});
            auto v = art::value_type{value};
            auto t = this->get(v);
            key_options spec;
            storage_release r(t);
            t->opt_insert(spec,k.get_value(),v,true,fc);
            return true;
        }catch (std::exception& ) {
            return false;
        }
    }

    void key_space::merge(key_space_ptr into, merge_options options) {
        if (!into) return;
        /*
         * Shard N into shard N only works when both put a key in the same shard - TODO
         * 718. Two hash sharded spaces with one shard count do, and so does a dependant
         * merged into its range sharded source, which shares its table. Otherwise a
         * range sharded target routes each key by its own table, which it can do from
         * the stored key: that's how it's cut. The caller holds the target whole, and
         * holds its rebalancer, so the table can't move during the merge. A hash
         * sharded target can't be routed from a stored key (a number's or a container
         * entry's isn't what a command hashes), so KSPACE MERGE refuses the rest.
         */
        abstract_shard::merge_route route{};
        if (into->is_range_sharded() && (!opt_range_sharded || rindex.get() != into->routes().get())) {
            auto table = into->routes().get();
            route = [into, table](art::value_type key) {
                return into->get(range_index::route(*table, key));
            };
        }
        for (auto &d : shards) {
            auto sn = d->get_shard_number();
            d->merge(into->get(sn), options, route);
        }
    }
    void key_space::depends(const key_space_ptr& source) {
        /*
         * An overlay from make_overlay is its transaction's alone and only ever lies over
         * its origin, which nothing can make depend on it, so it can't close a cycle -
         * TODO 777. Looking for one copies the origin's pointers and its shards', and with
         * every server thread doing that at each BEGINTX and COMMITTX, the counts in them
         * went from core to core: most of what wiring an overlay up cost.
         */
        const bool overlay = reusable_overlay;
        if (!overlay) {
            auto current = source;
            while (current && current.get() != this) {
                current = current->source();
            }
            if (current && current.get() == this) {
                throw_exception<std::invalid_argument>("cannot have cyclic dependencies");
            }
        }
        /*
         * A dependant's shard N reads its source's shard N, so a range sharded pair has
         * to agree on where every key goes - TODO 716. The dependant takes the source's
         * table and its keys move to fit it, and the source keeps its boundaries while
         * the dependant lasts: a dependant never rebalances itself (range_index's
         * `moveable`). The hold goes out before the table is read, and then a shed
         * already part way through is waited out - TODO 771. KSPACE DEPENDS holds the
         * source shared, so none is, but BEGINTX holds no lock at all. A fit that
         * throws lets go of the hold again.
         *
         * And before the old source is let go, so a space moving from one dependant to
         * the next is never left free to rebalance in between.
         */
        if (source) {
            source->hold_rebalance();
            try {
                if (source->is_range_sharded()) {
                    source->routes().settle();
                    if (opt_range_sharded && rindex.get() != source->routes().get()) {
                        const size_t moved = rindex.fit(shards, source->routes().get());
                        if (moved)
                            barch::log({"moved", moved, "keys in", name, "to its source's boundaries"});
                    }
                }
            } catch (...) {
                source->release_rebalance();
                throw;
            }
        }
        auto old = std::move(this->src);
        this->src = source;
        for (auto &d : shards) {
            auto sn = d->get_shard_number();
            if (!overlay) {
                d->depends(source ? source->get(sn) : nullptr);
                continue;
            }
            // an overlay's shards are all barch::shard, made by overlay_shard
            auto* sh = static_cast<barch::shard*>(d.get());
            if (source)
                sh->set_dependencies(source->shards[sn % source->shards.size()]);
            else
                sh->set_dependencies(nullptr);
        }
        if (old)
            old->release_rebalance();
    }

    bool key_space::fail_space_on_failed_load(const heap::vector<shard_ptr>& with, bool holding_lock,
                                              const std::function<bool(size_t)>& takes) {
        auto taken = [&](const shard_ptr& s) { return s && (!takes || takes(s->get_shard_number())); };
        if (std::none_of(with.begin(), with.end(),
                         [&](const shard_ptr& s) { return taken(s) && s->holds_failed_load(); }))
            return false;
        for (const auto& s : with) {
            if (taken(s) && !s->holds_failed_load())
                s->fail_load(holding_lock);
        }
        barch::err({"a shard failed to load, so every shard of the space is empty and"
                    " refuses saves until a LOAD works - TODO 904"});
        return true;
    }
    bool key_space::finish_load(const key_space_ptr& ks, bool holding_lock,
                                const std::function<bool(size_t)>& takes) {
        if (!ks)
            return false;
        const auto& with = ks->get_shards();
        const bool failed = fail_space_on_failed_load(with, holding_lock, takes);
        ks->refit_routes(with);
        if (holding_lock)
            dictionary::load_holding_lock(ks);
        else
            dictionary::load(ks);
        return !failed;
    }
    void key_space::refit_routes(const heap::vector<shard_ptr>& with) {
        if (!opt_range_sharded)
            return;
        // shared with a source, or a dependant shares this one's: those have keys laid
        // out by this table, and a rebuild could move a boundary under them - TODO 716
        const bool shared = rebalance_held() || (src && src->is_range_sharded());
        if (!shared) {
            if (rindex.rebuild(with))
                return;
            // shards loaded or retrieved out of range order: repartition as load does - TODO 1188
            const size_t moved = rindex.repartition(with);
            if (rindex.rebuild(with))
                barch::log({"repartitioned", name, "moving", moved, "keys"});
            else
                barch::err({"could not repartition key space", name,
                            "- range routing will not find every key"});
            return;
        }
        const size_t moved = rindex.fit(with, rindex.get());
        if (moved)
            barch::log({"moved", moved, "keys in", name, "to the boundaries it shares"});
    }
    bool key_space::in_transaction() const {
        for (const auto& t : shards)
            if (t && t->in_transaction())
                return true;
        return false;
    }
    key_space_ptr key_space::source() const {
        return this->src;
    }
} // barch