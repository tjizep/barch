//
// Created by teejip on 10/21/25.
//

#ifndef BARCH_ABSTRACT_SHARD_H
#define BARCH_ABSTRACT_SHARD_H
#include "thread_safety.h"
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <string>
#include <utility>

//#include "key_space.h"
#include "art/art.h"
#include "art/key_options.h"
#include "merge_options.h"
#include "configuration.h"
#include "shared_mutex.h"
#include "rpc/abstract_session.h"
#include "shared_mutex.h"

#include "aof_log.h"
#include "crash_report.h"
#include "cluster_hooks.h"
#include "index_sink.h"
#include "source_chain.h"

namespace barch {

    class abstract_shard : public std::enable_shared_from_this<abstract_shard>{
    public:
        /**
         * The indexes over this shard's space, or null when it has none - TODO 422.
         * Told about every write and erase that takes effect, under this shard's
         * latch. It points at a queue the process keeps for its whole life
         * (perm_index.cpp), so storing and clearing it needs no ordering with anything.
         */
        std::atomic<index_sink*> index_to{nullptr};

        typedef std::shared_ptr<abstract_shard> shard_ptr;
        typedef abstract_shard* shard_ref;

        /*
         * The static bloom filter - TODO 581.
         *
         * It is asked with no lock held: sharded_store reads it before taking the shard's
         * latch, because a miss the filter rules out saves the latch. It is written under
         * the shard's write latch. So nothing here may be a plain read of something that
         * is being written, and a reader has to be able to tell when the filter cannot be
         * believed.
         *
         *  - The bits are atomic words, four million of them, 512 KiB when the filter is
         *    on. Adding a key only ever sets bits, so a reader that races an add is
         *    either told "maybe" or told about a key that is not in the tree yet.
         *  - `bloom_seq` says what a reader may believe. Odd means the filter is off, not
         *    built, or being rebuilt, and the answer for every key is "it may exist".
         *    Even means it covers every key in the shard. Each step changes it by one, so
         *    a reader that sees the same even number before and after looking at a bit
         *    knows nothing was rebuilt under it - the reading side of a seqlock.
         *  - The words are allocated the first time the filter is built and never moved
         *    or freed until the shard goes, because a reader may be inside them. That
         *    means turning the filter off keeps its 512 KiB per shard until restart.
         *
         * Turning it on at run time used to size the filter to zeros and fill it from the
         * leaves afterwards, and a reader in between was told a key that exists is not
         * there. It stays odd until the fill is done.
         */
        typedef heap::vector<std::atomic<uint64_t>> bloom_t;
        static constexpr size_t bloom_words = static_cast<size_t>(static_bloom_size) / 64;
        bloom_t bloom{};
        std::atomic<uint64_t> bloom_seq{1};

        static uint64_t bloom_bit_of(art::value_type key) {
            return ankerl::unordered_dense::detail::wyhash::hash(key.chars(), key.size) % static_bloom_size;
        }
        // under the shard's write latch, like every write to the filter
        void add_bloom(art::value_type key) {
            if (!has_static_bloom_filter() || bloom.size() != bloom_words) return;
            auto bit = bloom_bit_of(key);
            auto mask = uint64_t(1) << (bit & 63);
            auto& word = bloom[bit >> 6];
            if (!(word.load(std::memory_order_relaxed) & mask))
                word.fetch_or(mask, std::memory_order_relaxed);
        }
        // no lock needed. True means the key may exist, false that it certainly does not
        bool is_bloom(art::value_type key) const {
            auto before = bloom_seq.load(std::memory_order_acquire);
            if (before & 1) return true;
            auto bit = bloom_bit_of(key);
            bool in = bloom[bit >> 6].load(std::memory_order_relaxed) & (uint64_t(1) << (bit & 63));
            std::atomic_thread_fence(std::memory_order_acquire);
            return in || bloom_seq.load(std::memory_order_relaxed) != before;
        }
        /*
         * Make the filter match the setting, under the shard's write latch. Turning it on
         * clears the bits, and `complete` says whether the shard's keys are already all
         * in it - true for a shard with none, false when the caller is about to fill it
         * with load_bloom, which publishes it when it is done.
         */
        void create_bloom(bool enable, bool complete = true) {
            opt_static_bloom_filter.store(enable, std::memory_order_relaxed);
            auto seq = bloom_seq.load(std::memory_order_relaxed);
            if (!(seq & 1)) {
                bloom_seq.store(seq + 1, std::memory_order_relaxed);
                // readers see the odd number before they can see any of what follows
                std::atomic_thread_fence(std::memory_order_release);
            }
            if (!enable)
                return;
            if (bloom.size() != bloom_words) {
                bloom_t fresh(bloom_words);
                bloom.swap(fresh);
            }
            for (auto& word : bloom)
                word.store(0, std::memory_order_relaxed);
            if (complete)
                publish_bloom();
        }
        // the filter now covers every key in the shard
        void publish_bloom() {
            auto seq = bloom_seq.load(std::memory_order_relaxed);
            if (seq & 1)
                bloom_seq.store(seq + 1, std::memory_order_release);
        }
    private:
        std::atomic<bool> opt_static_bloom_filter{barch::get_static_bloom_filter()};
    public:
        bool has_static_bloom_filter() const {
            return opt_static_bloom_filter.load(std::memory_order_relaxed);
        }
        /*
         * Atomic for the same reason the evict flags are: KSPACE ORDERED and
         * KSPACE HYBRID write them from a session thread while maintenance is
         * reading them - get_size() picks the tree or the hash by
         * opt_ordered_keys on the maintenance thread. Relaxed: a pass either
         * sees the new setting or the next one does. See TODO 223.
         */
        std::atomic<bool> opt_ordered_keys{barch::get_ordered_keys()};
        // ART owns the leaves; the overflow hash is only an index of 32-bit
        // pointers. GET and in-place SET can use it. Anything that needs a
        // trace still walks the tree. Off unless ordered_keys is on.
        std::atomic<bool> opt_hybrid_keys{barch::get_hybrid_keys()};
        bool hybrid_active() const { return opt_ordered_keys && opt_hybrid_keys; }
        /*
         * Whether this space compresses cold keys. Mirrored from key_space,
         * which reads `<space>.compression` and defaults to the server setting.
         * Kept on the shard like opt_ordered_keys above, because the background
         * pass runs per shard and has no route back to the space. See TODO 300.
         */
        std::atomic<bool> opt_compression{barch::get_compression_enabled()};
        virtual void apply_hybrid_keys() = 0;
        /*
         * KSPACE EVICT writes these from a session thread while the maintenance
         * thread is reading them to decide whether to run an eviction pass, so
         * they are atomic - same reasoning as the shutdown flags in DONE 204.
         * Relaxed is enough: nothing is ordered against them, a pass either
         * sees the new setting or picks it up on the next tick. See TODO 214.
         */
        std::atomic<bool> opt_evict_all_keys_lru{barch::get_evict_allkeys_lru()};
        std::atomic<bool> opt_evict_all_keys_lfu{barch::get_evict_allkeys_lfu()};
        std::atomic<bool> opt_evict_all_keys_random{barch::get_evict_allkeys_random()};
        std::atomic<bool> opt_evict_volatile_keys_lru{barch::get_evict_volatile_lru()};
        std::atomic<bool> opt_evict_volatile_keys_lfu{barch::get_evict_volatile_lfu()};
        std::atomic<bool> opt_evict_volatile_keys_random{barch::get_evict_volatile_random()};
        std::atomic<bool> opt_evict_volatile_ttl{barch::get_evict_volatile_ttl()};
        /*
         * The two flags above are what the sweeps test. The leaf bit they sweep
         * is set from a second pair on the alloc pair, and nothing used to copy
         * one to the other, so the bit was never set and the clock in
         * run_sweep_lru_keys had nothing to clear - it evicted every leaf it
         * looked at. Call this after writing either flag. See TODO 305.
         */
        virtual void apply_lru_options() = 0;
        /*
         * Whether the interval save is the space's job rather than this shard's.
         * Set by key_space on every maintenance tick while its sharding is
         * stateful: a range-sharded space moves keys between shards, so one
         * shard saving on its own can leave a moved key in neither file. The
         * shard still says when it's due; the space saves all of them - TODO 462.
         */
        std::atomic<bool> opt_space_saves{false};
        /*
         * Writes that change more than one shard of the space at once - TODO 519.
         *
         * RENAME from one shard to another, a whole space region, anything under
         * lock_space_write. Each is atomic in memory because it holds every shard
         * it touches, but a shard that saves on its own can catch one side of it:
         * the source saved after the RENAME and the destination before it, and
         * the files hold the key under neither name.
         *
         * `writes` goes up while the write still holds those shards' latches.
         * `saved` is what it was at the last whole space save. A shard saving on
         * its own checks the two under its own latch, so a write that touches it
         * has either finished and shows, or hasn't started. When they differ it
         * doesn't save, and the space saves as a whole instead.
         */
        struct cross_shard_state {
            std::atomic<uint64_t> writes{0};
            std::atomic<uint64_t> saved{0};
            [[nodiscard]] bool unsaved() const {
                return writes.load(std::memory_order_relaxed)
                       != saved.load(std::memory_order_relaxed);
            }
        };
        // shared with the space and every other shard of it. Null for a shard
        // with no space around it (auth, the scratch space)
        std::shared_ptr<cross_shard_state> cross_shard{};
        /*
         * A change log this space isn't using - TODO 522. It asked for one and
         * the log didn't open, or it stopped asking while the file stayed where
         * its log goes. Its records are older than anything this run saves, so
         * once a save happens they'd be replayed over newer files the next time
         * the log is used. The first save moves the file aside before it writes
         * anything (shard::write_extra), and `path` is emptied. Shared by every
         * shard of the space; null when there's no such file.
         */
        struct orphan_log_state {
            barch::mutex mut;
            std::string path BARCH_GUARDED_BY(mut);
        };
        std::shared_ptr<orphan_log_state> orphan_log{};
        /** this shard has changed and its interval or modification count says save */
        [[nodiscard]] virtual bool save_due() const = 0;
        /** this shard's load failed, so it looks empty and saves nothing - TODO 903 */
        [[nodiscard]] virtual bool holds_failed_load() const { return false; }
        bool opt_drop_on_release = false;
        /*
         * Dropped by KSPACE DROP, and the opens of its name then - TODO 945. Set under
         * the space's lock, read by the last holder, so the release orders them.
         */
        bool dropped_by_name = false;
        uint64_t opens_at_drop = 0;
        bool saving = false;
        uint64_t lock_to_ms = 1*1000*60;

        void lock_shared() {
            if (!get_latch().try_lock_shared() &&
                !get_latch().try_lock_shared_for(std::chrono::milliseconds(lock_to_ms))) {
                // who has it - TODO 741
                barch::dump_threads("read lock wait time exceeded", &get_latch(),
                                    &barch::latch_t::held_by_this_thread);
                throw_exception<std::runtime_error>("read lock wait time exceeded");
            }
            /*
             * A client's read of a shard in a Raft group this node can't read -
             * TODO 615. Asked under the latch, which is what attach_raft changes
             * `raft` under. Nothing happens unless the command running on this
             * thread began its reads (cluster::begin_reads).
             */
            if (raft) {
                try {
                    cluster::check_read(raft, get_shard_number());
                } catch (...) {
                    get_latch().unlock_shared();
                    throw;
                }
            }
        }
        void lock_unique() {
            if (!get_latch().try_lock_for(std::chrono::milliseconds(lock_to_ms))) {
                barch::dump_threads("write lock wait time exceeded", &get_latch(),
                                    &barch::latch_t::held_by_this_thread);
                throw_exception<std::runtime_error>("write lock wait time exceeded");
            }
        }
        void unlock_shared() {
            get_latch().unlock_shared();
        }
        void unlock_unique() {
            get_latch().unlock();
        }
        abstract_shard() = default;

        virtual ~abstract_shard() = default;
        virtual bool remove_leaf_from_uset(art::value_type key) = 0;
        virtual barch::latch_t& get_latch() = 0;
        /**
         * The key space this shard belongs to, which is what a per space
         * dictionary is keyed on - TODO 300. Comes from the allocator that owns
         * the leaves, so it is the same string however it is reached.
         */
        /** the files under this shard's name, now - TODO 945 */
        virtual void delete_files() = 0;
        [[nodiscard]] virtual const std::string& space_name() const = 0;
        /*
         * How many shards the space this belongs to is cut into, and what the
         * file on disk said when it was loaded. 0 means unknown - a shard built
         * outside a key space, or a file written before this was recorded.
         *
         * A store loaded with a different count than it was saved with does not
         * fail, it half works: routing hashes modulo the current count, so keys
         * end up looked for in shards that never held them. See TODO 314.
         */
        /**
         * The change log of the key space this shard belongs to, or null when
         * that space keeps none - TODO 355.
         *
         * Mirrored from the space when its shards are built, the same way
         * `opt_compression` is: a shard has no route back to its space by
         * design (see the note on `space_name()`), and a lookup per write would
         * be a map and a lock on the hot path.
         *
         * One log per space, so every shard appends to the same file behind the
         * log's own mutex - see the note in aof_log.h about what that costs.
         */
        std::shared_ptr<aof::log> change_log{};
        /**
         * The space's Raft group, when it has one - TODO 610. Set the same way as
         * `change_log`, and for the same reason. A space with one has no change
         * log: the Raft log is its log.
         */
        cluster::binding_ptr raft{};
        /*
         * Single-key writes commit with the latch let go - TODO 632. Such a write
         * works out its record under the latch, takes it back out of the tree,
         * marks its key pending, lets the latch go, and appends; the group's commit
         * thread applies it, here as on every member. Any other write (a composite
         * command, a sweep) applies first and holds the latch through its commit, so
         * it must never hold the latch while a single-key write of this shard is
         * committing: its own commit would wait for that one's apply, which needs
         * the latch. storage_release lets the latch go again until none is, and new
         * single-key writes wait behind it meanwhile.
         */
        barch::mutex raft_gate;
        std::condition_variable raft_gate_cv;
        size_t raft_committing BARCH_GUARDED_BY(raft_gate){0};
        size_t raft_writers_waiting BARCH_GUARDED_BY(raft_gate){0};
        std::set<std::string> raft_pending BARCH_GUARDED_BY(raft_gate){};       // keys of single-key writes
        /** called by storage_release holding the latch; see above */
        void gate_writes_after_lock();
        /** a single-key write's key, before it takes the latch; and after it lets it go */
        void narrow_begin(const std::string& key);
        void narrow_end(const std::string& key);
        /**
         * A command from the log is committing in this shard's space - TODO 669. Its
         * run on the commit thread may need this shard's latch, so it counts as a
         * committing single-key write until it's done: taken under the latch, so a
         * write holding the latch through its own commit has either appended
         * already or will answer TRYAGAIN.
         */
        void command_begin();
        void command_end();
        /**
         * storage_release took this shard's write lock, and is about to let it go -
         * TODO 738. While a client command is open (cluster::command_writes), a
         * replicated shard keeps the writes made under the lock back and commits them
         * as one entry at the end. Neither throws; a refusal is the command's to
         * answer, through command_writes::error.
         */
        virtual void begin_write_hold() noexcept {}
        virtual void end_write_hold() noexcept {}
        /**
         * Every change log record for this shard up to here is in its files -
         * TODO 484. The log's mark, read at a save's freeze under this shard's
         * write latch: every append for this shard happens under the same
         * latch, so each one up to the mark is in what the save writes and each
         * one after it isn't. Set once the files are written, never before.
         * The space's maintenance thread checkpoints the lowest of these that
         * still holds anything back.
         */
        std::atomic<uint64_t> log_saved_through{0};
        /**
         * The change log mark the files of this shard's last good save hold, set
         * by every save, frozen or not - TODO 740. A save inside a transaction
         * writes the space as it was at BEGIN, so this is BEGIN's mark there, not
         * the mark when the save ran. A space save checkpoints no further than
         * the lowest of these, or its trim drops writes made between BEGIN and
         * the save, which are in no file yet.
         */
        mutable std::atomic<uint64_t> files_log_mark{0};
        std::atomic<uint64_t> space_shards{0};
        /**
         * aof::routing_hash or aof::routing_range: how the space routes keys, so a
         * record says what its shard number means - TODO 503. Set with
         * `space_shards`, before the shard takes a write.
         */
        std::atomic<uint8_t> space_routing{1};
        std::atomic<uint64_t> saved_space_shards{0};
        /**
         * `space_routing` as the file this shard loaded says it was, or 0 for a file
         * written before it was recorded - TODO 570. A load that would route
         * differently is refused, the way a different shard count is.
         */
        std::atomic<uint8_t> saved_space_routing{0};
        /*
         * What the shard file this shard last loaded says about the change log
         * - TODO 520. `file_log_id` is the id() of the log attached when it was
         * saved, 0 when there was none, and `file_log_mark` that log's mark() at
         * the moment the file's contents were taken: every record for this
         * shard up to it is in the file. `file_stamped` is false for a file from
         * before TODO 520, which says neither.
         */
        uint64_t file_log_id{0};
        uint64_t file_log_mark{0};
        bool file_stamped{false};
        virtual bool publish(std::string host, int port) = 0;
        virtual uint64_t get_tree_size() const = 0;
        // get_size() should be thread safe
        virtual uint64_t get_size() const = 0;
        virtual uint64_t get_hash_size() const = 0;
        /** a leaf with an expiry was made or loaded here since the last clear - TODO 1127 */
        [[nodiscard]] virtual bool may_hold_expiring() const = 0;
        virtual void maintenance() = 0;
        virtual void load_bloom() = 0;
        virtual uint64_t bytes_in_free_list() = 0;

        /**
         * register a pull source on this shard/tree
         * currently non-existing hosts will also be added (they can come online later)
         * but at a perf cost if keys are not found
         * keys can also be retrieved asynchronously becoming available later but at greater
         * throughput
         * @param host
         * @param port
         * @return true if host and port combo does not exist
         */
        virtual bool pull(std::string host, int port) = 0;

        virtual void run_defrag() = 0;

        virtual bool save(bool stats) = 0;
        /**
         * caller already holds this shard's lock, shared or better, maybe on
         * another thread. A save of a space frozen for stateful sharding runs
         * here: the latch prefers writers, so a worker asking for it again waits
         * behind any writer that's queued, and that writer waits on the freeze -
         * TODO 462.
         */
        virtual bool save_holding_lock(bool stats) = 0;

        /*
         * A save in three steps, so writers don't wait on the disk - TODO 465.
         *
         *   1. freeze, under this shard's write latch: the allocator state and the
         *      stats as they are, and a copy-on-write start on both arenas. From
         *      here on writes land in the CoW pages and the committed ones stay
         *      as they were.
         *   2. write_frozen writes the files from the frozen pages with no latch
         *      held, then
         *   3. takes the write latch just long enough to merge the CoW pages back.
         *
         * A space whose keys move between shards freezes all of them under one
         * space lock, so the files are one moment. Nothing else may begin a
         * transaction on the arenas while a freeze is up - it would drop the CoW
         * pages and every write since the freeze with them - so BEGIN and a
         * second save wait for it.
         */
        enum class save_freeze {
            frozen,     // step 1 done: call write_frozen
            busy,       // another save's freeze is still up: wait_for_frozen_save, then again
            direct      // inside a transaction: save the old way
        };
        /** step 1. The caller holds this shard's write latch */
        virtual save_freeze freeze_for_save_holding_lock(bool stats) = 0;
        /** steps 2 and 3. No latch held. false when the files weren't written */
        virtual bool write_frozen() = 0;
        /** a freeze is up. Read under this shard's latch to act on it */
        [[nodiscard]] virtual bool frozen_for_save() const = 0;
        /** a transaction is open. Read under this shard's latch */
        [[nodiscard]] virtual bool in_transaction() const = 0;

        /*
         * RETRIEVE - TODO 480. The sending side streams a frozen shard as its two
         * shard files; the receiving side writes them beside its own files, and
         * only once every shard has arrived installs them the way a save would
         * have, and loads them.
         *
         * Each file goes as chunks of [u32 length][bytes], ended by a zero length.
         * An empty shard sends two empty files, and installing that removes the
         * receiving shard's files.
         */
        /** steps 2 and 3 of a save, into `out` rather than the files. null only merges */
        virtual bool send_frozen(std::ostream* out) = 0;
        /** read one shard's two files from `in` into `<file>.retrieve` */
        virtual bool receive_files(std::istream& in, std::string& err) = 0;
        /**
         * Read past one shard's files in a RETRIEVE stream without keeping them - TODO
         * 690: a split space's group takes its own shards of the copy, and another
         * group may be copying the rest at the same time.
         */
        static bool skip_files(std::istream& in, std::string& err);
        /** make the received files this shard's files and load them. Write latch held */
        virtual bool install_received_holding_lock(std::string& err) = 0;
        /** forget what was received */
        virtual void drop_received() = 0;
        /** wait a while for the freeze to go. No latch held; callers check again */
        virtual void wait_for_frozen_save() = 0;
        /**
         * The snapshot beside a mapped arena - TODO 262. Default is "nothing to
         * write", so a shard kind that holds no arena is not made to care.
         */
        virtual bool save_snapshot() { return true; }

        virtual bool load(bool stats) = 0;
        /** caller already holds the shard write lock. LOAD takes the space. */
        virtual bool load_holding_lock() = 0;

        virtual bool reload() = 0;
        /** caller already holds the shard write lock. RELOAD takes the space. */
        virtual bool reload_holding_lock() = 0;
        /**
         * Empty, and refusing saves, because another shard of the space failed to
         * load - TODO 904. The files are left alone; a LOAD that works clears it.
         * With holding_lock the caller holds the shard write lock.
         */
        virtual void fail_load(bool holding_lock) { (void)holding_lock; }

        virtual void begin() = 0;
        /** begin, for a caller already holding this shard's write latch - TODO 416 */
        virtual void begin_holding_lock() = 0;

        virtual void commit() = 0;

        virtual void rollback() = 0;
        /** rollback, for a caller already holding this shard's write latch - TODO 543 */
        virtual void rollback_holding_lock() = 0;

        virtual void clear() = 0;
        /** clear() for a caller that already holds this shard's write latch - TODO 478 */
        virtual void clear_holding_lock() = 0;

        /**
         * Every page of the leaf arena, or of the node arena, one at a time on the
         * calling thread, as the page number and the page's bytes up to its write
         * position - TODO 416. Inside a transaction these are the pages as they
         * were at begin, however much has changed since. `f` runs with no latch
         * held and answers false to stop. False back means the walk was cut short:
         * `f` stopped it, or the transaction it started in ended under it, which
         * `err` says.
         */
        virtual bool each_page(bool nodes,
                               const std::function<bool(size_t page, const heap::buffer<uint8_t>& data)>& f,
                               std::string& err) = 0;

        /** where a page walk is: what each_page does, a page at a time, for a cursor */
        struct page_walk {
            bool nodes{false};
            bool in_tx{false};
            uint64_t generation{0};
            heap::vector<size_t> pages{};   // sorted
        };
        /** take the page list - the BEGIN-time one inside a transaction */
        virtual void start_page_walk(bool nodes, page_walk& w) = 0;
        /**
         * Copy one page of a walk. 1 is a page in `out`, 0 is nothing to hand over
         * (freed since, or empty), -1 is an error in `err` - the transaction the
         * walk started in has ended.
         */
        virtual int read_walk_page(const page_walk& w, size_t page, heap::buffer<uint8_t>& out,
                                   std::string& err) = 0;

        /** whether a transaction is open here, and which one - TODO 416 */
        virtual void tx_state(bool& in_tx, uint64_t& generation) = 0;
        /** the same, for a caller already holding this shard's latch */
        virtual void tx_state_holding_lock(bool& in_tx, uint64_t& generation) = 0;
        /**
         * The rest of a shard file, for a backup that has the pages from a walk -
         * TODO 416. `free_list_bytes` is one arena's allocator part: see
         * logical_allocator::write_free_list. `stats_bytes` is the shard's block that
         * follows the leaf arena's state in the file: counters, root, size, options.
         * Inside a transaction both are as they were at BEGIN. `in_tx` and
         * `generation` say which state they come from, the way tx_state does.
         */
        virtual void free_list_bytes(bool nodes, std::string& out, bool& in_tx, uint64_t& generation) = 0;
        virtual void stats_bytes(std::string& out, bool& in_tx, uint64_t& generation) = 0;

        /**
         * Streaming save and load - TODO 418. `stream_save` writes this shard to
         * `out` as it stood at BEGIN, so it needs a transaction open; the bytes
         * are copied under a read latch a page at a time and written with no latch
         * held, which is what lets `out` hand blocks to a script. `stream_load`
         * replaces the shard with a stream collected into memory, refused inside a
         * transaction and refused before anything is touched when the header or
         * trailer don't match. See shard.cpp for the format.
         */
        virtual bool stream_save(uint64_t shard_no, uint64_t shard_count, uint64_t generation,
                                 std::ostream& out, std::string& err) = 0;
        virtual bool stream_load(const char* data, size_t len, uint64_t shard_no,
                                 uint64_t shard_count, std::string& err) = 0;

        virtual bool insert(const art::key_options& options, art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) = 0;

        virtual bool hash_insert(const art::key_options &options, art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) = 0;
        virtual bool hash_erase(logical_address lad) = 0;
        virtual bool tree_insert(const art::key_options &options, art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) = 0;

        virtual bool opt_rpc_insert(const art::key_options& options, art::value_type unfiltered_key, art::value_type value, bool update, const art::NodeResult &fc) = 0;
        virtual bool opt_insert(const art::key_options& options, art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) = 0;

        virtual bool insert(art::value_type key, art::value_type value, bool update, const art::NodeResult &fc) = 0;
        virtual bool insert(art::value_type key, art::value_type value, bool update) = 0;
        virtual bool evict(art::value_type key) = 0;
        virtual bool evict(const art::leaf* l) = 0;
        virtual bool remove(art::value_type key, const art::NodeResult &fc) = 0;
        // does not replicate
        virtual bool tree_remove(art::value_type key, const art::NodeResult &fc) = 0;
        /** a tombstone for `key`, counted, as a delete over a source leaves one. Does not replicate */
        virtual void tree_insert_tomb(const art::key_options &options, art::value_type key) = 0;
        virtual bool remove(art::value_type key) = 0;
        /**
         * Where each merged key goes, when it isn't `to`: the shard the target space
         * routes it to, for a target that doesn't share this space's layout - TODO 718.
         * Empty for a merge shard N into shard N.
         */
        typedef std::function<shard_ptr(art::value_type)> merge_route;
        virtual void merge(const shard_ptr& to, merge_options options, const merge_route& route = {}) = 0;
        virtual void merge(merge_options options) = 0;
        /**
         * find a key. if the key does not exist pull sources will be queried for the key
         * if the key is no-were a null is returned
         * @param key any valid value
         * @return not null key if it exists (incl. pull sources)
         */
        virtual art::node_ptr search(art::value_type key) = 0;
        /**
         * search(key) for a key whose barch::key_hash is already taken - TODO 849.
         * Every shard ignores it now: the hash set takes its own seeded hash, not
         * the routing hash - TODO 912.
         */
        virtual art::node_ptr search(art::value_type key, uint64_t key_hash) {
            (void) key_hash;
            return search(key);
        }
        /**
         * starts the reads a later search(key) makes, so many keys' misses can
         * overlap. stage 0 asks for the hash slots, stage 1 for the leaves the
         * slots point to. a hint only: it changes nothing and may do nothing.
         * call it under the read lock, like search. TODO 827
         */
        virtual void prefetch_search(art::value_type key, unsigned stage) const = 0;
        /**
         * The raw_ calls hand out what is stored - TODO 1129. That includes tombs,
         * keys past their expiry and deleted leaves, and they never look at a
         * source. Merge, replication, export, defrag, the overlays and the
         * compressor need that. A reader uses search, read_live, live_keys or
         * the sharded_store walks instead. A grep for raw_ finds every caller
         * that can see a tomb.
         *
         * raw_leaf: this shard's own leaf for key, hash or tree.
         */
        virtual art::node_ptr raw_leaf(art::value_type key) = 0;
        /**
         * raw_leaves: each of this shard's own leaves, hash and tree, once, on the
         * calling thread. Tombs and overdue keys too; deleted leaves not. Never a
         * source's. Caller holds the read lock - TODO 1142.
         */
        virtual void raw_leaves(const std::function<void(const art::leaf&)>& cb) = 0;
        /**
         * Write `buf` at `offset` in the value for `key`. Caller holds the write lock.
         *
         * The value grows to at least offset+buf.size, with any gap zero-filled.
         * A missing key or a tomb becomes a new value. A compressed leaf is
         * decompressed, patched, and stored uncompressed — the same latency
         * trade APPEND and SETRANGE make, so a hot counter does not run the
         * dictionary on every write.
         *
         * When the existing uncompressed leaf is already large enough the write
         * is a memcpy into it and nothing is reallocated.
         *
         * false if the pair would not fit in a leaf.
         */
        virtual bool setBufferAt(art::value_type key, art::value_type buf, size_t offset = 0) = 0;
        /**
         * Pointer into the leaf's value from `offset` to the end.
         *
         * Caller holds at least a read lock; the pointer is only valid while
         * that lock is held. Missing, tomb, expired, compressed (the stored
         * bytes are not the logical value), or offset past the end: `{ {}, false }`.
         */
        virtual std::pair<art::value_type, bool> getBufferAt(art::value_type key, size_t offset = 0) = 0;
        enum class incr_result { ok, overflow, too_large };
        /**
         * Add `by` to the little-endian signed integer `width` bytes wide (4 or 8)
         * at `offset`, and put the answer in `out`. Caller holds the write lock, so
         * the read and the write can't be split by another writer.
         *
         * A missing key, a tomb, or a value that ends before `offset + width` is set
         * to `init`, with `by` not added (memcached's rule), and the write creates
         * or grows the key exactly like setBufferAt. A sum that doesn't fit in `width` bytes is refused and
         * nothing is written. See TODO 661.
         */
        virtual incr_result incrIntAt(art::value_type key, size_t offset, int width,
                                      int64_t by, int64_t init, int64_t& out) = 0;
        virtual bool is_present(art::value_type key) = 0;
        /** the first tree leaf at or past key; skips expired leaves only - see raw_leaf */
        virtual art::node_ptr raw_lower_bound(art::value_type key) = 0;
        virtual art::node_ptr raw_lower_bound(art::trace_list &trace, art::value_type key) = 0;

        /**
         * searces glob patterns on the underlying shards using a special thread pool for this long running task
         * does not need to be locked
         * searches both hash and tree data
         * @param spec for max count
         * @param pattern glob pattern
         * @param value for searching values instead of keys
         * @param cb callback when matching data is found
         */
        virtual void glob(const art::keys_spec &spec, art::value_type pattern, bool value, const std::function<bool(const art::leaf &)> &cb)  = 0;
        virtual shard_ptr sources() = 0;
        virtual void depends(const std::shared_ptr<abstract_shard> & source) = 0;
        virtual void release(const std::shared_ptr<abstract_shard> & source) = 0;
        /** the tree's first and last leaf and the last leaf made, as stored - see raw_leaf */
        virtual art::node_ptr raw_minimum() const = 0;
        virtual art::node_ptr raw_maximum() const = 0;
        virtual art::node_ptr raw_last_added() const = 0;
        virtual art::node_ptr make_leaf(art::value_type key, art::value_type v, art::key_options opts) = 0;
        virtual art::node_ptr make_leaf(art::value_type key, art::value_type v, art::leaf::ExpiryType ttl , bool is_volatile , bool is_compressed ) = 0;
        virtual art::node_ptr get_root() const = 0;
        virtual art::node_ptr first() const = 0 ; // can return nullptr
        virtual size_t page(size_t page, heap::vector<uint8_t>&) const = 0;
        virtual size_t next_page(size_t page ) const = 0;
        virtual int range(art::value_type key, art::value_type key_end, art::CallBack cb, void *data) = 0;
        virtual int range(art::value_type key, art::value_type key_end, art::LeafCallBack cb) = 0;
        virtual bool update(art::value_type key, const std::function<art::node_ptr(const art::node_ptr &leaf)> &updater) = 0;
        virtual void queue_consume() = 0;
        virtual alloc_pair& get_ap() = 0;
        virtual const alloc_pair& get_ap() const = 0;
        virtual size_t get_shard_number() const = 0;
        virtual size_t get_queue_size() const = 0;
        virtual size_t inc_queue_size() = 0;
        virtual size_t dec_queue_size() = 0;

        // blocking functions
        // this function MUST be pre-locked by the caller using this shards latch
        // add multiple rpc blocks (or callbacks) (called by session in asynch thread)
        virtual void add_rpc_blocks(const heap::vector<std::string>& keys, const abstract_session_ptr& ptr) = 0;
        // this function MUST be pre-locked by the caller using this shards latch
        // add a rpc block (called by session in asynch thread)
        virtual void add_rpc_block(const std::string& key, const abstract_session_ptr& ptr) = 0;
        // this function MUST be pre-locked by the caller using this shards latch
        // remove scheduled blocks on the key without scheduling calls (called by session in asynch thread)
        // blocks are only removed for this shard - the caller must maintain the associated
        // key space for this shard
        virtual void erase_rpc_blocks(const heap::vector<std::string>& keys, const abstract_session_ptr& ptr) = 0;
        // this function MUST be pre-locked by the caller using this shards latch
        // remove scheduled blocks on the key without scheduling calls (called by session in asynch thread)
        // blocks are only removed for this shard - the caller must maintain the associated
        // key space for this shard
        virtual void erase_rpc_block(const std::string& keys, const abstract_session_ptr& ptr) = 0;
        // this function MUST be pre-locked by the caller using this shards latch
        // schedule all asynch sessions that's blocking on this key on this shard to run once
        // so the blocks are also erased
        virtual void call_unblock(const std::string& key) = 0;
    };
    typedef abstract_shard::shard_ptr shard_ptr;
    typedef abstract_shard::shard_ref shard_ref;
    /**
     * Where a read found a value, so a later read can find it again without a seek -
     * TODO 969. It holds no pointer and no latch. The value is still there, unmoved,
     * while shard's latch epoch is the one recorded.
     */
    struct value_pin {
        shard_ptr shard{};
        uint64_t epoch{0};
        logical_address leaf{nullptr};
        void clear() noexcept { shard.reset(); }
    };
    /**
     * Where sharded_store::read_through records its pin on this thread, null when
     * nobody asked for one. It records one only for a plain value that sits in a
     * shard's own tree: no overlay, no saved snapshot, no compression, no expiry.
     */
    value_pin*& value_pin_sink() noexcept;
    /**
     * Whether a script's locked region on this thread already holds t - TODO 497.
     *
     * The two locks below ask this first, so every lock goes through it, not just
     * the call sites that remembered to. The shard latch isn't recursive for a
     * writer: a shared lock on a shard this thread holds for writing waits on its
     * own write until the lock timeout. Answers false straight away when no region
     * is open, which is every ordinary command. Defined beside shard_hold in
     * sharded_store.cpp.
     *
     * @return true when the region covers t and the acquire should be skipped.
     *         Throws cross_shard_lock when the region holds one shard of t's space
     *         and t is another, since waiting there can deadlock.
     */
    bool region_holds(const abstract_shard* t);
    /**
     * gets per module per node type statistics for all art_node* types
     * @return art_statistics
     */
    art_statistics get_statistics();

    /**
     * get statistics for each operation performed
     */
    art_ops_statistics get_ops_statistics();

    /**
     * get replication and network statistics
     */
    art_repl_statistics get_repl_statistics();


}


/*
 * Both locks below take the source chain shared and then the shard itself.
 * Either step can time out and throw from the constructor, and then the
 * destructor never runs, so whatever was taken has to be let go right there.
 * They used to keep the sources held for good, and every later writer to
 * those shards hung - TODO 453.
 */
struct storage_release {
    barch::shard_ptr t{};
    barch::shard_ptr sources_locked{};
    size_t sources_held = 0;
    bool lock = true;

    bool is_locked = false;

    storage_release() = delete;
    storage_release(const storage_release&) = delete;
    storage_release(storage_release&&) = default;
    // defaulted, it dropped a latch the target held without letting it go - TODO 887
    storage_release& operator=(storage_release&&) = delete;
    storage_release& operator=(const storage_release&) = delete;
    explicit storage_release(const barch::shard_ptr& t, bool lock = true) : t(t) , lock(lock){
        if (!lock) return;
        if (barch::region_holds(t.get())) {
            // the region holds it, and its sources, already - TODO 497
            this->lock = false;
            return;
        }
        sources_locked = t->sources();
        sources_held = barch::lock_source_chain(sources_locked); // lets go of its own on a throw
        statistics::read_locks_active += sources_held;
        try {
            t->lock_unique();
            /*
             * A read that takes the write latch is checked here, as lock_shared checks
             * the rest - TODO 796. In a split space a single-key read isn't checked up
             * front, so most hash, list and ordered-set reads were never checked, and
             * a node that didn't lead the key's group answered from its own copy.
             * Before the gate, so a read that's refused doesn't wait out commits first.
             */
            if (t->raft) {
                try {
                    barch::cluster::check_read(t->raft, t->get_shard_number());
                } catch (...) {
                    t->unlock_unique();
                    throw;
                }
            }
            // returns holding it, or throws not holding it - TODO 632
            t->gate_writes_after_lock();
        } catch (...) {
            barch::unlock_source_chain(sources_locked, sources_held);
            statistics::read_locks_active -= sources_held;
            throw;
        }
        is_locked = true;
        ++statistics::write_locks_active;
        if (t->raft)
            t->begin_write_hold();          // TODO 738
    }
    ~storage_release() {
        if (!t) return;
        if (!lock) return;
        if (is_locked) {
            // a command's held writes go in the log before anyone else can see them
            t->end_write_hold();
            t->unlock_unique();
            --statistics::write_locks_active;
        }
        barch::unlock_source_chain(sources_locked, sources_held);
        statistics::read_locks_active -= sources_held;
    }
};
typedef storage_release storage_write_lock;

template<typename ShardRef>
struct read_lock_t {
    ShardRef t{};
    barch::shard_ptr sources_locked{};
    size_t sources_held = 0;
    bool lock = true;
    bool is_locked = false;
    void clear() {
        t = nullptr;
        sources_locked = nullptr;
        sources_held = 0;
        is_locked = false;
    }
    read_lock_t() = default;
    read_lock_t(const read_lock_t&) = delete;
    read_lock_t(read_lock_t&& r)  noexcept {
        t = r.t;
        sources_locked = r.sources_locked;
        sources_held = r.sources_held;
        lock = r.lock;
        is_locked = r.is_locked;
        r.clear();
        r.lock = false;

    };
    read_lock_t& operator=(read_lock_t&& r)  noexcept {
        // a lock this one already held is let go first, or it stayed held - TODO 887
        if (this != &r) release();
        t = r.t;
        lock = r.lock;
        sources_locked = r.sources_locked;
        sources_held = r.sources_held;
        is_locked = r.is_locked;
        r.clear();
        r.lock = false;
        return *this;
    }
    read_lock_t& operator=(const read_lock_t&) = delete;

    explicit read_lock_t(const ShardRef& t, bool lock = true) : t(t), lock(lock) {
        if (!lock) return;
        if (!t) return;
        if (barch::region_holds(&*t)) {
            // the region holds it, and its sources, already - TODO 497
            this->lock = false;
            return;
        }
        sources_locked = t->sources();
        sources_held = barch::lock_source_chain(sources_locked); // lets go of its own on a throw
        // nearly always 0, and adding 0 is still a locked add - TODO 854
        if (sources_held) statistics::read_locks_active += sources_held;
        try {
            t->lock_shared();
        } catch (...) {
            barch::unlock_source_chain(sources_locked, sources_held);
            if (sources_held) statistics::read_locks_active -= sources_held;
            throw;
        }
        is_locked = true;
        ++statistics::read_locks_active;
    }

    void release() noexcept {
        if (!t || !lock) return;
        if (is_locked) {
            t->unlock_shared();
            --statistics::read_locks_active;
        }
        barch::unlock_source_chain(sources_locked, sources_held);
        if (sources_held) statistics::read_locks_active -= sources_held;
        clear();
    }
    ~read_lock_t() {
        release();
    }
};
typedef read_lock_t<barch::shard_ptr> read_lock;
typedef read_lock_t<barch::shard_ref> ref_read_lock;
/**
* evict a lru page
*/
uint64_t art_evict_lru(barch::shard_ptr t);
template<typename SFun>
size_t shard_thread_processor(size_t count, SFun && sfun ) {
    std::vector<std::thread> loaders;
    const size_t max_loader_threads = std::thread::hardware_concurrency()/2;
    for (size_t shard_num = 0; shard_num < count; ++shard_num) {
        loaders.emplace_back( std::thread([shard_num, sfun]() {
            sfun(shard_num);
        }));
        if (loaders.size() > max_loader_threads) {
            for (auto &t : loaders) {
                if (t.joinable()) t.join();
            }
            loaders.clear();
        }


    }
    for (auto &t : loaders) {
        if (t.joinable()) t.join();
    }
    return count;
}

namespace barch {
    /**
     * A transaction holds its wakes until it finishes.
     *
     * A blocked client must not see the inside of a MULTI. `MULTI; ZADD zset 0 foo;
     * DEL zset; EXEC` used to wake a waiter on the ZADD, which popped `foo` before the
     * DEL could remove it - so the DEL then answered 0 and the client was unblocked by a
     * member that, from outside, never existed. Redis signals the key during the
     * transaction and only acts on the signal once the whole thing is done, by which
     * time the key is gone and the client is still waiting.
     *
     * `defer_wakes` is that hold, as an RAII scope around the EXEC loop. Wakes raised
     * inside it are collected by shard and key, deduplicated, and sent when it ends.
     * It nests, so a transaction inside anything else that already defers is harmless.
     */
    bool wakes_deferred();
    void defer_wake(abstract_shard* shard, const std::string& key);
    struct defer_wakes {
        defer_wakes();
        ~defer_wakes();
        defer_wakes(const defer_wakes&) = delete;
        defer_wakes& operator=(const defer_wakes&) = delete;
    };
}

#endif //BARCH_ABSTRACT_SHARD_H