//
// One Raft group on this node: its store, its state manager and its NuRaft
// server - TODO 610.
//
#ifndef BARCH_CLUSTER_RAFT_GROUP_H
#define BARCH_CLUSTER_RAFT_GROUP_H

#include "group_store.h"
#include "nuraft.hxx"
#include "thread_safety.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

struct ssl_ctx_st;

namespace barch::cluster {
    /**
     * The TLS contexts a group's port uses with raft_tls - TODO 629: what NuRaft
     * would make from the same files, with every certificate's cached fields filled
     * in before a handshake can share them. Throw with the reason when a file won't
     * load. The caller owns the result (NuRaft's asio context takes it over).
     */
    ssl_ctx_st* tls_server_context(const std::string& cert, const std::string& key);
    ssl_ctx_st* tls_client_context(const std::string& ca);

    /*
     * A group listens on its own port, raft_port + its number, because NuRaft gives
     * each server its own listener. Its state is `<dir>/group_<n>.raft`.
     *
     * A node either starts a group (`bootstrap`): it's the only member and leads
     * at once. Or it waits to be added by the leader (`join`): it doesn't start an
     * election of its own, so it can't become the leader of a group of one that
     * nobody else is in. After the first start, the file says which it was.
     */
    class raft_group {
    public:
        /*
         * What a connection may have this node hold before it has shown the cluster's
         * signature - TODO 1156. A request up to the first is read as it comes. A
         * bigger one takes its size from the second, which every group in the process
         * shares, and is refused when that's used up. A member of this build signs a
         * ping first, so only one from an older build needs the second.
         */
        static constexpr int32_t stranger_request_bytes = 4096;
        static constexpr int64_t stranger_total_bytes = 64ll << 20;
        /*
         * And what an answer may carry. It's read before its signature is checked. A
         * member's own is under a hundred bytes: nothing barch does answers with data.
         */
        static constexpr int32_t answer_bytes = 1 << 20;

        struct options {
            uint32_t group{0};
            std::string dir{};
            std::string host{"127.0.0.1"};
            int base_port{0};               // raft_port; this group's is base_port + group
            int32_t server_id{0};           // only read on the first start
            bool join{false};               // only read on the first start
            int heartbeat_ms{100};
            int election_min_ms{400};
            int election_max_ms{800};
            int client_timeout_ms{3000};
            // a snapshot every this many entries; 0 is none - TODO 611
            int snapshot_distance{0};
            // entries kept behind a snapshot when the log is compacted
            int reserved_entries{0};
            // how long a leader waits on a member installing a snapshot
            int snapshot_timeout_ms{600000};
            // a leader answers reads only while a quorum accepted a request it
            // sent this recently; under the election timeout, so no other leader
            // can be elected while it still reads - TODO 613, 782
            int lease_ms{300};
            // a leader steps down when a quorum hasn't answered it for this long; 0
            // is twice election_max_ms. Not the lease: a follower answers only once
            // its log is synced, and a slow disk made a leader with the lease's 300ms
            // step down, cancel its writes and leave the group leaderless, where
            // reads waiting out the lease would have done - TODO 641
            int step_down_ms{0};
            // a group started by a split begins with all of these as voters,
            // rather than as a group of one - TODO 616. Only read on the first start
            std::vector<std::pair<int32_t, std::string>> initial_members{};
            // every message is signed with it, and one that isn't is refused; a
            // group doesn't start without it - TODO 620
            std::string secret{};
            // TLS on the group's port: the node's certificate chain and key, and
            // the CA a peer's chain has to lead to
            bool tls{false};
            std::string tls_cert{};
            std::string tls_key{};
            std::string tls_ca{};
        };

        /** what became of an append */
        enum class outcome {
            committed,  // a quorum has it, and it's been applied here
            refused,    // it never reached the log: not the leader, or shutting down
            unknown     // it reached the log, and leadership changed before it committed
        };

        struct member {
            int32_t id{0};
            std::string endpoint{};
            bool learner{false};
        };

        raft_group(options o, nuraft::ptr<nuraft::state_machine> sm);
        ~raft_group();

        raft_group(const raft_group&) = delete;
        raft_group& operator=(const raft_group&) = delete;

        /** false with `err` set when the group couldn't start */
        bool start(std::string& err);
        void stop();

        [[nodiscard]] bool running() const { return srv() != nullptr; }
        [[nodiscard]] bool is_leader() const;
        /** -1 when there isn't one this node knows of */
        [[nodiscard]] int32_t leader_id() const;
        [[nodiscard]] std::string leader_endpoint() const;
        [[nodiscard]] int32_t my_id() const { return self_id; }
        [[nodiscard]] std::string my_endpoint() const { return self_endpoint; }
        [[nodiscard]] uint64_t term() const;
        [[nodiscard]] uint64_t committed_index() const;
        /** the last index in this node's log; safe inside an event callback */
        [[nodiscard]] uint64_t last_index() const;
        [[nodiscard]] uint32_t number() const { return opt.group; }
        [[nodiscard]] std::vector<member> members() const;

        /**
         * Append one entry and wait for it to commit, for up to the client timeout.
         * `index` is where it landed when it reached the log.
         */
        outcome append(nuraft::ptr<nuraft::buffer> data, uint64_t& index, std::string& why);

        /**
         * The most appends that have waited on NuRaft at once in this group - TODO
         * 830. Each one that waits at shutdown can sit out the client timeout, and
         * the RESP thread under it with it. stop() logs it.
         */
        [[nodiscard]] uint64_t most_appends_waiting() const { return most_waiting.load(); }

        /**
         * Add a member, as the leader, and wait until it's in the configuration.
         * One change at a time: NuRaft refuses a second while one is under way.
         * With `wait_ms` 0 it only starts the change, for this and for promote()
         * and remove_member(): true means NuRaft took it, and members() shows
         * when it's done - TODO 794. With a wait, this and remove_member() try
         * again while another change is under way, and `wait_ms` covers that
         * too - TODO 797.
         */
        bool add_member(int32_t id, const std::string& endpoint, int wait_ms, std::string& err,
                        bool learner = false);
        /**
         * Make a learner a voter, as the leader - TODO 611. A member joins as a
         * learner so it doesn't count towards a quorum while it catches up.
         */
        bool promote(int32_t id, int wait_ms, std::string& err);
        /** the last log index a member is known to hold, as the leader sees it; 0 when not known */
        [[nodiscard]] uint64_t member_index(int32_t id) const;
        /** the data files' snapshot, and saving one - see group_store */
        void save_snapshot(nuraft::snapshot& s, const std::string* xstate = nullptr);
        /** the snapshot NuRaft installs next - see group_store::install_next */
        void install_next(nuraft::snapshot& s, const std::string& xstate);
        /** forget a snapshot install that didn't reach compact() - TODO 1167 */
        void clear_install();
        /**
         * Asked before a member takes a snapshot's last object: false turns it down,
         * and the leader sends the snapshot again from its first - TODO 1152. Set
         * before start().
         */
        void on_last_object(std::function<bool()> f) {
            barch::lock_guard l(hooks->m);
            hooks->last_object = std::move(f);
        }
        [[nodiscard]] nuraft::ptr<nuraft::snapshot> last_snapshot() const;
        /** the batches across groups the last snapshot kept - TODO 666 */
        [[nodiscard]] std::string xstate() const;
        /** the first index still in the log */
        [[nodiscard]] uint64_t start_index() const;
        /** the shards this group owns, kept in its file - TODO 616 */
        void save_range(uint64_t from, uint64_t to);
        /** see group_store::save_handoff - TODO 1149 */
        void save_handoff(uint64_t from, uint64_t to, const std::string& line);
        void clear_handoff();
        [[nodiscard]] std::string pending_handoff() const;
        bool range(uint64_t& from, uint64_t& to) const;
        /** its space and that space's shard count, kept in its file - TODO 791 */
        void save_space(const std::string& name, uint64_t shards);
        /** the voters, as the configuration has them now */
        [[nodiscard]] std::vector<int32_t> voters() const;
        /** take a member out, as the leader, and wait until it's gone from the configuration */
        bool remove_member(int32_t id, int wait_ms, std::string& err);
        /** hand leadership to another member, when this node has it */
        void yield_leadership();
        /**
         * hand leadership to that member, once it has caught up - TODO 612 - and
         * only while it's answering: false, and nothing done, for one that hasn't
         * answered within the lease (TODO 628)
         */
        bool hand_over(int32_t id);
        /** as the leader: that member answered within the lease - TODO 628 */
        [[nodiscard]] bool answering(int32_t id) const;
        /**
         * As the leader, don't let the log compact past what a member that's
         * answering still needs: one copying a snapshot needs the entries after it
         * once it's done - TODO 636. Up to 10 snapshots' worth of entries; a member
         * that hasn't answered for a second holds nothing. Not the leader: nothing held.
         * The cluster's tick calls it.
         */
        void hold_log();
        /** the leader is sending the snapshot at `index` - see group_store::hold_for_snapshot */
        void hold_for_snapshot(uint64_t index) {
            if (auto s = st()) s->hold_for_snapshot(index);
        }
        /**
         * as a follower: asks the leader to hand this node the group - TODO 1158.
         * False if there's no leader to ask. NuRaft has always answered it, so it
         * works on a leader of an older build
         */
        bool request_leadership();
        /** compactions that kept more than NuRaft asked for, since this start */
        [[nodiscard]] uint64_t log_holds() const {
            auto s = st();
            return s ? s->log_holds() : 0;
        }
        /** as the leader: some voter other than this node answered within the lease */
        [[nodiscard]] bool another_voter_answering() const;
        /**
         * Leads, and a quorum of voters (this one counted) took a request from it
         * in its term less than the lease ago - TODO 613, 782. An answer counts
         * from when its request was sent, not from when the answer came in. A
         * follower won't help elect anyone for an election timeout after it
         * answers, and it can't answer before the request was sent. Counting from
         * the answer let one that was slow to arrive, such as one that sat in the
         * socket while this process was stopped, stretch the lease past that.
         * What's remembered is the time the lease runs out, checked against the
         * clock on every call and worked out again at most every 50ms.
         */
        [[nodiscard]] bool lease_valid() const;
        /**
         * For a read that came in at `asked` and the lease didn't cover - TODO 785: wait,
         * until `until` at the latest, for a quorum of voters (this one counted) to take
         * a request from this leader, in its term, that went out after then. A node that
         * took one hadn't voted for anyone else by then, so nobody else can have been
         * elected before the read came in. That's the Raft dissertation's ReadIndex
         * (section 6.4). `index` is the commit index from when it was asked, which the
         * read has to see applied. False if it stopped leading or the time ran out.
         */
        bool confirm_leader(std::chrono::steady_clock::time_point asked,
                            std::chrono::steady_clock::time_point until, uint64_t& index) const;
        /** reads confirm_leader said yes and no to, since this start */
        [[nodiscard]] uint64_t reads_confirmed() const { return confirmed.load(); }
        [[nodiscard]] uint64_t reads_unconfirmed() const { return unconfirmed.load(); }
        /** how long a client request may wait on the group */
        [[nodiscard]] int client_timeout_ms() const { return opt.client_timeout_ms; }
        /** a follower that hears from a live leader */
        [[nodiscard]] bool leader_alive() const;
        /**
         * This node has applied everything its group had committed: as the leader,
         * its whole log; as a follower, what a live leader last said was committed.
         * False until a follower hears from one - TODO 792.
         */
        [[nodiscard]] bool caught_up() const;
        /** the log's appends and syncs since this start - TODO 630 */
        [[nodiscard]] group_store::sync_stats log_syncs() const {
            auto s = st();
            return s ? s->syncs() : group_store::sync_stats{};
        }
        /** messages refused for a signature that didn't match, or none - TODO 620 */
        [[nodiscard]] uint64_t refused_messages() const { return refused->load(); }
        /** times NuRaft said this node can't hear its leader (N22), or none - TODO 814 */
        [[nodiscard]] uint64_t isolated_count() const { return isolated->load(); }

        /** a hook for NuRaft's events, set before start */
        void on_event(std::function<void(nuraft::cb_func::Type, nuraft::cb_func::Param*)> f) {
            barch::lock_guard l(hooks->m);
            hooks->events = std::move(f);
        }

        /** the endpoint a group listens on, for a node at host:base_port */
        static std::string endpoint_for(const std::string& host, int base_port, uint32_t group);

    private:
        class state_mgr;

        // copies, taken under `ptrs`: stop() drops them while other threads ask
        // whether this node leads
        [[nodiscard]] nuraft::ptr<nuraft::raft_server> srv() const;
        [[nodiscard]] std::shared_ptr<group_store> st() const;

        options opt;
        nuraft::ptr<nuraft::state_machine> machine;
        mutable barch::mutex ptrs;
        std::shared_ptr<group_store> store BARCH_GUARDED_BY(ptrs);
        nuraft::ptr<state_mgr> smgr;                    // start and stop only
        nuraft::raft_launcher launcher;                 // start and stop only
        nuraft::ptr<nuraft::raft_server> server BARCH_GUARDED_BY(ptrs);
        // shared with NuRaft's callback so a thread outliving stop() never reads `this` - TODO 1166
        struct callback_hooks {
            barch::mutex m;
            std::function<void(nuraft::cb_func::Type, nuraft::cb_func::Param*)> events BARCH_GUARDED_BY(m);
            std::function<bool()> last_object BARCH_GUARDED_BY(m);
        };
        std::shared_ptr<callback_hooks> hooks = std::make_shared<callback_hooks>();
        int32_t self_id{-1};
        std::string self_endpoint{};
        mutable barch::mutex change;    // one membership change at a time
        mutable barch::mutex lease_lock;
        mutable std::chrono::steady_clock::time_point lease_checked BARCH_GUARDED_BY(lease_lock){};
        mutable std::chrono::steady_clock::time_point lease_until BARCH_GUARDED_BY(lease_lock){};
        mutable uint64_t lease_term BARCH_GUARDED_BY(lease_lock){0};
        mutable uint64_t lease_cfg_idx BARCH_GUARDED_BY(lease_lock){0};
        mutable std::atomic<uint64_t> confirmed{0};
        mutable std::atomic<uint64_t> unconfirmed{0};
        // when this node, as leader, last sent each peer a request that peer
        // accepted, and in which term - TODO 782. Kept by the callback NuRaft's
        // threads run, under its lock, so it's shared like the others below
        struct lease_marks {
            struct peer {
                uint64_t term{0};           // the request in flight's
                bool waiting{false};
                // before NuRaft starts on a request, so before it goes - TODO 785
                std::chrono::steady_clock::time_point asking{};
                std::chrono::steady_clock::time_point sent{};
                uint64_t acked_term{0};
                std::chrono::steady_clock::time_point acked{};  // that request's send time
            };
            barch::mutex m;
            std::condition_variable acks;   // told when a peer's acked moves - TODO 785
            std::map<int32_t, peer> peers BARCH_GUARDED_BY(m);
        };
        std::shared_ptr<lease_marks> marks = std::make_shared<lease_marks>();
        // shared with the callbacks NuRaft's threads run, which can outlive stop()
        std::shared_ptr<std::atomic<uint64_t>> refused = std::make_shared<std::atomic<uint64_t>>(0);
        std::shared_ptr<std::atomic<uint64_t>> isolated = std::make_shared<std::atomic<uint64_t>>(0);
        // set once stop() has waited for the calls below: from then on NuRaft is
        // handed no more requests - TODO 734
        std::shared_ptr<std::atomic<bool>> closing = std::make_shared<std::atomic<bool>>(false);
        // the NuRaft calls callers' threads are in, appends and membership changes.
        // stop() refuses new ones and waits for these before it shuts the server
        // down, which NuRaft doesn't do for them - TODO 787
        struct call;
        mutable barch::mutex calls_m;
        mutable std::condition_variable calls_done;
        mutable int calls BARCH_GUARDED_BY(calls_m){0};
        std::atomic<bool> refusing{false};          // set under calls_m
        std::atomic<uint64_t> appends_waiting{0};
        std::atomic<uint64_t> most_waiting{0};
        // who the store tells when more of the log is durable - TODO 625. Shared
        // with the store's sync thread, and emptied before the server stops
        struct durable_notice {
            barch::mutex m;
            std::weak_ptr<nuraft::raft_server> server BARCH_GUARDED_BY(m);
        };
        std::shared_ptr<durable_notice> notice = std::make_shared<durable_notice>();
    };
}

#endif //BARCH_CLUSTER_RAFT_GROUP_H
