//
// One Raft group on this node - TODO 610.
//
#include "../antithesis_hooks.h"
#include "raft_group.h"
#include "raft_auth.h"

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include "lzr_log.h"
#include "test_jitter.h"
#include "test_point.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <set>
#include <thread>

namespace barch::cluster {
    namespace {
        // NuRaft's own log lines: its errors and warnings go to barch's log, the
        // rest only with BARCH_RAFT_LOG set
        class raft_logger : public nuraft::logger {
        public:
            explicit raft_logger(uint32_t g) : group(g), chatty(std::getenv("BARCH_RAFT_LOG") != nullptr) {}
            void put_details(int level, const char*, const char*, size_t, const std::string& msg) override {
                if (level <= 2)
                    barch::err({"raft group", (uint64_t) group, msg});
                else if (level == 3)
                    barch::warn({"raft group", (uint64_t) group, msg});
                else if (chatty && level <= 5)
                    barch::log({"raft group", (uint64_t) group, msg});
            }
            int get_level() override { return chatty ? 5 : 3; }
        private:
            uint32_t group;
            bool chatty;
        };

        bool wait_for(int ms, const std::function<bool()>& f) {
            const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
            while (std::chrono::steady_clock::now() < until) {
                if (f()) return true;
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            return f();
        }

        // NuRaft's refusals of a membership change while another is still going - TODO 797
        bool busy(nuraft::cmd_result_code c) {
            return c == nuraft::cmd_result_code::CONFIG_CHANGING || c == nuraft::cmd_result_code::SERVER_IS_JOINING
                   || c == nuraft::cmd_result_code::SERVER_IS_LEAVING;
        }

        int ms_left(std::chrono::steady_clock::time_point until) {
            const auto now = std::chrono::steady_clock::now();
            return now >= until ? 0 : (int) std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count();
        }
    }

    /*
     * NuRaft's state manager, over the group's one file. A node that has never
     * had a configuration offers one with only itself in it: the group of one a
     * bootstrap starts, or the placeholder a joining node waits behind until the
     * leader sends it the real one.
     */
    class raft_group::state_mgr : public nuraft::state_mgr {
    public:
        state_mgr(std::shared_ptr<group_store> s, int32_t id, std::string ep,
                  std::vector<std::pair<int32_t, std::string>> initial,
                  std::shared_ptr<std::atomic<uint64_t>> isolated)
            : store(std::move(s)), id(id), endpoint(std::move(ep)), initial(std::move(initial)),
              isolated(std::move(isolated)) {}

        nuraft::ptr<nuraft::cluster_config> load_config() override {
            if (auto c = store->load_config())
                return c;
            auto c = nuraft::cs_new<nuraft::cluster_config>();
            if (initial.empty()) {
                c->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(id, endpoint));
            } else {
                // a split's new group: every member starts with the same voters
                for (const auto& [mid, mep] : initial)
                    c->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(mid, mep));
            }
            return c;
        }
        void save_config(const nuraft::cluster_config& c) override { store->save_config(c); }
        void save_state(const nuraft::srv_state& s) override { store->save_state(s); }
        nuraft::ptr<nuraft::srv_state> read_state() override { return store->read_state(); }
        nuraft::ptr<nuraft::log_store> load_log_store() override { return store; }
        nuraft::int32 server_id() override { return id; }
        void system_exit(const int code) override {
            // TODO 814: a follower that keeps having its pre-votes turned down (it
            // isn't hearing the leader, the others are), or can't reach enough peers
            // to ask, gets this. Nothing's wrong with its log, and NuRaft carries on
            // after the call: it asks the leader to reconnect if it knows one, and
            // otherwise keeps trying. Aborting took every other group on the node
            // down with this one. Its counts are never reset while it stays a
            // follower, so this comes again on every later rejection: log the first
            // and then every hundredth
            if (code == nuraft::N22_unrecoverable_isolation) {
                const auto n = ++*isolated;
                if (n == 1 || n % 100 == 0)
                    barch::err({"raft group log", store->path(),
                                "isn't hearing its leader though the others are, so far", n});
                return;
            }
            barch::err({"raft stopped this process with code", (int64_t) code, "- its log", store->path(),
                        "can't be trusted"});
            BARCH_UNREACHABLE("raft stopped the process", {{"code", (int64_t) code}, {"log", store->path()}});
            std::abort();
        }

    private:
        std::shared_ptr<group_store> store;
        int32_t id;
        std::string endpoint;
        std::vector<std::pair<int32_t, std::string>> initial;
        std::shared_ptr<std::atomic<uint64_t>> isolated;
    };

    /*
     * The TLS contexts NuRaft would make from raft_tls's files, made here - TODO 629 -
     * so their certificates can be warmed before any handshake uses them. OpenSSL 3
     * fills in a certificate's cached fields the first time it's checked, under a
     * lock of its own, and another thread checking it at the same moment reads them
     * after a flag TSan can't see. Two handshakes verifying against the same CA did
     * just that: harmless by OpenSSL's design, but a report in every few TSan runs.
     * Filling the cache here, before the context is shared, leaves nothing to fill.
     */
    static void warm(X509* x) {
        if (x) X509_check_purpose(x, -1, 0);
    }

    static std::string ssl_error(const std::string& what) {
        char buf[256] = {0};
        ERR_error_string_n(ERR_get_error(), buf, sizeof(buf));
        return what + ": " + buf;
    }

    SSL_CTX* tls_server_context(const std::string& cert, const std::string& key) {
        SSL_CTX* ctx = SSL_CTX_new(TLS_server_method());
        if (!ctx) throw std::runtime_error(ssl_error("could not make a TLS context"));
        SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
        if (SSL_CTX_use_certificate_chain_file(ctx, cert.c_str()) != 1) {
            SSL_CTX_free(ctx);
            throw std::runtime_error(ssl_error("could not load " + cert));
        }
        if (SSL_CTX_use_PrivateKey_file(ctx, key.c_str(), SSL_FILETYPE_PEM) != 1) {
            SSL_CTX_free(ctx);
            throw std::runtime_error(ssl_error("could not load " + key));
        }
        warm(SSL_CTX_get0_certificate(ctx));
        STACK_OF(X509)* chain = nullptr;
        if (SSL_CTX_get0_chain_certs(ctx, &chain) == 1 && chain)
            for (int i = 0; i < sk_X509_num(chain); ++i) warm(sk_X509_value(chain, i));
        return ctx;
    }

    SSL_CTX* tls_client_context(const std::string& ca) {
        SSL_CTX* ctx = SSL_CTX_new(TLS_client_method());
        if (!ctx) throw std::runtime_error(ssl_error("could not make a TLS context"));
        SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
        if (SSL_CTX_load_verify_locations(ctx, ca.c_str(), nullptr) != 1) {
            SSL_CTX_free(ctx);
            throw std::runtime_error(ssl_error("could not load " + ca));
        }
        // every certificate a peer's chain is checked against
        if (auto* objs = X509_STORE_get0_objects(SSL_CTX_get_cert_store(ctx)))
            for (int i = 0; i < sk_X509_OBJECT_num(objs); ++i)
                warm(X509_OBJECT_get0_X509(sk_X509_OBJECT_value(objs, i)));
        return ctx;
    }

    /*
     * Every request and response carries its signature in NuRaft's metadata, and
     * one without the right signature closes the connection - TODO 620. See
     * raft_auth.h for what's signed.
     */
    static void sign_messages(nuraft::asio_service::options& o, const std::string& secret, uint32_t group,
                       const std::shared_ptr<std::atomic<uint64_t>>& refused) {
        auto refuse = [group, refused](const char* what) {
            // the first, then every thousandth: someone hammering the port
            // shouldn't fill the log
            const auto n = ++*refused;
            if (n == 1 || n % 1000 == 0)
                barch::err({"raft group", (uint64_t) group, "refused", what,
                            "without the cluster's signature, so far", n});
            return false;
        };
        auto refuse_endian = [group, refused](const char* what, uint8_t peer_endian) {
            const auto n = ++*refused;
            if (n == 1 || n % 1000 == 0)
                barch::err({"raft group", (uint64_t) group, "refused", what,
                            "- endianness mismatch: peer is", barch::endian_name(peer_endian),
                            "this node is", barch::endian_name(barch::wire_endian_byte()),
                            "so far", n});
            return false;
        };
        o.write_req_meta_ = [secret, group](const nuraft::asio_service_meta_cb_params& p) {
            try {
                return p.req_ ? sign_request(secret, *p.req_, group) : std::string{};
            } catch (const std::exception&) {
                return std::string{};
            }
        };
        o.read_req_meta_ = [secret, group, refuse, refuse_endian](const nuraft::asio_service_meta_cb_params& p, const std::string& got) {
            try {
                if (!got.empty()) {
                    const uint8_t peer_endian = (uint8_t) got[0];
                    if (barch::is_valid_endian_byte(peer_endian) && peer_endian != barch::wire_endian_byte())
                        return refuse_endian("a request", peer_endian);
                }
                if (p.req_ && same_signature(got, sign_request(secret, *p.req_, group)))
                    return true;
            } catch (const std::exception&) {}
            return refuse("a request");
        };
        o.write_resp_meta_ = [secret, group](const nuraft::asio_service_meta_cb_params& p) {
            try {
                return p.req_ && p.resp_ ? sign_response(secret, *p.req_, *p.resp_, group) : std::string{};
            } catch (const std::exception&) {
                return std::string{};
            }
        };
        o.read_resp_meta_ = [secret, group, refuse, refuse_endian](const nuraft::asio_service_meta_cb_params& p, const std::string& got) {
            try {
                if (!got.empty()) {
                    const uint8_t peer_endian = (uint8_t) got[0];
                    if (barch::is_valid_endian_byte(peer_endian) && peer_endian != barch::wire_endian_byte())
                        return refuse_endian("a response", peer_endian);
                }
                if (p.req_ && p.resp_ && same_signature(got, sign_response(secret, *p.req_, *p.resp_, group)))
                    return true;
            } catch (const std::exception&) {}
            return refuse("a response");
        };
        /*
         * Bytes count before the signature does: a request is read whole before it can
         * be checked, and says how long it is itself - TODO 1156. The limits are in
         * raft_group.h. The counter is the process's, whatever its number of groups.
         */
        static const auto held = std::make_shared<std::atomic<int64_t>>(0);
        o.unproven_req_limit_ = raft_group::stranger_request_bytes;
        o.unproven_req_budget_ = raft_group::stranger_total_bytes;
        o.unproven_req_held_ = held;
        o.unproven_req_refused_ = [refuse](int32_t) { refuse("a big request"); };
        o.max_resp_data_size_ = raft_group::answer_bytes;
        // an empty signature is a wrong one
        o.invoke_req_cb_on_empty_meta_ = true;
        o.invoke_resp_cb_on_empty_meta_ = true;
    }

    std::string raft_group::endpoint_for(const std::string& host, int base_port, uint32_t group) {
        return host + ":" + std::to_string(base_port + (int) group);
    }

    raft_group::raft_group(options o, nuraft::ptr<nuraft::state_machine> sm)
        : opt(std::move(o)), machine(std::move(sm)) {}

    raft_group::~raft_group() {
        stop();
    }

    nuraft::ptr<nuraft::raft_server> raft_group::srv() const {
        barch::lock_guard l(ptrs);
        return server;
    }

    /*
     * The server, for a call that's counted until it's done - TODO 787. Empty once
     * stop() has begun, as well as when the group isn't running.
     */
    struct raft_group::call {
        const raft_group& g;
        nuraft::ptr<nuraft::raft_server> s;

        explicit call(const raft_group& group) : g(group) {
            barch::lock_guard l(g.calls_m);
            if (g.refusing.load())
                return;
            s = g.srv();
            if (s)
                ++g.calls;
        }

        ~call() {
            if (!s)
                return;
            s.reset();
            barch::lock_guard l(g.calls_m);
            if (--g.calls == 0)
                g.calls_done.notify_all();
        }

        call(const call&) = delete;
        call& operator=(const call&) = delete;
    };

    std::shared_ptr<group_store> raft_group::st() const {
        barch::lock_guard l(ptrs);
        return store;
    }

    uint64_t raft_group::last_index() const {
        auto s = st();
        return s ? s->next_slot() - 1 : 0;
    }

    bool raft_group::start(std::string& err) {
        if (srv())
            return true;
        if (opt.secret.empty()) {
            err = "raft group " + std::to_string(opt.group) + " needs cluster_secret set";
            return false;
        }
        std::shared_ptr<group_store> store;
        try {
            std::filesystem::create_directories(opt.dir);
            const auto file = (std::filesystem::path(opt.dir) / ("group_" + std::to_string(opt.group) + ".raft")).string();
            store = std::make_shared<group_store>(file);
            // test knob, TODO 641: a slow disk under this group's log (every group's,
            // without BARCH_TEST_LOG_SYNC_DELAY_GROUP)
            if (const char* v = std::getenv("BARCH_TEST_LOG_SYNC_DELAY_MS")) {
                const char* g = std::getenv("BARCH_TEST_LOG_SYNC_DELAY_GROUP");
                if (!g || std::atol(g) == (long) opt.group)
                    store->slow_syncs(std::atol(v));
            }
            // and TODO 813: syncs that wait while a file exists
            if (const char* f = std::getenv("BARCH_TEST_LOG_SYNC_HOLD_FILE")) {
                const char* g = std::getenv("BARCH_TEST_LOG_SYNC_HOLD_GROUP");
                if (*f && (!g || std::atol(g) == (long) opt.group))
                    store->hold_syncs(f);
            }
        } catch (const std::exception& e) {
            err = e.what();
            return false;
        }
        {
            barch::lock_guard l(ptrs);
            this->store = store;
        }
        // the group's file is there, and says nothing yet if it's new - TODO 1152
        barch::test::point("group_file_opened", opt.group);
        const bool fresh = !store->load_config();
        if (!store->self(self_id, self_endpoint)) {
            self_id = opt.server_id;
            self_endpoint = endpoint_for(opt.host, opt.base_port, opt.group);
            store->save_self(self_id, self_endpoint);
        }
        smgr = nuraft::cs_new<state_mgr>(store, self_id, self_endpoint,
                                         fresh ? opt.initial_members : std::vector<std::pair<int32_t, std::string>>{},
                                         isolated);

        /*
         * Who's in a new group goes in its file before it starts - TODO 1152. NuRaft
         * saves it only once an entry with it commits, and a node killed before that
         * came back to a file with no members in it, and started a group of one. One
         * waiting to be added has no members to write yet.
         */
        if (fresh && !opt.join)
            store->save_config(*smgr->load_config());

        nuraft::raft_params params;
        params.heart_beat_interval_ = opt.heartbeat_ms;
        params.election_timeout_lower_bound_ = opt.election_min_ms;
        params.election_timeout_upper_bound_ = opt.election_max_ms;
        params.client_req_timeout_ = opt.client_timeout_ms;
        params.return_method_ = nuraft::raft_params::blocking;
        params.auto_forwarding_ = false;
        params.snapshot_distance_ = opt.snapshot_distance;
        params.reserved_log_items_ = opt.reserved_entries;
        params.snapshot_sync_ctx_timeout_ = opt.snapshot_timeout_ms;
        params.leadership_expiry_ = opt.step_down_ms > 0 ? opt.step_down_ms : 2 * opt.election_max_ms;
        // test knob, TODO 815: the step-down time, -1 for never. A leader that never
        // steps down by its own clock only finds out it lost from a newer term, so a
        // test that pauses it doesn't depend on how long the pause took
        if (const char* v = std::getenv("BARCH_TEST_STEP_DOWN_MS")) {
            const char* g = std::getenv("BARCH_TEST_STEP_DOWN_GROUP");
            if (*v && (!g || std::atol(g) == (long) opt.group))
                params.leadership_expiry_ = (int32_t) std::atol(v);
        }
        /*
         * The leader's log is synced in the background, alongside replication -
         * TODO 625. Without it every client write was its own append and its own
         * sync, one after another, so writes topped out at one per fdatasync
         * however many clients there were. A leader still only commits on a
         * quorum of durable copies: its own once its sync is done, its followers'
         * before that. Followers still answer only once their copy is synced.
         */
        params.parallel_log_appending_ = true;
        store->sync_in_background([n = notice] {
            std::shared_ptr<nuraft::raft_server> s;
            {
                barch::lock_guard l(n->m);
                s = n->server.lock();
            }
            if (s) s->notify_log_append_completion(true);
        });

        nuraft::asio_service::options asio_opt;
        asio_opt.thread_pool_size_ = 2;
        sign_messages(asio_opt, opt.secret, opt.group, refused);
        if (opt.tls) {
            asio_opt.enable_ssl_ = true;
            const std::string ca = opt.tls_ca.empty() ? opt.tls_cert : opt.tls_ca;
            asio_opt.ssl_context_provider_server_ = [cert = opt.tls_cert, key = opt.tls_key] {
                return tls_server_context(cert, key);
            };
            asio_opt.ssl_context_provider_client_ = [ca] { return tls_client_context(ca); };
        }

        nuraft::raft_server::init_options init;
        // a node waiting to be added must not elect itself leader of a group of one
        init.skip_initial_election_timeout_ = fresh && opt.join;
        closing->store(false);
        {
            barch::lock_guard l(calls_m);
            refusing.store(false);
        }
        /*
         * Test knob, TODO 782: while this file exists the group is deaf. It drops
         * every request it's sent and sends none itself, but still reads the
         * answers to the ones already out. A leader that's deaf doesn't hear the
         * group elect another, so it goes on thinking it leads.
         */
        std::string deaf;
        if (const char* f = std::getenv("BARCH_TEST_DEAF_FILE")) {
            const char* g = std::getenv("BARCH_TEST_DEAF_GROUP");
            if (!g || std::atol(g) == (long) opt.group)
                deaf = f;
        }
        /*
         * Test knob, TODO 1066: while this file exists the group is mute. It sends no
         * appends and no heartbeats, but hears everything and takes its own clients'
         * appends. A muted leader's new entry never leaves it, so the others elect a
         * leader without it, and its commit comes back unknown.
         */
        std::string mute;
        if (const char* f = std::getenv("BARCH_TEST_MUTE_FILE")) {
            const char* g = std::getenv("BARCH_TEST_MUTE_GROUP");
            if (!g || std::atol(g) == (long) opt.group)
                mute = f;
        }
        init.raft_callback_ = [hooks = hooks, closing = closing, marks = marks, deaf, mute](nuraft::cb_func::Type t,
                                                                                             nuraft::cb_func::Param* p) {
            if (t == nuraft::cb_func::ProcessReq || t == nuraft::cb_func::RequestAppendEntries)
                barch::test::jitter("raft_msg"); // TODO 805
            if (!deaf.empty() && (t == nuraft::cb_func::ProcessReq || t == nuraft::cb_func::RequestAppendEntries)) {
                std::error_code ec;
                if (std::filesystem::exists(deaf, ec))
                    return nuraft::cb_func::ReturnCode::ReturnNull;
            }
            if (!mute.empty() && t == nuraft::cb_func::RequestAppendEntries) {
                std::error_code ec;
                if (std::filesystem::exists(mute, ec))
                    return nuraft::cb_func::ReturnCode::ReturnNull;
            }
            /*
             * Stopping: drop what the leader sends - TODO 734. NuRaft's shutdown takes
             * the server's lock before it marks itself stopping, and a follower's
             * append holds that lock through its log sync. The lock isn't fair, so
             * with a slow disk the leader's next append could keep getting it first:
             * four syncs in a row, 5.3s to stop, on CI under TSan. ProcessReq comes
             * before NuRaft takes the lock, so a request dropped here never waits on
             * it. The leader just sees no answer from a node that's going anyway.
             */
            if (t == nuraft::cb_func::ProcessReq && closing->load())
                return nuraft::cb_func::ReturnCode::ReturnNull;
            /*
             * A leader goes on from the object it had got to, so a member that
             * restarted since can be sent the last one with nothing copied - TODO
             * 1152. NuRaft compacts the log and applies whatever this accepts.
             */
            if (t == nuraft::cb_func::SaveSnapshot && p && p->ctx
                && static_cast<nuraft::snapshot_sync_req*>(p->ctx)->is_done()) {
                std::function<bool()> check_last;
                {
                    barch::lock_guard l(hooks->m);
                    check_last = hooks->last_object;
                }
                if (check_last && !check_last())
                    return nuraft::cb_func::ReturnCode::ReturnNull;
            }
            /*
             * The lease's marks - TODO 782. NuRaft keeps one request in flight to
             * each peer, so an answer is to the last one sent. When a request goes
             * out while an earlier one never got its answer, the earlier send time
             * is kept: an answer then counts from the oldest request it could be
             * for, which only makes the lease shorter. Snapshot requests aren't
             * counted; their answers don't come through here.
             *
             * The send time is taken as NuRaft starts on the request, not when it
             * says it sent it - TODO 785. It says so after the write has begun, so
             * an answer could already be on its way, and a read index needs a time
             * before the follower could have seen it. Both run under NuRaft's lock,
             * in the one call, so the start belongs to the request that's sent.
             */
            if (t == nuraft::cb_func::RequestAppendEntries && p) {
                barch::lock_guard l(marks->m);
                marks->peers[p->peerId].asking = std::chrono::steady_clock::now();
            } else if (t == nuraft::cb_func::SentAppendEntriesReq && p && p->ctx) {
                const auto* req = static_cast<const nuraft::req_msg*>(p->ctx);
                barch::lock_guard l(marks->m);
                auto& m = marks->peers[p->peerId];
                if (req->get_type() != nuraft::msg_type::append_entries_request)
                    m.waiting = false;
                else if (!m.waiting || m.term != req->get_term()) {
                    m.waiting = true;
                    m.term = req->get_term();
                    m.sent = m.asking;
                }
            } else if (t == nuraft::cb_func::ReceivedAppendEntriesResp && p && p->ctx) {
                const auto* resp = static_cast<const nuraft::resp_msg*>(p->ctx);
                barch::lock_guard l(marks->m);
                auto& m = marks->peers[p->peerId];
                if (m.waiting && resp->get_accepted() && resp->get_term() == m.term) {
                    m.acked = m.sent;
                    m.acked_term = m.term;
                    marks->acks.notify_all();
                }
                m.waiting = false;
            }
            std::function<void(nuraft::cb_func::Type, nuraft::cb_func::Param*)> on_ev;
            {
                barch::lock_guard l(hooks->m);
                on_ev = hooks->events;
            }
            if (on_ev) on_ev(t, p);
            return nuraft::cb_func::ReturnCode::Ok;
        };

        const int port = opt.base_port + (int) opt.group;
        auto cleanup_failed = [&] {
            {
                barch::lock_guard l(notice->m);
                notice->server.reset();
            }
            smgr.reset();
            barch::lock_guard l(ptrs);
            this->store.reset();
        };
        nuraft::ptr<nuraft::raft_server> server;
        try {
            server = launcher.init(machine, smgr, nuraft::cs_new<raft_logger>(opt.group), port, asio_opt, params, init);
        } catch (const std::exception& e) {
            // a certificate or key that won't load, mostly
            cleanup_failed();
            err = "could not start raft group " + std::to_string(opt.group) + ": " + e.what();
            return false;
        }
        if (!server) {
            cleanup_failed();
            err = "could not start raft group " + std::to_string(opt.group) + " on port " + std::to_string(port);
            return false;
        }
        {
            barch::lock_guard l(ptrs);
            this->server = server;
        }
        {
            barch::lock_guard l(notice->m);
            notice->server = server;
        }
        // anything the store synced before the server could be told
        server->notify_log_append_completion(true);
        // only a group of one can be ready on its own. A node waiting to be added,
        // or one of several coming back, is initialised once a leader reaches it,
        // and that needs a quorum of them up - which may be after this returns
        const auto config = smgr->load_config();
        const bool alone = !(fresh && opt.join) && config && config->get_servers().size() <= 1;
        if (alone && !wait_for(5000, [&] { return server->is_initialized(); })) {
            err = "raft group " + std::to_string(opt.group) + " did not initialise";
            stop();
            return false;
        }
        barch::log({"raft group", (uint64_t) opt.group, "started as server", (int64_t) self_id, "on",
                    self_endpoint, fresh ? (opt.join ? "waiting to be added" : "as a new group") : "from its log"});
        return true;
    }

    void raft_group::stop() {
        /*
         * Calls already in NuRaft finish before it shuts down - TODO 787. Shutdown
         * didn't wait for them, so a function sync append ran beside it: the append
         * became a follower under NuRaft's client lock while shutdown read the same
         * state without it, and TSan caught the two. An append ends within the
         * client timeout on its own, and stop_server() then cancels any still
         * waiting on a commit. Call it again until they're out, since one can go in
         * after a cancel. Past that bound the group stops anyway, as it did before.
         */
        {
            barch::lock_guard l(calls_m);
            refusing.store(true);
        }
        {
            barch::lock_guard m(marks->m);
            marks->acks.notify_all();
        }
        // for TestClusterSlowHeartbeat - TODO 830
        if (srv())
            barch::log({"raft group", (uint64_t) opt.group, "most appends waiting at once",
                        most_waiting.load()});
        if (auto in = srv()) {
            barch::unique_lock l(calls_m);
            // the waits spelled out: the analysis can't see into a predicate
            const auto timeout = std::chrono::steady_clock::now() + std::chrono::milliseconds(opt.client_timeout_ms);
            while (calls > 0 && calls_done.wait_until(l.std_lock(), timeout) == std::cv_status::no_timeout) {}
            if (calls > 0) {
                const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(1);
                while (calls > 0 && std::chrono::steady_clock::now() < until) {
                    l.unlock();
                    in->stop_server();
                    l.lock();
                    if (calls > 0)
                        calls_done.wait_for(l.std_lock(), std::chrono::milliseconds(10));
                }
                if (calls > 0)
                    barch::err({"raft group", (uint64_t) opt.group, "stopping with", (int64_t) calls,
                                "calls still in NuRaft"});
            }
        }
        nuraft::ptr<nuraft::raft_server> s;
        {
            barch::lock_guard l(ptrs);
            s = std::move(server);
            server.reset();
        }
        if (s) {
            closing->store(true);
            {
                barch::lock_guard l(notice->m);
                notice->server.reset();
            }
            launcher.shutdown(5);
        }
        {
            barch::lock_guard l(hooks->m);
            hooks->events = {};
            hooks->last_object = {};
        }
        smgr.reset();
        barch::lock_guard l(ptrs);
        store.reset();
    }

    bool raft_group::is_leader() const {
        auto s = srv();
        return s && s->is_leader();
    }

    int32_t raft_group::leader_id() const {
        auto s = srv();
        return s ? s->get_leader() : -1;
    }

    std::string raft_group::leader_endpoint() const {
        auto s = srv();
        if (!s) return {};
        const auto id = s->get_leader();
        if (id < 0) return {};
        auto c = s->get_srv_config(id);
        return c ? c->get_endpoint() : std::string{};
    }

    uint64_t raft_group::term() const {
        auto s = srv();
        return s ? s->get_term() : 0;
    }

    uint64_t raft_group::committed_index() const {
        auto s = srv();
        return s ? s->get_committed_log_idx() : 0;
    }

    std::vector<raft_group::member> raft_group::members() const {
        std::vector<member> out;
        auto s = srv();
        if (!s) return out;
        std::vector<nuraft::ptr<nuraft::srv_config>> all;
        s->get_srv_config_all(all);
        for (const auto& c : all)
            out.push_back({c->get_id(), c->get_endpoint(), c->is_learner()});
        return out;
    }

    raft_group::outcome raft_group::append(nuraft::ptr<nuraft::buffer> data, uint64_t& index, std::string& why) {
        index = 0;
        // how many wait at once - TODO 830
        const uint64_t now_waiting = appends_waiting.fetch_add(1) + 1;
        for (uint64_t most = most_waiting.load(); now_waiting > most &&
             !most_waiting.compare_exchange_weak(most, now_waiting);) {
        }
        struct done_waiting {
            std::atomic<uint64_t>& n;
            ~done_waiting() { n.fetch_sub(1); }
        } waiting{appends_waiting};
        call c(*this);
        const auto& s = c.s;
        if (!s) {
            why = "the group isn't running";
            return outcome::refused;
        }
        if (!s->is_leader()) {
            why = "not the leader";
            return outcome::refused;
        }
        /*
         * Test knob, TODO 787: while this file exists an append waits here, after it
         * has the server and before NuRaft has it, for BARCH_TEST_APPEND_HOLD_MS
         * (1500 by default), in group BARCH_TEST_APPEND_HOLD_GROUP only when that's
         * set. It's how a test gets an append in flight when the group stops.
         */
        if (const char* f = std::getenv("BARCH_TEST_APPEND_HOLD_FILE")) {
            const char* g = std::getenv("BARCH_TEST_APPEND_HOLD_GROUP");
            std::error_code ec;
            if ((!g || std::strtoul(g, nullptr, 10) == opt.group) && std::filesystem::exists(f, ec)) {
                const char* ms = std::getenv("BARCH_TEST_APPEND_HOLD_MS");
                barch::log({"raft group", (uint64_t) opt.group, "test: holding an append"});
                std::this_thread::sleep_for(std::chrono::milliseconds(ms ? std::atol(ms) : 1500));
            }
        }
        barch::test::jitter("raft_append"); // TODO 805
        auto r = s->append_entries({std::move(data)});
        if (!r->get_accepted()) {
            // the same answer as the check above: leadership moved between that check
            // and the append, and a client should follow it - TODO 663
            why = r->get_result_code() == nuraft::cmd_result_code::NOT_LEADER
                      ? std::string("not the leader")
                      : "refused: " + r->get_result_str();
            return outcome::refused;
        }
        if (r->get_result_code() != nuraft::cmd_result_code::OK) {
            why = r->get_result_str();
            return outcome::unknown;
        }
        // the state machine answers a commit with the index it was given
        if (auto b = r->get(); b && b->size() == sizeof(uint64_t)) {
            b->pos(0);
            index = b->get_ulong();
        }
        return outcome::committed;
    }

    /*
     * With a wait, a change waits out the one before it - TODO 797. NuRaft makes
     * one membership change at a time and refuses the next until the last has
     * committed, and the leader's tick makes changes of its own: it promotes a
     * learner once it's caught up. So a CLUSTER JOIN that landed while the node
     * before it was being promoted was refused, though the leader was only busy
     * for a moment. Now a refusal for a change still going is tried again every
     * 50ms until the wait runs out. Neither `change` nor the call is held between
     * tries, so the tick isn't held up and stop() doesn't wait on the sleep.
     */
    bool raft_group::add_member(int32_t id, const std::string& endpoint, int wait_ms, std::string& err,
                                bool learner) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
        for (;;) {
            {
                barch::lock_guard l(change);
                call c(*this);
                const auto& s = c.s;
                if (!s || !s->is_leader()) {
                    err = "not the leader";
                    return false;
                }
                auto r = s->add_srv(nuraft::srv_config(id, 0, endpoint, "", learner));
                if (r->get_accepted()) {
                    if (wait_ms == 0) return true;
                    // stop() waits for this call, so it gives up when the group stops
                    wait_for(ms_left(until), [&] { return refusing.load() || s->get_srv_config(id) != nullptr; });
                    const bool in = s->get_srv_config(id) != nullptr;
                    if (!in)
                        err = "it wasn't in the configuration after " + std::to_string(wait_ms) + "ms";
                    return in;
                }
                if (!busy(r->get_result_code()) || ms_left(until) == 0) {
                    err = "the leader refused to add it: " + r->get_result_str();
                    return false;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    bool raft_group::remove_member(int32_t id, int wait_ms, std::string& err) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
        for (;;) {
            {
                barch::lock_guard l(change);
                call c(*this);
                const auto& s = c.s;
                if (!s || !s->is_leader()) {
                    err = "not the leader";
                    return false;
                }
                auto r = s->remove_srv(id);
                if (r->get_accepted()) {
                    if (wait_ms == 0) return true;
                    wait_for(ms_left(until), [&] { return refusing.load() || s->get_srv_config(id) == nullptr; });
                    const bool out = s->get_srv_config(id) == nullptr;
                    if (!out)
                        err = "it was still in the configuration after " + std::to_string(wait_ms) + "ms";
                    return out;
                }
                if (!busy(r->get_result_code()) || ms_left(until) == 0) {
                    err = "the leader refused to remove it: " + r->get_result_str();
                    return false;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    bool raft_group::hand_over(int32_t id) {
        call c(*this);
        const auto& s = c.s;
        if (!s || !s->is_leader() || !answering(id))
            return false;
        s->yield_leadership(false, id);
        return true;
    }

    bool raft_group::request_leadership() {
        call c(*this);
        return c.s && !c.s->is_leader() && c.s->request_leadership();
    }

    bool raft_group::answering(int32_t id) const {
        auto s = srv();
        if (!s || !s->is_leader())
            return false;
        for (const auto& p : s->get_peer_info_all())
            if (p.id_ == id)
                return p.last_succ_resp_us_ < (uint64_t) opt.lease_ms * 1000;
        return false;
    }

    void raft_group::hold_log() {
        auto st_ = st();
        if (!st_) return;
        auto s = srv();
        uint64_t from = 0;
        if (s && s->is_leader() && opt.snapshot_distance > 0) {
            for (const auto& p : s->get_peer_info_all()) {
                if (p.id_ == self_id || p.last_succ_resp_us_ >= 1000000) continue;
                // its last entry too: NuRaft sends the next with that entry's term
                const uint64_t need = std::max<uint64_t>(1, p.last_log_idx_);
                if (from == 0 || need < from) from = need;
            }
        }
        st_->hold_log(from, 10 * (uint64_t) opt.snapshot_distance);
    }

    bool raft_group::another_voter_answering() const {
        auto s = srv();
        if (!s || !s->is_leader())
            return false;
        std::vector<nuraft::ptr<nuraft::srv_config>> all;
        s->get_srv_config_all(all);
        std::set<int32_t> voters;
        for (const auto& c : all)
            if (!c->is_learner() && c->get_id() != s->get_id()) voters.insert(c->get_id());
        for (const auto& p : s->get_peer_info_all())
            if (voters.count(p.id_) && p.last_succ_resp_us_ < (uint64_t) opt.lease_ms * 1000)
                return true;
        return false;
    }

    bool raft_group::lease_valid() const {
        auto s = srv();
        if (!s || !s->is_leader())
            return false;
        const auto now = std::chrono::steady_clock::now();
        const uint64_t term = s->get_term();
        const auto cfg = s->get_config();
        const uint64_t cfg_idx = cfg ? cfg->get_log_idx() : 0;
        barch::lock_guard l(lease_lock);
        if (term == lease_term && cfg_idx == lease_cfg_idx && now - lease_checked < std::chrono::milliseconds(50))
            return now < lease_until;
        std::vector<nuraft::ptr<nuraft::srv_config>> all;
        s->get_srv_config_all(all);
        std::set<int32_t> voters;
        for (const auto& c : all)
            if (!c->is_learner()) voters.insert(c->get_id());
        // the peers that have to vouch for it, besides this node
        const size_t majority = voters.size() / 2 + 1;
        const size_t self = voters.count(s->get_id()) ? 1 : 0;
        const size_t need = majority > self ? majority - self : 0;
        std::vector<std::chrono::steady_clock::time_point> acked;
        {
            barch::lock_guard m(marks->m);
            for (const auto& [id, p] : marks->peers)
                if (id != s->get_id() && voters.count(id) && p.acked_term == term)
                    acked.push_back(p.acked);
        }
        lease_term = term;
        lease_cfg_idx = cfg_idx;
        lease_checked = now;
        if (need == 0)
            lease_until = std::chrono::steady_clock::time_point::max();
        else if (acked.size() < need)
            lease_until = {};
        else {
            // the need-th most recent: that many peers took a request since then
            std::nth_element(acked.begin(), acked.begin() + (long) (need - 1), acked.end(), std::greater<>());
            lease_until = acked[need - 1] + std::chrono::milliseconds(opt.lease_ms);
        }
        return now < lease_until;
    }

    bool raft_group::confirm_leader(std::chrono::steady_clock::time_point asked,
                                    std::chrono::steady_clock::time_point until, uint64_t& index) const {
        if (refusing.load()) {
            ++unconfirmed;
            return false;
        }
        auto s = srv();
        if (!s || !s->is_leader()) {
            ++unconfirmed;
            return false;
        }
        const uint64_t term = s->get_term();
        // after `asked`: everything committed before the read came in is in it
        index = s->get_committed_log_idx();
        const int32_t me = s->get_id();
        for (;;) {
            if (refusing.load()) {
                ++unconfirmed;
                return false;
            }
            // refresh voters before taking marks->m so a membership change mid-wait
            // updates the quorum size - TODO 1166
            std::vector<nuraft::ptr<nuraft::srv_config>> all;
            s->get_srv_config_all(all);
            std::set<int32_t> voters;
            for (const auto& c : all)
                if (!c->is_learner()) voters.insert(c->get_id());
            const size_t majority = voters.size() / 2 + 1;
            const size_t self = voters.count(me) ? 1 : 0;
            const size_t need = majority > self ? majority - self : 0;
            {
                barch::unique_lock m(marks->m);
                // a slice at a time, to see whether it still leads in between
                const auto slice = std::min(until, std::chrono::steady_clock::now() + std::chrono::milliseconds(50));
                // the wait spelled out: the analysis can't see into a predicate
                // and one last look once the time's up, as a predicate gets
                bool vouched = false;
                bool late = false;
                for (;;) {
                    size_t n = 0;
                    for (const auto& [id, p] : marks->peers)
                        if (id != me && voters.count(id) && p.acked_term == term && p.acked >= asked) ++n;
                    vouched = n >= need;
                    if (vouched || late || refusing.load())
                        break;
                    late = marks->acks.wait_until(m.std_lock(), slice) == std::cv_status::timeout;
                }
                if (vouched) {
                    ++confirmed;
                    return true;
                }
            }
            if (refusing.load() || std::chrono::steady_clock::now() >= until || !s->is_leader() || s->get_term() != term) {
                ++unconfirmed;
                return false;
            }
        }
    }

    bool raft_group::leader_alive() const {
        auto s = srv();
        return s && s->is_leader_alive();
    }

    bool raft_group::caught_up() const {
        auto s = srv();
        if (!s) return false;
        if (s->is_leader()) return s->get_committed_log_idx() >= s->get_last_log_idx();
        if (!s->is_leader_alive()) return false;
        // 0 until an append from the leader says otherwise, and every append says it
        const uint64_t target = s->get_leader_committed_log_idx();
        return target > 0 && s->get_committed_log_idx() >= target;
    }

    void raft_group::yield_leadership() {
        call c(*this);
        if (c.s && c.s->is_leader())
            c.s->yield_leadership();
    }

    bool raft_group::promote(int32_t id, int wait_ms, std::string& err) {
        barch::lock_guard l(change);
        call c(*this);
        const auto& s = c.s;
        if (!s || !s->is_leader()) {
            err = "not the leader";
            return false;
        }
        // NuRaft answers this one with a result code and never marks it accepted
        auto r = s->flip_learner_flag(id, false);
        if (!r || r->get_result_code() != nuraft::cmd_result_code::OK) {
            err = "the leader refused to promote it" + (r ? ": " + r->get_result_str() : std::string{});
            return false;
        }
        if (wait_ms == 0) return true;
        wait_for(wait_ms, [&] {
            if (refusing.load()) return true;
            auto cfg = s->get_srv_config(id);
            return cfg && !cfg->is_learner();
        });
        auto cfg = s->get_srv_config(id);
        const bool voter = cfg && !cfg->is_learner();
        if (!voter)
            err = "it was still a learner after " + std::to_string(wait_ms) + "ms";
        return voter;
    }

    uint64_t raft_group::member_index(int32_t id) const {
        auto s = srv();
        if (!s || !s->is_leader()) return 0;
        return s->get_peer_info(id).last_log_idx_;
    }

    void raft_group::save_snapshot(nuraft::snapshot& snap, const std::string* xstate) {
        if (auto s = st()) s->save_snapshot(snap, xstate);
    }

    std::string raft_group::xstate() const {
        auto s = st();
        return s ? s->xstate() : std::string();
    }

    void raft_group::install_next(nuraft::snapshot& snap, const std::string& xstate) {
        if (auto s = st()) s->install_next(snap, xstate);
    }

    void raft_group::clear_install() {
        if (auto s = st()) s->clear_install();
    }

    nuraft::ptr<nuraft::snapshot> raft_group::last_snapshot() const {
        auto s = st();
        return s ? s->last_snapshot() : nullptr;
    }

    void raft_group::save_range(uint64_t from, uint64_t to) {
        if (auto s = st()) s->save_range(from, to);
    }

    void raft_group::save_handoff(uint64_t from, uint64_t to, const std::string& line) {
        if (auto s = st()) s->save_handoff(from, to, line);
    }

    void raft_group::clear_handoff() {
        if (auto s = st()) s->clear_handoff();
    }

    std::string raft_group::pending_handoff() const {
        auto s = st();
        return s ? s->pending_handoff() : std::string{};
    }

    bool raft_group::range(uint64_t& from, uint64_t& to) const {
        auto s = st();
        return s && s->range(from, to);
    }

    void raft_group::save_space(const std::string& name, uint64_t shards) {
        if (auto s = st()) s->save_space(name, shards);
    }

    std::vector<int32_t> raft_group::voters() const {
        std::vector<int32_t> out;
        for (const auto& m : members())
            if (!m.learner) out.push_back(m.id);
        return out;
    }

    uint64_t raft_group::start_index() const {
        auto s = st();
        return s ? s->start_index() : 0;
    }
}
