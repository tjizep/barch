#include "thread_safety.h"
#include "http_api.h"
#include "traffic.h"

#include "fs.h"

#include "function_api.h"
#include "foreign/driver.h"
#include "foreign/pool.h"
#include "auth_api.h"
#include "lzr_log.h"
#include "key_space.h"
#include "sharded_store.h"
#include "meta_keys.h"
#include "cluster_hooks.h"
#include "repl_api.h"
#include "tx_session.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <limits>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <variant>

#ifdef BARCH_HAS_SIMDJSON
#include <simdjson.h>
#endif

#ifdef BARCH_HAS_CROW
#include <crow.h>
#include <asio.hpp>
#ifdef CROW_ENABLE_SSL
#include <asio/ssl.hpp>
#endif
#endif

namespace {

std::string fold_name(std::string s) {
    for (auto& ch : s)
        ch = (char) toupper((unsigned char) ch);
    return s;
}

std::string as_text(art::value_type v) {
    return {v.chars(), v.size};
}

bool is_port_arg(art::value_type v) {
    if (v.size == 0)
        return false;
    for (size_t i = 0; i < v.size; ++i) {
        if (!std::isdigit((unsigned char) v.chars()[i]))
            return false;
    }
    return true;
}

bool parse_port(std::string_view s, uint16_t& out) {
    if (s.empty())
        return false;
    uint32_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9')
            return false;
        v = v * 10u + (uint32_t) (c - '0');
        if (v > 65535u)
            return false;
    }
    if (v == 0)
        return false;
    out = (uint16_t) v;
    return true;
}

std::string lower_copy(std::string s) {
    for (auto& ch : s)
        ch = (char) std::tolower((unsigned char) ch);
    return s;
}

/**
 * The ssl= line of HTTP START and HTTP STATUS. A cert turns TLS on; proto only
 * names it. STATUS used to read proto alone and said off for a TLS listener
 * with no proto - TODO 1050.
 */
std::string ssl_line(const std::string& cert, const std::string& proto) {
    if (cert.empty())
        return "ssl=off";
    return "ssl=" + (proto.empty() ? std::string("TLS") : proto);
}

bool is_http_kind(const barch::foreign::http_route& r) {
    if (r.kind == "http")
        return true;
    if (r.kind == "resource")
        return false;
    return r.has_transport && !r.has_route;
}

bool is_files_kind(const barch::foreign::http_route& r) {
    return r.kind == "files";
}

/** a socket route: its frames go to a stored function - TODO 901 */
bool is_websocket_kind(const barch::foreign::http_route& r) {
    return r.kind == "websocket";
}

bool is_resource_kind(const barch::foreign::http_route& r) {
    if (r.kind == "resource")
        return true;
    if (r.kind == "http" || r.kind == "files" || r.kind == "websocket")
        return false;
    return r.has_route;
}

/** everything that owns a route, however it is answered */
bool is_route_kind(const barch::foreign::http_route& r) {
    return is_resource_kind(r) || is_files_kind(r) || is_websocket_kind(r);
}

#ifdef BARCH_HAS_CROW

struct http_vm_slot {
    barch::foreign::http_vm vm;
    /** "NAME:VERB" -> lua ref, valid only on this vm */
    std::unordered_map<std::string, int> methods;
    /** what compile_epoch() said when these methods were compiled - TODO 244 */
    uint64_t epoch{0};
    /*
     * A segment of some call runs on this slot's state - TODO 911. A parked handler
     * gives its slot back while it waits, so other requests take it, and its
     * resume has to wait its turn: `waiting` holds those resumes, and the slot goes
     * from one to the next without going back to idle. Both under pool_mu.
     */
    bool busy{false};
    std::deque<std::function<void()>> waiting;
};

struct http_pending;

/*
 * The live sockets of one server - TODO 901.
 *
 * Crow owns each connection and deletes it after its close handler runs. So a
 * socket is named here by an id, never held by pointer outside this lock. The
 * close handler takes the same lock and nulls the pointer, so a pointer read
 * under the lock is one Crow has not deleted.
 *
 * Events on one socket run one at a time, in the order they came. `busy` says a
 * pump owns the socket's queue. The queue has a cap, so a client that sends
 * faster than its handler answers is closed, not buffered without end.
 *
 * Recursive, because a close on an io thread can run Crow's close handler inline,
 * and that handler takes this lock too.
 */
struct ws_event {
    std::string event;
    std::string data;
    bool binary{false};
};

struct ws_peer {
    crow::websocket::connection* conn{nullptr};
    std::string user;
    std::deque<ws_event> queue;
    bool busy{false};
    bool closed{false};
    /** barch.ws.close has closed it: nothing more is sent - TODO 909 */
    bool shut{false};
    /** why this member can't run the socket's writes: closed at open, no events */
    std::string refused;
};

struct ws_hub {
    static constexpr size_t max_queue = 256;
    std::recursive_mutex mu;
    /** set by STOP before the app stops: nothing is sent after it */
    bool closing{false};
    std::unordered_map<uint64_t, ws_peer> peers;
    /** told each time a socket closes, so STOP can wait for the close frames */
    std::condition_variable_any closed;
};

struct space_http {
    barch::key_space_ptr space;
    std::shared_ptr<ws_hub> ws{std::make_shared<ws_hub>()};
    std::unique_ptr<crow::SimpleApp> app;
    std::thread thread;
    std::vector<barch::foreign::http_route> routes;
    std::string bind{"0.0.0.0"};
    uint16_t port{18080};
    std::string ssl_proto;
    std::string ssl_cert;
    std::string ssl_key;
    std::string default_user{"web"};
    barch::mutex fail_mu;
    std::string fail BARCH_GUARDED_BY(fail_mu);
    std::string get_fail() {
        barch::lock_guard g(fail_mu);
        return fail;
    }
    void set_fail(std::string msg) {
        barch::lock_guard g(fail_mu);
        fail = std::move(msg);
    }
    /**
     * what START was asked for, before the config function filled anything in, so
     * a package re-applying the same request can tell it is already running -
     * TODO 582
     */
    std::string asked_key;
    uint16_t asked_port{0};
    std::string asked_bind;
    std::atomic<bool> running{false};
    barch::mutex pool_mu;
    std::condition_variable pool_cv;
    std::vector<std::shared_ptr<http_vm_slot>> idle BARCH_GUARDED_BY(pool_mu);
    /** how many slots the pool was built with, so executing = pool_size - idle */
    size_t pool_size BARCH_GUARDED_BY(pool_mu){0};
    /** what this space's VMs hold, counted by the Luau allocator - TODO 181 */
    std::shared_ptr<std::atomic<uint64_t>> luau_bytes{std::make_shared<std::atomic<uint64_t>>(0)};
    /*
     * Handler calls parked on I/O, each still owing its response - TODO 911. STOP
     * answers the ones waiting and waits for `owed` to reach 0 before it stops the
     * app: a response ends on its connection's io thread, and a stopped app runs
     * nothing posted there.
     */
    barch::mutex calls_mu;
    std::condition_variable calls_cv;
    std::unordered_set<std::shared_ptr<http_pending>> calls BARCH_GUARDED_BY(calls_mu);
    size_t owed BARCH_GUARDED_BY(calls_mu){0};
    bool stopping BARCH_GUARDED_BY(calls_mu){false};
};

std::shared_ptr<http_vm_slot> pop_vm(space_http& s) {
    barch::unique_lock g(s.pool_mu);
    while (s.idle.empty() && s.running.load())
        s.pool_cv.wait(g.std_lock());
    if (s.idle.empty())
        return nullptr;
    auto v = std::move(s.idle.back());
    s.idle.pop_back();
    v->busy = true;
    return v;
}

/** give the slot back, or to the next parked call waiting for it - TODO 911 */
void push_vm(space_http& s, std::shared_ptr<http_vm_slot> v) {
    if (!v)
        return;
    std::function<void()> next;
    {
        barch::lock_guard g(s.pool_mu);
        if (!v->waiting.empty()) {
            next = std::move(v->waiting.front());
            v->waiting.pop_front();
        } else {
            v->busy = false;
            s.idle.push_back(std::move(v));
        }
    }
    // on the pool, not here: this may be a Crow thread, or the end of a resume
    // that would otherwise run every waiting one inside itself
    if (next)
        barch::foreign::enqueue(std::move(next));
    else
        s.pool_cv.notify_one();
}

/**
 * Run `fn` holding the slot: now when it is free, after the segments ahead of it
 * when it isn't - TODO 911. The slot goes back when `fn` returns.
 */
void with_slot(const std::shared_ptr<space_http>& s, const std::shared_ptr<http_vm_slot>& v,
               std::function<void()> fn) {
    auto run = [s, v, fn = std::move(fn)] {
        struct give_back {
            space_http* s;
            const std::shared_ptr<http_vm_slot>& v;
            ~give_back() { push_vm(*s, v); }
        } back{s.get(), v};
        fn();
    };
    {
        barch::lock_guard g(s->pool_mu);
        if (v->busy) {
            v->waiting.push_back(std::move(run));
            return;
        }
        v->busy = true;
        auto it = std::find(s->idle.begin(), s->idle.end(), v);
        if (it != s->idle.end())
            s->idle.erase(it);
    }
    run();
}

/*
 * The call interface a handler runs with - TODO 559.
 *
 * One per request, built as the request starts. It used to be one per server,
 * built at START and handed to every VM slot, but an interface keeps the spaces
 * a handler opens with `barch.space` (`opened`), and that was wrong twice over:
 *
 * - Slots run on Crow's threads at the same time, so two requests opening a
 *   space wrote the same unlocked map at once. That corrupted the heap: barchd
 *   died with "double free or corruption" wherever the next free landed, and
 *   a request could be handed another space's store.
 * - The store kept for a space is built with the rights of the request that
 *   opened it, and the next request, running as anyone, used it as it was.
 *
 * A handle a script keeps between requests remembers the interface it came
 * from, so under a new one it opens its space again, as the current user.
 */
barch::foreign::call_interface_ptr http_interface(const barch::key_space_ptr& space) {
    auto canon = space->canonical();
    auto iface = std::make_shared<barch::foreign::call_interface>();
    iface->running_in = canon;
    iface->defined_in = canon;
    // the loader CALLF uses, so require("lent.CLIENT") reads lent - TODO 907
    iface->load = barch::functions::loader_for(space);
    // the request's transaction, when its handler began one - TODO 709
    auto session = []() -> std::shared_ptr<barch::tx_session> {
        auto* id = barch::functions::http_ident_tls();
        return id ? id->tx : nullptr;
    };
    iface->store = barch::functions::tx_aware(barch::functions::store_for_owner(space), space, {}, session, true);
    iface->run_command = barch::functions::runner_for_http(space);
    /*
     * `barch.space.other` from a handler. It was not wired here at all, so a route
     * could only ever see the space its own server runs in - which is what stopped
     * the shop example reading its image cache next door, and half of TODO 259.
     *
     * The rights are asked for again in the other space rather than inherited, the
     * same as the RESP path does, so per space overrides still apply and naming a
     * space that does not exist must not build one.
     */
    iface->open_space = [session](const std::string& name,
                                  barch::foreign::store_access& out) -> bool {
        auto* id = barch::functions::http_ident_tls();
        if (!id || !barch::keyspace_exists(name))
            return false;
        auto other = barch::get_keyspace(name);
        if (!other)
            return false;
        const auto rights = barch::rights_in(other->get_canonical_name(), id->acl,
                                             barch::read_space_overrides(id->user));
        out = barch::functions::tx_aware(barch::functions::store_for(other, rights), other, rights, session);
        return true;
    };
    return iface;
}

std::shared_ptr<http_vm_slot> make_vm_slot(const barch::key_space_ptr& owner,
                                           uint64_t deadline_ms,
                                           std::shared_ptr<std::atomic<uint64_t>> bytes) {
    const std::string space = owner->canonical();
    auto slot = std::make_shared<http_vm_slot>();
    slot->vm.cache = barch::foreign::make_function_states(std::move(bytes));
    slot->vm.space = space;
    slot->vm.deadline_ms = deadline_ms ? deadline_ms : 5000;
    slot->vm.wall_factor = barch::get_function_wall_factor();
    // its own, for loading at START; each request replaces it - see http_interface
    slot->vm.iface = http_interface(owner);
    return slot;
}

/** let every handler in `methods` go - see load_resource_into */
void release_methods(http_vm_slot& slot, const std::unordered_map<std::string, int>& methods) {
    for (const auto& m : methods)
        barch::foreign::http_vm_unref(slot.vm, m.second);
}

/*
 * Load a route's handlers into `into`, each held by a registry ref the slot now
 * owns and has to let go of - release_methods. They used to be left behind on
 * every reload, which kept each old version's closures and globals for the life
 * of the server - TODO 560.
 */
bool load_resource_into(http_vm_slot& slot, const std::string& name,
                        const std::string& source,
                        std::unordered_map<std::string, int>& into, std::string& err) {
    barch::foreign::http_route spec;
    if (!barch::foreign::http_vm_load(slot.vm, name, source, spec, err))
        return false;
    for (const auto& m : spec.methods) {
        if (!is_resource_kind(spec)) {
            barch::foreign::http_vm_unref(slot.vm, m.fn_ref);
            continue;
        }
        auto key = spec.name + ":" + m.verb;
        auto had = into.find(key);
        if (had != into.end())
            barch::foreign::http_vm_unref(slot.vm, had->second);
        into[key] = m.fn_ref;
    }
    return true;
}

/*
 * A key's transport, for START to sort by kind. A WASM module can only declare a
 * websocket route here; it has no Luau for a VM to load. One without one is left
 * out, the same as a Luau key with no service() - TODO 901.
 */
bool load_route_spec(http_vm_slot& slot, const std::string& name, const std::string& source,
                     barch::foreign::http_route& spec, std::string& err) {
    if (!barch::foreign::is_wasm_module(source))
        return barch::foreign::http_vm_load(slot.vm, name, source, spec, err);
    spec.name = name;
    return barch::foreign::read_wasm_route(source, spec, err);
}

barch::mutex http_mu;
heap::string_map<std::shared_ptr<space_http>> http_servers BARCH_GUARDED_BY(http_mu);
std::unordered_set<std::string> http_starting BARCH_GUARDED_BY(http_mu);

/*
 * Templated routes - TODO 222.
 *
 * `route = "/notes/{id}/rev/{n}"` in a resource transport() binds two names out
 * of the path; a trailing `*` binds whatever is left under `*`. Crow cannot do
 * this for us: route_dynamic checks the rule's parameter tag against the
 * handler's arity, and our handler is one lambda for every route, with the
 * routes themselves only known once someone has stored a function. So Crow gets
 * the literal prefix and a `<path>` to swallow the rest, and the matching below
 * runs against req.url, which is the path with the query already split off.
 */

/** percent decoding for a path segment. `+` is a plus here - this is not a query string. */
std::string pct_decode(std::string_view in) {
    std::string out;
    out.reserve(in.size());
    auto hex = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    for (size_t i = 0; i < in.size(); ++i) {
        if (in[i] == '%' && i + 2 < in.size()) {
            int h = hex(in[i + 1]);
            int l = hex(in[i + 2]);
            if (h >= 0 && l >= 0) {
                out.push_back((char) ((h << 4) | l));
                i += 2;
                continue;
            }
        }
        // a stray % that is not followed by two hex digits stays a %, which is
        // what a browser sends for a literal one often enough to matter
        out.push_back(in[i]);
    }
    return out;
}

/** split on '/', dropping the leading empty piece and one trailing slash */
std::vector<std::string_view> path_segments(std::string_view path) {
    std::vector<std::string_view> out;
    size_t i = 0;
    if (!path.empty() && path[0] == '/')
        i = 1;
    while (i <= path.size()) {
        size_t j = path.find('/', i);
        if (j == std::string_view::npos)
            j = path.size();
        out.push_back(path.substr(i, j - i));
        if (j == path.size())
            break;
        i = j + 1;
    }
    if (!out.empty() && out.back().empty())
        out.pop_back();
    return out;
}

/**
 * Fill in spec.segs, spec.crow_route and the two flags from spec.route. An
 * untemplated route comes out with templated=false and goes to Crow whole,
 * exactly as it did before this existed.
 */
bool parse_route(barch::foreign::http_route& spec, std::string& err) {
    spec.segs.clear();
    spec.wild_tail = false;
    spec.templated = false;
    spec.crow_route = spec.route;
    // a `?` in the pattern is someone writing the query in as documentation;
    // the query never takes part in matching, so drop it
    auto q = spec.route.find('?');
    std::string route = q == std::string::npos ? spec.route : spec.route.substr(0, q);
    if (route.find('{') == std::string::npos && route.find('*') == std::string::npos) {
        spec.crow_route = route;
        return true;
    }
    auto raw = path_segments(route);
    std::string prefix;
    bool prefix_open = true;
    for (size_t i = 0; i < raw.size(); ++i) {
        std::string_view seg = raw[i];
        if (seg == "*") {
            if (i + 1 != raw.size()) {
                err = spec.name + ": `*` has to be the last segment of " + spec.route;
                return false;
            }
            spec.wild_tail = true;
            prefix_open = false;
            break;
        }
        if (seg.size() >= 2 && seg.front() == '{' && seg.back() == '}') {
            barch::foreign::http_route_seg s;
            s.hole = true;
            s.name = std::string(seg.substr(1, seg.size() - 2));
            if (s.name.empty()) {
                err = spec.name + ": empty {} in " + spec.route;
                return false;
            }
            if (s.name == "*") {
                err = spec.name + ": {*} is not a name - use a bare * at the end";
                return false;
            }
            for (const auto& done : spec.segs) {
                if (done.hole && done.name == s.name) {
                    err = spec.name + ": {" + s.name + "} appears twice in " + spec.route;
                    return false;
                }
            }
            spec.segs.push_back(std::move(s));
            prefix_open = false;
            continue;
        }
        if (seg.find('{') != std::string_view::npos || seg.find('}') != std::string_view::npos) {
            err = spec.name + ": a {name} has to be a whole segment in " + spec.route;
            return false;
        }
        if (seg.find('*') != std::string_view::npos) {
            err = spec.name + ": `*` has to be a whole segment in " + spec.route;
            return false;
        }
        barch::foreign::http_route_seg s;
        s.text = pct_decode(seg);
        spec.segs.push_back(s);
        if (prefix_open)
            prefix += "/" + std::string(seg);
    }
    spec.templated = true;
    // Crow matches the literal prefix and `<path>` takes the rest. `<path>`
    // needs something to match, which is right: /notes/{id} should not answer
    // for /notes.
    spec.crow_route = prefix + "/<path>";
    return true;
}

/**
 * Match a request path against a parsed route, filling in the bindings. False
 * means the path got past Crow's prefix but does not fit the pattern, which is
 * a 404 rather than a handler call.
 */
bool match_route(const barch::foreign::http_route& spec, std::string_view url,
                 std::vector<barch::foreign::http_binding>& out) {
    auto segs = path_segments(url);
    size_t want = spec.segs.size();
    if (spec.wild_tail ? segs.size() < want : segs.size() != want)
        return false;
    for (size_t i = 0; i < want; ++i) {
        const auto& pat = spec.segs[i];
        std::string got = pct_decode(segs[i]);
        if (!pat.hole) {
            if (got != pat.text)
                return false;
            continue;
        }
        // a {name} binds something; //, which is an empty segment, is not it
        if (got.empty())
            return false;
        out.push_back({pat.name, std::move(got)});
    }
    if (spec.wild_tail) {
        // the rest, decoded segment by segment and joined back up. A %2F inside
        // the tail is a / by the time luau sees it - the price of handing over
        // one string rather than a list.
        std::string rest;
        for (size_t i = want; i < segs.size(); ++i) {
            if (!rest.empty())
                rest += "/";
            rest += pct_decode(segs[i]);
        }
        out.push_back({"*", std::move(rest)});
    }
    return true;
}

const barch::foreign::http_method* find_method(const barch::foreign::http_route& spec,
                                               const std::string& verb) {
    for (const auto& m : spec.methods) {
        if (m.verb == verb)
            return &m;
    }
    return nullptr;
}

void apply_cors(crow::response& res, const barch::foreign::http_route& spec) {
    if (spec.cors.empty())
        return;
    res.set_header("Access-Control-Allow-Origin", spec.cors);
    std::string allow;
    for (const auto& m : spec.methods) {
        if (!allow.empty())
            allow += ", ";
        allow += m.verb;
    }
    if (allow.find("OPTIONS") == std::string::npos) {
        if (!allow.empty())
            allow += ", ";
        allow += "OPTIONS";
    }
    res.set_header("Access-Control-Allow-Methods", allow);
    res.set_header("Access-Control-Allow-Headers", "Content-Type, Authorization");
}

bool accept_ok(const crow::request& req, const barch::foreign::http_route& spec) {
    if (spec.accept.empty())
        return true;
    auto verb = crow::method_name(req.method);
    if (verb != "POST" && verb != "PUT" && verb != "PATCH")
        return true;
    if (req.body.empty())
        return true;
    auto ct = lower_copy(req.get_header_value("Content-Type"));
    auto want = lower_copy(spec.accept);
    return ct.find(want) != std::string::npos;
}

std::string cookie_value(const std::string& header, const std::string& name) {
    size_t nlen = name.size();
    size_t i = 0;
    while (i < header.size()) {
        while (i < header.size() && (header[i] == ' ' || header[i] == ';'))
            ++i;
        if (i + nlen < header.size() && header.compare(i, nlen, name) == 0 &&
            header[i + nlen] == '=') {
            size_t v = i + nlen + 1;
            size_t e = header.find(';', v);
            if (e == std::string::npos)
                e = header.size();
            return header.substr(v, e - v);
        }
        i = header.find(';', i);
        if (i == std::string::npos)
            break;
        ++i;
    }
    return {};
}

/*
 * The session is a meta key - TODO 542. As a plain key, `http:sess:<sid>`, anyone
 * who could write a key in this space could make one naming any user, and every
 * request with that cookie ran as that user. Only barch.auth makes a meta key.
 * A plain one from before this is ignored, so those sessions sign in again.
 */
std::string session_user(const barch::key_space_ptr& space, const std::string& sid) {
    // barch.auth's are 32 hex digits; anything much longer isn't one of them
    if (!space || sid.empty() || sid.size() > 128)
        return {};
    std::string value;
    if (barch::meta::get(space, "http:sess:" + sid, value))
        return value;
    return {};
}

/*
 * Serving the file store, in C++ - TODO 235.
 *
 * A `kind = "files"` transport declares a route and a root, and this answers it
 * without entering luau at all. That is not an optimisation: a luau handler holds
 * a VM slot for the whole call and the pool is 2-8, so eight concurrent downloads
 * would exhaust it and every other request on that server would get a 503.
 *
 * What a stored file is lives in fs.h - TODO 256. This used to carry its own
 * metadata struct, its own json parse and its own chunk key builder, which was one
 * of two parsers for the same document and the reason the layout could not be
 * changed in one place.
 */

enum class range_parse { ignore, ok, unsatisfiable };

bool parse_u64_digits(std::string_view s, uint64_t& out) {
    if (s.empty())
        return false;
    uint64_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9')
            return false;
        const uint64_t d = (uint64_t) (c - '0');
        if (v > (std::numeric_limits<uint64_t>::max() - d) / 10)
            return false;
        v = v * 10 + d;
    }
    out = v;
    return true;
}

/**
 * `Range: bytes=a-b`, in the one form worth supporting: a single range. Multipart
 * or malformed ranges are ignored so the whole file is served (200 OK); a valid
 * range outside the file returns unsatisfiable (416).
 */
range_parse parse_range(const std::string& header, uint64_t size, uint64_t& first, uint64_t& last) {
    if (header.rfind("bytes=", 0) != 0)
        return range_parse::ignore;
    std::string_view spec(header.data() + 6, header.size() - 6);
    if (spec.find(',') != std::string_view::npos)
        return range_parse::ignore;         // multipart, not worth it
    auto dash = spec.find('-');
    if (dash == std::string_view::npos)
        return range_parse::ignore;
    auto from = spec.substr(0, dash);
    auto to = spec.substr(dash + 1);
    if (from.empty()) {
        // a suffix range: the last N bytes
        uint64_t n = 0;
        if (!parse_u64_digits(to, n))
            return range_parse::ignore;
        if (n == 0 || size == 0)
            return range_parse::unsatisfiable;
        first = n >= size ? 0 : size - n;
        last = size - 1;
        return range_parse::ok;
    }
    uint64_t f = 0;
    if (!parse_u64_digits(from, f))
        return range_parse::ignore;
    uint64_t req_last = 0;
    if (!to.empty()) {
        if (!parse_u64_digits(to, req_last))
            return range_parse::ignore;
        if (f > req_last)
            return range_parse::ignore;
    }
    if (size == 0 || f >= size)
        return range_parse::unsatisfiable;
    first = f;
    last = to.empty() || req_last >= size ? size - 1 : req_last;
    return range_parse::ok;
}

/** what a files route serves for this url, or empty when the url escapes the root */
std::string file_path_for(const barch::foreign::http_route& spec, const std::string& url) {
    // the route's literal prefix comes off, and what is left hangs under the root
    std::string prefix = spec.route;
    auto star = prefix.find('*');
    if (star != std::string::npos)
        prefix = prefix.substr(0, star);
    if (url.size() < prefix.size() || url.compare(0, prefix.size(), prefix) != 0)
        return {};
    std::string rest = pct_decode(url.substr(prefix.size()));
    // no climbing out with .., and no NUL smuggled in through an escape
    if (rest.find("..") != std::string::npos || rest.find('\0') != std::string::npos)
        return {};
    std::string root = spec.root.empty() ? std::string("/") : spec.root;
    if (root.back() != '/')
        root += '/';
    while (!rest.empty() && rest.front() == '/')
        rest.erase(rest.begin());
    // a url naming a directory gets the route's index, when it declared one. That
    // is what makes /browser an entry point rather than a 404 - TODO 253
    if (rest.empty() || rest.back() == '/') {
        if (spec.index.empty())
            return {};
        rest += spec.index;
    }
    return root + rest;
}

/**
 * Record this request, if traffic capture is on - TODO 319.
 *
 * As the arguments of an `HTTP` pseudo command, so a web application's traffic
 * and the commands underneath it land in one recording with one timeline. Crow
 * gives us no connection id, only the remote address, so that is what identifies
 * the caller; a replay cannot put a request back on the socket it arrived on and
 * does not try.
 */
static void record_request(const std::shared_ptr<space_http>& server,
                           const crow::request& req) {
    if (!barch::traffic::capturing()) return;
    const std::string port = std::to_string(server->port);
    const std::string& ctype = req.get_header_value("Content-Type");
    // held, not borrowed: method_name returns a string by value, so a view into
    // the temporary would dangle before the record was written
    const std::string verb = crow::method_name(req.method);
    /*
     * The headers `traffic_headers` names, appended as name/value pairs after
     * the body - TODO 321.
     *
     * Empty by default, so a recording carries none of them unless somebody
     * asked. The one that matters is `Cookie`: without it a replayed session is
     * signed out, and two `GET /api/orders` in a recorded browse came back 401
     * where the browser had got its list. With it, the recording holds a live
     * session, which is why it is opt in and why the docs say a recording is
     * then as sensitive as the sessions it caught.
     *
     * Names are held in `wanted` because `args` holds views into them, and the
     * vector is built to completion before any view is taken.
     */
    std::vector<std::string> wanted;
    if (const std::string want = barch::get_traffic_headers(); !want.empty()) {
        for (size_t at = 0; at < want.size();) {
            size_t comma = want.find(',', at);
            if (comma == std::string::npos)
                comma = want.size();
            std::string one = want.substr(at, comma - at);
            const size_t b = one.find_first_not_of(" \t");
            const size_t e = one.find_last_not_of(" \t");
            if (b != std::string::npos)
                wanted.push_back(one.substr(b, e - b + 1));
            at = comma + 1;
        }
    }
    std::vector<std::string_view> args = {
        "HTTP", verb, req.raw_url, port, ctype, req.body
    };
    for (const auto& name : wanted) {
        const std::string& value = req.get_header_value(name);
        if (value.empty())
            continue;                  // a header this request did not carry
        args.push_back(name);
        args.push_back(value);
    }
    const uint64_t conn = (uint64_t) std::hash<std::string>{}(req.remote_ip_address);
    barch::traffic::record(conn, server->space ? server->space->canonical() : std::string(), args);
}

/*
 * A follower's web server for a replicated space - TODO 687.
 *
 * Every member can serve a replicated space, and a handler's reads answer from the
 * member's own copy. Its writes can only be made where the space is led, so on a
 * follower a request that isn't GET or HEAD, or a GET whose handler tried to write,
 * is sent to the same url on the leader's web server with a 307, which keeps the
 * method and the body. A refused write throws before anything is written, so the
 * leader runs the request from the start. A handler that reached outside barch
 * (fetch, mail) before its first write does that again on the leader.
 *
 * The leader's web server is asked of the leader, over the barch port (HTTP STATUS),
 * and kept until the leader changes or for 30 seconds.
 */
struct leader_web {
    std::string node;       // the leader's node address it was asked at
    std::string base;       // "http://host:port", empty when it serves no web for the space
    std::chrono::steady_clock::time_point at;
};
barch::mutex leader_web_mu;
std::unordered_map<std::string, leader_web> leader_webs BARCH_GUARDED_BY(leader_web_mu);

/** the space's NOTLEADER when this node doesn't lead every group of it, else empty */
std::string not_led_here(const barch::key_space_ptr& space) {
    if (!space || !space->has_raft())
        return {};
    const auto groups = space->raft_groups();
    if (groups.empty())
        return "TRYAGAIN this node hasn't joined the space's raft group yet";
    for (const auto& g : groups)
        if (!g->leader())
            return g->not_leader();
    return {};
}

/** where the leader serves this space's web, from `refused` (its NOTLEADER) */
std::string leader_base(const barch::key_space_ptr& space, const std::string& refused) {
    if (refused.rfind("NOTLEADER ", 0) != 0)
        return {};
    const std::string where = refused.substr(10, refused.find(' ', 10) - 10);
    const auto colon = where.rfind(':');
    if (colon == std::string::npos)
        return {};
    const std::string host = where.substr(0, colon);
    const auto canon = space->canonical();
    const auto now = std::chrono::steady_clock::now();
    {
        barch::lock_guard g(leader_web_mu);
        auto it = leader_webs.find(canon);
        if (it != leader_webs.end() && it->second.node == where && now - it->second.at < std::chrono::seconds(30))
            return it->second.base;
    }
    std::string base;
    std::vector<std::string> out;
    std::string why;
    uint16_t port = 0;
    if (!parse_port(std::string_view(where).substr(colon + 1), port))
        return {};
    if (barch::repl::ask(host, port, {{"USE", canon}, {"HTTP", "STATUS"}}, out, why)) {
        std::string web_port, ssl = "off";
        for (const auto& line : out) {
            if (line.rfind("port=", 0) == 0)
                web_port = line.substr(5);
            else if (line.rfind("ssl=", 0) == 0)
                ssl = line.substr(4);
        }
        if (!web_port.empty())
            base = (ssl == "off" ? "http://" : "https://") + host + ":" + web_port;
    } else {
        barch::warn({"HTTP could not ask the leader of", canon, "where it serves:", why});
    }
    barch::lock_guard g(leader_web_mu);
    leader_webs[canon] = {where, base, now};
    return base;
}

/** answer with a 307 to the same url on the leader's web server, or a 503 */
void to_leader(const std::shared_ptr<space_http>& server, const std::string& refused,
               const barch::foreign::http_route& spec, const crow::request& req, crow::response& res) {
    const auto base = leader_base(server->space, refused);
    if (base.empty()) {
        res.code = 503;
        res.body = "this node doesn't lead the space, and the leader serves no web for it here: " + refused;
    } else {
        res.code = 307;
        res.body.clear();
        res.set_header("Location", base + req.raw_url);
    }
    apply_cors(res, spec);
    if (!res.is_completed())
        res.end();
}

void handle_file(const std::shared_ptr<space_http>& server,
                 const barch::foreign::http_route& spec,
                 const crow::request& req, crow::response& res) {
    record_request(server, req);
    auto verb = crow::method_name(req.method);
    if (verb != "GET" && verb != "HEAD") {
        res.code = 405;
        res.set_header("Allow", "GET, HEAD");
        res.body = "method not allowed";
        apply_cors(res, spec);
        res.end();
        return;
    }
    auto path = file_path_for(spec, req.url);
    if (path.empty()) {
        res.code = 404;
        res.body = "not found";
        apply_cors(res, spec);
        res.end();
        return;
    }

    // the same identity a luau route would run as, so a file is as private as any
    // other key in the space. No VM is taken to work it out
    barch::functions::http_ident ident;
    ident.sid = cookie_value(req.get_header_value("Cookie"), "sid");
    if (!spec.user.empty())
        ident.user = spec.user;
    else if (!ident.sid.empty())
        ident.user = session_user(server->space, ident.sid);
    if (ident.user.empty())
        ident.user = server->default_user.empty() ? "web" : server->default_user;
    /*
     * The files can live in another space than the server - `space = "images"` on
     * the transport, TODO 371. The session above is still the server's, since that
     * is where sign-on keeps it; only the files come from the other space. The
     * user's rights are asked for again there, per space overrides included, the
     * same as barch.space does for a luau route.
     *
     * The name is the transport's, never the url's, so loading the space here is
     * safe - and it has to be loaded, because after a restart a space sits on disk
     * until something opens it, and nothing else is going to.
     */
    barch::key_space_ptr files = server->space;
    auto acl = acl_for_user(ident.user);
    if (!spec.space.empty()) {
        files = barch::get_keyspace(spec.space);
        if (!files) {
            res.code = 404;
            res.body = "not found";
            apply_cors(res, spec);
            res.end();
            return;
        }
    }
    acl = barch::rights_in(files->get_canonical_name(), acl,
                           barch::read_space_overrides(ident.user));
    auto acc = barch::functions::store_for(files, acl);
    if (!acc.may_read) {
        res.code = 403;
        res.body = "forbidden";
        apply_cors(res, spec);
        res.end();
        return;
    }

    /*
     * A route that declared `source = true` may ask the space's file source for
     * something it does not have. It waits inline and holds this slot while it
     * does, which is why it is opt in - TODO 263. The source is the files space's
     * own `fs_source`.
     */
    if (spec.source) {
        barch::fs::entry got;
        std::string why;
        (void) barch::fs::fetch(files, path, got, why);
    }
    barch::fs::file open_file;
    std::string open_err;
    if (!barch::fs::file::open(acc, path, open_file, open_err)) {
        res.code = 404;
        res.body = "not found";
        apply_cors(res, spec);
        res.end();
        return;
    }
    const auto& meta = open_file.meta();

    /*
     * Strong when the file carries a version, since that moves on every write - so a
     * rewrite that lands on the same length gets a new ETag, which is exactly what
     * the weak one could not do. A file whose writer keeps no version falls back to
     * the weak form and says so with the W/ prefix. See TODO 248.
     */
    std::string etag = meta.version
        ? "\"" + std::to_string(meta.version) + "-" + std::to_string(meta.size) + "\""
        : "W/\"" + std::to_string(meta.size) + "-" + std::to_string(meta.chunks) + "\"";
    if (req.get_header_value("If-None-Match") == etag) {
        res.code = 304;
        res.set_header("ETag", etag);
        apply_cors(res, spec);
        res.end();
        return;
    }

    auto type = meta.type.empty() ? barch::fs::type_from_path(path) : meta.type;
    res.set_header("Content-Type", type);
    res.set_header("ETag", etag);
    res.set_header("Accept-Ranges", "bytes");
    apply_cors(res, spec);

    uint64_t first = 0;
    uint64_t last = meta.size ? meta.size - 1 : 0;
    const auto& range_header = req.get_header_value("Range");
    const auto rstatus = range_header.empty()
        ? range_parse::ignore
        : parse_range(range_header, meta.size, first, last);
    const bool ranged = rstatus == range_parse::ok;
    if (rstatus == range_parse::unsatisfiable) {
        // asked for something outside the file: 416 with what the file actually is
        res.code = 416;
        res.set_header("Content-Range", "bytes */" + std::to_string(meta.size));
        res.body.clear();
        res.end();
        return;
    }

    /*
     * No special case for HEAD. Crow's router sets res.skip_body on a HEAD and its
     * end() then takes Content-Length from the body before dropping it, so the
     * answer is the headers a GET would have given with nothing after them - which
     * is what HEAD is. Setting the length here instead fought that and lost.
     */

    /*
     * Assembled into the response body rather than streamed. Crow's response is a
     * string, so a file is held once in memory while it is written - fine for the
     * images and pages this is for, and the reason Range matters for anything
     * bigger. Only the chunks a range actually covers are read.
     */
    std::string body;
    if (meta.size) {
        std::string why;
        if (!open_file.read_at(first, last - first + 1, body, why)) {
            // the metadata says there is a chunk and there is not: a half written
            // file, or one being overwritten while it is read. Nothing here is
            // atomic across chunks - see DONE 226
            res.code = 500;
            res.body = "file is incomplete";
            res.end();
            return;
        }
    }

    if (ranged) {
        res.code = 206;
        res.set_header("Content-Range", "bytes " + std::to_string(first) + "-" +
                                        std::to_string(last) + "/" + std::to_string(meta.size));
    } else {
        res.code = 200;
    }
    res.body = std::move(body);
    res.end();
}

/*
 * One handler call, from its request to its response - TODO 911.
 *
 * Its first segment runs on the Crow thread. A handler that waits on I/O parks,
 * and that thread and the VM slot go back to other requests. Each later segment
 * runs on the foreign pool once it holds the slot again, and the last one posts
 * the end of the response to the connection's io thread, where Crow wants it.
 *
 * The lifecycle state is guarded by the server's calls_mu.
 */
struct http_pending {
    struct first_running {};
    struct parked {};
    struct running_segment {};
    struct abandoned {};
    struct finished {};
    using phase_t = std::variant<first_running, parked, running_segment, abandoned, finished>;

    std::shared_ptr<space_http> server;
    std::shared_ptr<http_vm_slot> slot;
    /** the app's copy, good until STOP has every response it waits for */
    const barch::foreign::http_route* spec{nullptr};
    const crow::request* req{nullptr};
    crow::response* res{nullptr};
    /** on the heap, since each segment's thread points its TLS at it */
    barch::functions::http_ident ident;
    std::shared_ptr<std::atomic<bool>> stop{std::make_shared<std::atomic<bool>>(false)};
    std::string err;
    phase_t phase{first_running{}};
};

void finish_response(http_pending& call);

/** STOP's answer to a parked call, on its io thread */
void answer_stopping(const std::shared_ptr<http_pending>& call) {
    auto post = [call] {
        call->res->code = 503;
        call->res->body = "HTTP server stopping";
        call->res->end();
        auto& s = *call->server;
        {
            barch::lock_guard g(s.calls_mu);
            s.calls.erase(call);
            --s.owed;
        }
        s.calls_cv.notify_all();
    };
    asio::post(*call->req->io_context, std::move(post));
}

/** a later segment of a parked call, holding its slot - TODO 911 */
void resume_http(const std::shared_ptr<http_pending>& call,
                 std::function<void(bool live)> segment) {
    with_slot(call->server, call->slot, [call, segment = std::move(segment)] {
        bool live;
        {
            barch::lock_guard g(call->server->calls_mu);
            live = !std::holds_alternative<http_pending::abandoned>(call->phase);
            if (live)
                call->phase = http_pending::running_segment{};
        }
        auto*& tls = barch::functions::http_ident_tls();
        auto* prev = tls;
        tls = &call->ident;
        struct drop_ident {
            barch::functions::http_ident** p;
            barch::functions::http_ident* was;
            ~drop_ident() { *p = was; }
        } drop{&tls, prev};
        segment(live);
        // parked again while STOP waits: answered now, and the call ends at its
        // next resume
        bool answer = false;
        {
            barch::lock_guard g(call->server->calls_mu);
            if (std::holds_alternative<http_pending::running_segment>(call->phase)) {
                if (call->server->stopping) {
                    call->phase = http_pending::abandoned{};
                    answer = true;
                    call->stop->store(true);
                } else {
                    call->phase = http_pending::parked{};
                }
            }
        }
        if (answer)
            answer_stopping(call);
    });
}

/** the handler returned or failed - TODO 911 */
void http_done(const std::shared_ptr<http_pending>& call, std::string err) {
    bool first;
    bool abandoned;
    {
        barch::lock_guard g(call->server->calls_mu);
        first = std::holds_alternative<http_pending::first_running>(call->phase);
        abandoned = std::holds_alternative<http_pending::abandoned>(call->phase);
        call->phase = http_pending::finished{};
        call->err = std::move(err);
    }
    // handle_route finishes it, on the thread it is still on
    if (first)
        return;
    if (abandoned) {
        // no response to write, but a transaction left open still goes
        if (call->ident.tx)
            call->ident.tx->abort_open();
        return;
    }
    asio::post(*call->req->io_context, [call] {
        finish_response(*call);
        auto& s = *call->server;
        {
            barch::lock_guard g(s.calls_mu);
            s.calls.erase(call);
            --s.owed;
        }
        s.calls_cv.notify_all();
    });
}

/**
 * The end of a handler call: what it left open, where it goes on, and what the
 * response says - TODO 911. On the Crow thread that started it, or on its io
 * thread once a parked call is done.
 */
void finish_response(http_pending& call) {
    const auto& server = call.server;
    const auto& spec = *call.spec;
    const auto& req = *call.req;
    auto& res = *call.res;
    auto& ident = call.ident;
    std::string err = std::move(call.err);
    // a transaction the handler left open has nobody to commit it - TODO 709
    if (ident.tx && ident.tx->abort_open()) {
        const std::string left = "the handler returned with a transaction open, so it was aborted";
        err = err.empty() ? left : err + "; " + left;
    }
    // a GET whose handler tried to write: nothing was written, so the leader runs it
    if (err.find("NOTLEADER") != std::string::npos && !res.is_completed()) {
        if (const auto refused = not_led_here(server->space); !refused.empty()) {
            to_leader(server, refused, spec, req, res);
            return;
        }
    }
    if (ident.sid_new && !ident.sid.empty()) {
        res.add_header("Set-Cookie",
                       "sid=" + ident.sid + "; Path=/; HttpOnly");
    }
    if (!err.empty()) {
        res.code = 500;
        res.body = err;
    }
    if (!spec.send.empty() && res.get_header_value("Content-Type").empty())
        res.set_header("Content-Type", spec.send);
    apply_cors(res, spec);
    if (!res.is_completed())
        res.end();
}

void handle_route(const std::shared_ptr<space_http>& server,
                  const barch::foreign::http_route& spec,
                  const crow::request& req, crow::response& res) {
    record_request(server, req);
    std::vector<barch::foreign::http_binding> params;
    if (spec.templated && !match_route(spec, req.url, params)) {
        // Crow only matched the literal prefix, so this is ours to refuse
        res.code = 404;
        res.body = "not found";
        apply_cors(res, spec);
        res.end();
        return;
    }
    auto verb = crow::method_name(req.method);
    if (verb == "HEAD")
        verb = "GET";
    const auto* method = find_method(spec, verb);
    if (!method && req.method == crow::HTTPMethod::Options && !spec.cors.empty()) {
        res.code = 204;
        apply_cors(res, spec);
        res.end();
        return;
    }
    if (!method) {
        res.code = 405;
        res.body = "method not allowed";
        apply_cors(res, spec);
        res.end();
        return;
    }
    if (!accept_ok(req, spec)) {
        res.code = 415;
        res.body = "unsupported media type";
        apply_cors(res, spec);
        res.end();
        return;
    }
    // a request that writes goes to the leader - TODO 687
    if (verb != "GET" && req.method != crow::HTTPMethod::Options) {
        if (const auto refused = not_led_here(server->space); !refused.empty()) {
            to_leader(server, refused, spec, req, res);
            return;
        }
    }
    auto slot = pop_vm(*server);
    if (!slot) {
        res.code = 503;
        res.body = "HTTP vm pool empty";
        apply_cors(res, spec);
        res.end();
        return;
    }
    struct put_back {
        space_http* s;
        std::shared_ptr<http_vm_slot> v;
        ~put_back() { push_vm(*s, std::move(v)); }
    } hold{server.get(), std::move(slot)};
    // before the reload below, which compiles with it too - see http_interface
    hold.v->vm.iface = http_interface(server->space);

    /*
     * A handler is compiled into each slot at HTTP START and called by reference, so
     * it never goes through the compiled cache and the epoch of DONE 234 would never
     * reach it - a rewritten resource function would be picked up by RESP callers and
     * not by the server. So a slot rebuilds its handlers when it finds the epoch has
     * moved, which is once per slot per change.
     *
     * Only the handlers. The routes Crow knows about were registered at START and a
     * running app cannot be re-routed, so a transport() that changes its route, its
     * verbs or its cors still needs a STOP and START. See TODO 244.
     *
     * A source that will not compile leaves the slot as it was and the epoch alone,
     * so the request is answered by the last code that worked and the next one tries
     * again. A broken save should not take a running server down with it.
     */
    if (hold.v->epoch != barch::functions::compile_epoch()) {
        auto want = barch::functions::compile_epoch();
        // which of *these* routes was published, not whether anything anywhere was -
        // a publish of an unrelated function must not rebuild this server's handlers
        bool any = false;
        const auto& canon = server->space->canonical();
        for (const auto& r : server->routes) {
            if (!is_resource_kind(r))
                continue;
            if (barch::functions::published_at(
                    barch::functions::compiled_key(canon, r.name)) > hold.v->epoch) {
                any = true;
                break;
            }
        }
        if (!any) {
            hold.v->epoch = want;               // caught up, nothing to do
        } else {
            // all of them into a map of their own first: the slot keeps answering
            // with the handlers it has until every route has loaded - TODO 560
            std::string reload_err;
            std::unordered_map<std::string, int> fresh;
            for (const auto& r : server->routes) {
                if (!is_resource_kind(r))
                    continue;
                std::string src;
                if (!barch::functions::source_in(server->space, r.name, src)) {
                    reload_err = r.name + ": no source";
                    break;
                }
                if (!load_resource_into(*hold.v, r.name, src, fresh, reload_err))
                    break;
            }
            if (reload_err.empty()) {
                release_methods(*hold.v, hold.v->methods);
                hold.v->methods = std::move(fresh);
                hold.v->epoch = want;
            } else {
                release_methods(*hold.v, fresh);
                barch::err({"HTTP could not reload", reload_err});
            }
        }
    }

    auto call = std::make_shared<http_pending>();
    call->server = server;
    call->slot = hold.v;
    call->spec = &spec;
    call->req = &req;
    call->res = &res;
    auto& ident = call->ident;
    ident.sid = cookie_value(req.get_header_value("Cookie"), "sid");
    if (!spec.user.empty()) {
        ident.user = spec.user;
        ident.pinned = true;
    } else if (!ident.sid.empty()) {
        ident.user = session_user(server->space, ident.sid);
    }
    if (ident.user.empty())
        ident.user = server->default_user.empty() ? "web" : server->default_user;
    ident.acl = acl_for_user(ident.user);
    ident.space = server->space;
    auto*& tls = barch::functions::http_ident_tls();
    auto* prev = tls;
    tls = &ident;
    struct drop_ident {
        barch::functions::http_ident** p;
        barch::functions::http_ident* was;
        ~drop_ident() { *p = was; }
    } drop{&tls, prev};

    auto it = hold.v->methods.find(spec.name + ":" + verb);
    if (it == hold.v->methods.end()) {
        call->err = "no handler on this vm";
        call->phase = http_pending::finished{};
    } else {
        barch::foreign::http_call hooks;
        hooks.resume = [call](std::function<void(bool)> segment) {
            resume_http(call, std::move(segment));
        };
        hooks.done = [call](std::string err) { http_done(call, std::move(err)); };
        hooks.stop = call->stop;
        barch::foreign::http_vm_start(hold.v->vm, it->second, &req, &res,
                                      spec.templated ? &params : nullptr,
                                      // the handler's header, within the space's cap,
                                      // like a stored function's - TODO 552
                                      spec.deadline_ms && server->space
                                          ? barch::foreign::function_limit(
                                                spec.deadline_ms,
                                                server->space->function_deadline(),
                                                server->space->function_deadline_max())
                                          : 0,
                                      std::move(hooks));
    }
    /*
     * Parked: the handler waits on I/O, and this thread and the slot go back to
     * other requests - TODO 911. The response stays open, and Crow keeps its
     * connection for it. The slot goes back on this io thread after Crow is done
     * with the response here: Crow sets a header on it once this returns, and the
     * call's resume may not touch it before then.
     */
    bool parked = false;
    bool refused = false;
    {
        barch::lock_guard g(server->calls_mu);
        if (std::holds_alternative<http_pending::first_running>(call->phase)) {
            parked = true;
            if (server->stopping) {
                // STOP has already counted what it waits for
                call->phase = http_pending::abandoned{};
                refused = true;
                call->stop->store(true);
            } else {
                call->phase = http_pending::parked{};
                server->calls.insert(call);
                ++server->owed;
            }
        }
    }
    if (parked) {
        auto slot = std::move(hold.v);
        if (refused) {
            // nothing reads req or res again, so the slot can go now
            push_vm(*server, std::move(slot));
            res.code = 503;
            res.body = "HTTP server stopping";
            res.end();
        } else {
            // Crow sets io_context on every request before its handler runs
            asio::post(*req.io_context, [server, slot = std::move(slot)]() mutable {
                push_vm(*server, std::move(slot));
            });
        }
        return;
    }
    finish_response(*call);
}

bool port_open(const std::string& bind, uint16_t port) {
    try {
        asio::io_context io;
        asio::ip::tcp::socket sock(io);
        std::string host = bind;
        if (host.empty() || host == "0.0.0.0" || host == "*" || host == "::")
            host = "127.0.0.1";
        asio::ip::tcp::endpoint ep(asio::ip::make_address(host), port);
        sock.connect(ep);
        return true;
    } catch (...) {
        return false;
    }
}

/*
 * Websocket routes - TODO 901.
 *
 * Each event calls the route's stored function as `call(event, id, data)`, through
 * call_as_async, as the user the socket was accepted as. A Luau and a WASM function
 * are called the same way. What open or message returns goes back on the socket: a
 * string as one frame, an array as a frame per item, nil as nothing. A frame goes
 * back binary when the one that caused it came in binary. A failed call closes the
 * socket with 1011.
 *
 * In a Raft space - TODO 902. A read-only function (`"write": false`) runs on any
 * member. A writing one runs only where the space is led. A log-mode function goes
 * through call_as_logged, so every member runs each event from the log, as a queue
 * handler does. It waits for the commit on the thread that pumps, which is Crow's
 * io thread for the first event, as an HTTP handler's write does. An effects-mode
 * one runs on the leader through call_as_async. On a follower such a socket is
 * closed at once with 1013, see ws_refusal. A call refused because this member no
 * longer leads closes with 1013 too, so the client knows to try again.
 */
constexpr uint16_t ws_try_again = 1013;

bool ws_not_led(const std::string& err) {
    return err.find("NOTLEADER") != std::string::npos || err.rfind("TRYAGAIN", 0) == 0;
}
/*
 * A socket's id, for the process. barch.ws.send names a socket by it, so an id must
 * not come back - TODO 909. A per-server count started at 1 again on each START, so
 * a push meant for a socket from before the restart reached a new one. A log-mode
 * function runs on every member too, and pushes there to the same id. A random
 * prefix keeps one member's ids apart from another's, short of a 1 in 2^21 match.
 * 21 bits and a 32 bit count stay under 2^53, so a Luau number holds an id whole.
 */
uint64_t new_ws_id() {
    static const uint64_t prefix = (uint64_t) (std::random_device{}() & 0x1fffffu) << 32;
    static std::atomic<uint32_t> count{0};
    return prefix | (uint64_t) ++count;
}

/** the peer a push may reach: open, not refused, not shut */
crow::websocket::connection* ws_target(ws_hub& hub, uint64_t id) {
    auto it = hub.peers.find(id);
    if (hub.closing || it == hub.peers.end() || !it->second.conn || it->second.shut ||
        !it->second.refused.empty())
        return nullptr;
    return it->second.conn;
}

void ws_answer(const std::shared_ptr<ws_hub>& hub, uint64_t id, const ws_event& ev,
               const std::string& call, bool ok, const Variable& out, const std::string& err) {
    std::lock_guard<std::recursive_mutex> g(hub->mu);
    auto it = hub->peers.find(id);
    if (hub->closing || it == hub->peers.end() || !it->second.conn || it->second.shut)
        return;
    auto* conn = it->second.conn;
    if (!ok || out.index() == var_error) {
        const std::string why = ok ? out.to_string() : err;
        if (ws_not_led(why)) {
            conn->close("not the leader: try again", ws_try_again);
            return;
        }
        barch::err({"websocket", call, ev.event, why});
        conn->close("handler failed", crow::websocket::CloseStatusCode::UnexpectedCondition);
        return;
    }
    auto send = [&](const std::string& frame) {
        if (ev.binary)
            conn->send_binary(frame);
        else
            conn->send_text(frame);
    };
    if (out.index() == var_null)
        return;
    if (out.is_aggregate()) {
        for (const auto& item : out.elements()) {
            Variable v(item.var);
            if (v.index() != var_null)
                send(v.to_string());
        }
        return;
    }
    send(out.to_string());
}

/*
 * Run the socket's queued events, one at a time. The caller has set `busy`.
 *
 * call_as_async may finish inline, on this thread, or later, on the function pool.
 * `state` says which came first, so an inline finish loops here instead of calling
 * back in, and a late one carries on from its own thread.
 */
void ws_pump(const std::shared_ptr<ws_hub>& hub, const barch::key_space_ptr& space,
             const std::string& call, uint64_t id) {
    for (;;) {
        ws_event ev;
        std::string user;
        {
            std::lock_guard<std::recursive_mutex> g(hub->mu);
            auto it = hub->peers.find(id);
            if (it == hub->peers.end())
                return;
            auto& peer = it->second;
            if (peer.queue.empty()) {
                peer.busy = false;
                if (peer.closed)
                    hub->peers.erase(it);
                return;
            }
            ev = std::move(peer.queue.front());
            peer.queue.pop_front();
            user = peer.user;
        }
        heap::vector<std::string> args;
        args.push_back(ev.event);
        args.push_back(std::to_string(id));
        args.push_back(ev.data);
        auto state = std::make_shared<std::atomic<int>>(0);
        auto done = [hub, space, call, id, ev, state](bool ok, Variable out, std::string err) {
            ws_answer(hub, id, ev, call, ok, out, err);
            if (state->exchange(2) == 1)
                ws_pump(hub, space, call, id);
        };
        try {
            if (space->has_raft() && barch::functions::replication_of(space, call)
                                         == barch::functions::replication::log) {
                Variable out;
                std::string err;
                const bool ok = barch::functions::call_as_logged(space, user, call, args, out, err);
                done(ok, std::move(out), std::move(err));
            } else {
                barch::functions::call_as_async(space, user, call, args, done);
            }
        } catch (const std::exception& e) {
            done(false, Variable{}, e.what());
        }
        if (state->exchange(1) == 2)
            continue;
        return;
    }
}

/** queue an event, and pump it unless a pump already owns the queue */
void ws_queue(const std::shared_ptr<ws_hub>& hub, const barch::key_space_ptr& space,
              const std::string& call, uint64_t id, ws_event ev) {
    {
        std::lock_guard<std::recursive_mutex> g(hub->mu);
        auto it = hub->peers.find(id);
        if (it == hub->peers.end())
            return;
        auto& peer = it->second;
        if (ev.event != "close" && peer.queue.size() >= ws_hub::max_queue) {
            // the handler can't keep up: refuse more rather than hold it all
            if (peer.conn && !hub->closing)
                peer.conn->close("too many queued messages",
                                 crow::websocket::CloseStatusCode::PolicyViolated);
            return;
        }
        peer.queue.push_back(std::move(ev));
        if (peer.busy)
            return;
        peer.busy = true;
    }
    ws_pump(hub, space, call, id);
}

/*
 * Why a socket on this member can't run `call`, as a close reason, or empty when
 * it can. A browser doesn't follow a redirect on a websocket handshake, and
 * refusing in onaccept only drops the connection, so the socket opens and the
 * reason says where the leader serves.
 */
std::string ws_refusal(const barch::key_space_ptr& space, const std::string& call,
                       const std::string& path) {
    if (!space || !space->has_raft()
        || barch::functions::replication_of(space, call) == barch::functions::replication::read_only)
        return {};
    const auto refused = not_led_here(space);
    if (refused.empty())
        return {};
    auto base = leader_base(space, refused);
    std::string why;
    if (base.rfind("https://", 0) == 0)
        why = "leader at wss://" + base.substr(8) + path;
    else if (base.rfind("http://", 0) == 0)
        why = "leader at ws://" + base.substr(7) + path;
    else
        why = refused;
    // a close frame's reason holds 123 bytes
    if (why.size() > 123)
        why.resize(123);
    return why;
}

uint64_t ws_id(crow::websocket::connection& conn) {
    return (uint64_t) (uintptr_t) conn.userdata();
}

void add_websocket_rule(const std::shared_ptr<space_http>& server,
                        const barch::foreign::http_route& spec) {
    // the hub, the space and the call, not the server: the server owns the app,
    // and the app owns these handlers
    auto hub = server->ws;
    auto space = server->space;
    const std::string call = spec.call;
    const std::string pinned = spec.user;
    const std::string fallback = server->default_user.empty() ? "web" : server->default_user;
    std::weak_ptr<space_http> weak = server;
    auto& rule = server->app->route_dynamic(spec.crow_route).websocket(server->app.get());
    if (spec.max_payload)
        rule.max_payload(spec.max_payload);
    rule.onaccept([hub, space, call, pinned, fallback, weak](const crow::request& req, void** ud) {
        if (auto s = weak.lock())
            record_request(s, req);
        // the same identity a resource route would run as
        std::string user = pinned;
        if (user.empty()) {
            const auto sid = cookie_value(req.get_header_value("Cookie"), "sid");
            if (!sid.empty())
                user = session_user(space, sid);
        }
        if (user.empty())
            user = fallback;
        // asked before the lock: on a follower it may ask the leader where it serves
        std::string refusal = ws_refusal(space, call, req.url);
        std::lock_guard<std::recursive_mutex> g(hub->mu);
        if (hub->closing)
            return false;
        const uint64_t id = new_ws_id();
        auto& peer = hub->peers[id];
        peer.user = std::move(user);
        peer.refused = std::move(refusal);
        *ud = (void*) (uintptr_t) id;
        return true;
    })
    .onopen([hub, space, call](crow::websocket::connection& conn) {
        const uint64_t id = ws_id(conn);
        {
            std::lock_guard<std::recursive_mutex> g(hub->mu);
            auto it = hub->peers.find(id);
            if (it == hub->peers.end())
                return;
            it->second.conn = &conn;
            // accepted before STOP but opened after its closes went out
            if (hub->closing) {
                it->second.refused = "server stopping";
                conn.close("server stopping", crow::websocket::CloseStatusCode::EndpointGoingAway);
                return;
            }
            if (!it->second.refused.empty()) {
                conn.close(it->second.refused, ws_try_again);
                return;
            }
        }
        ws_queue(hub, space, call, id, ws_event{"open", conn.get_remote_ip(), false});
    })
    .onmessage([hub, space, call](crow::websocket::connection& conn, const std::string& data,
                                  bool binary) {
        const uint64_t id = ws_id(conn);
        {
            std::lock_guard<std::recursive_mutex> g(hub->mu);
            auto it = hub->peers.find(id);
            if (it == hub->peers.end() || !it->second.refused.empty())
                return;
        }
        ws_queue(hub, space, call, id, ws_event{"message", data, binary});
    })
    .onclose([hub, space, call](crow::websocket::connection& conn, const std::string& reason,
                                uint16_t) {
        const uint64_t id = ws_id(conn);
        {
            // after this Crow may delete the connection, so nothing may reach it
            std::lock_guard<std::recursive_mutex> g(hub->mu);
            auto it = hub->peers.find(id);
            if (it == hub->peers.end())
                return;
            it->second.conn = nullptr;
            it->second.closed = true;
            hub->closed.notify_all();
            // it never opened as far as the function knows
            if (!it->second.refused.empty()) {
                hub->peers.erase(it);
                return;
            }
        }
        ws_queue(hub, space, call, id, ws_event{"close", reason, false});
    });
}

/*
 * Crow's stop closes only the sockets registered with add_websocket, and 1.2.1
 * registers none. So STOP closes them here, before the app stops, and sends nothing
 * after.
 *
 * Crow's close only queues the close frame on the socket's io thread. If the app
 * stops first, the frame is never written. Crow also never closes the socket:
 * only a peer's answer, or an error, ends a connection. So the client hangs.
 * STOP waits for the peers to answer, up to ws_stop_grace. A peer that doesn't
 * answer in time keeps its socket open until the process ends.
 */
constexpr auto ws_stop_grace = std::chrono::seconds(2);

void close_websockets(ws_hub& hub) {
    std::unique_lock<std::recursive_mutex> g(hub.mu);
    hub.closing = true;
    for (auto& [id, peer] : hub.peers) {
        if (peer.conn)
            peer.conn->close("server stopping", crow::websocket::CloseStatusCode::EndpointGoingAway);
    }
    hub.closed.wait_for(g, ws_stop_grace, [&hub] {
        for (auto& [id, peer] : hub.peers)
            if (peer.conn)
                return false;
        return true;
    });
}

void finish_stopped_server(std::shared_ptr<space_http> server) {
    if (!server)
        return;
    server->running.store(false);
    server->pool_cv.notify_all();
    if (server->app) {
        try {
            server->app->stop();
        } catch (...) {
        }
    }
    if (server->thread.joinable())
        server->thread.join();
    server->app.reset();
    server->routes.clear();
    std::vector<std::shared_ptr<http_vm_slot>> going;
    {
        barch::lock_guard g(server->pool_mu);
        going.swap(server->idle);
    }
    going.clear();
    std::lock_guard<std::recursive_mutex> g(server->ws->mu);
    server->ws->peers.clear();
}

std::string start_space_http(const barch::key_space_ptr& space,
                             const std::string& httpkey,
                             uint16_t port, std::string bind,
                             std::vector<std::string> keys,
                             std::vector<std::string>& reply, std::string& err) {
    auto canon = space->canonical();
    std::shared_ptr<space_http> stale;
    {
        barch::lock_guard g(http_mu);
        if (http_starting.count(canon)) {
            err = "HTTP start already in progress in this space";
            return err;
        }
        auto found = http_servers.find(canon);
        if (found != http_servers.end()) {
            // an entry whose server is not running is not a running server. STATUS
            // reads the same flag, and the two used to disagree - TODO 257
            if (found->second && found->second->running.load()) {
                err = "HTTP already running in this space";
                return err;
            }
            // detach and join outside http_mu so a joinable dead thread never terminates
            stale = std::move(found->second);
            http_servers.erase(found);
        }
        http_starting.insert(canon);
    }
    struct clear_starting {
        std::string canon;
        ~clear_starting() {
            barch::lock_guard g(http_mu);
            http_starting.erase(canon);
        }
    } starting_guard{canon};
    finish_stopped_server(std::move(stale));

    auto server = std::make_shared<space_http>();
    server->space = space;
    server->asked_key = httpkey;
    server->asked_port = port;
    server->asked_bind = bind;
    uint64_t deadline = space->function_deadline();
    auto slot0 = make_vm_slot(space, deadline, server->luau_bytes);

    std::vector<std::string> want = keys;
    if (!httpkey.empty()) {
        std::string source;
        barch::foreign::http_route conf;
        if (!barch::functions::source_in(space, httpkey, source)) {
            err = "no such function '" + httpkey + "'";
            return err;
        }
        if (!barch::foreign::http_vm_load(slot0->vm, httpkey, source, conf, err))
            return err;
        if (!conf.has_transport) {
            err = "'" + httpkey + "' has no service()";
            return err;
        }
        if (is_resource_kind(conf)) {
            err = "'" + httpkey + "' is kind=resource, not http";
            return err;
        }
        if (port == 0 && conf.port)
            port = conf.port;
        if (!conf.user.empty())
            server->default_user = conf.user;
        if (bind.empty() && !conf.bind.empty())
            bind = conf.bind;
        if (server->ssl_proto.empty() && !conf.ssl_proto.empty())
            server->ssl_proto = conf.ssl_proto;
        if (want.empty())
            want = conf.extra_keys;
        server->routes.push_back(std::move(conf));
    }

    if (want.empty() && httpkey.empty()) {
        auto n = barch::functions::names(space);
        want.assign(n.begin(), n.end());
    }

    std::unordered_set<std::string> seen;
    for (const auto& r : server->routes)
        seen.insert(r.name);
    std::vector<std::string> extra;
    for (const auto& n : want) {
        auto folded = fold_name(n);
        if (seen.insert(folded).second)
            extra.push_back(folded);
    }
    // extra_keys on loaded routes
    for (const auto& r : server->routes) {
        for (const auto& n : r.extra_keys) {
            if (seen.insert(n).second)
                extra.push_back(n);
        }
    }

    std::string ssl_cert, ssl_key, ssl_proto;
    for (const auto& r : server->routes) {
        if (ssl_cert.empty() && !r.ssl_cert.empty())
            ssl_cert = r.ssl_cert;
        if (ssl_key.empty() && !r.ssl_key.empty())
            ssl_key = r.ssl_key;
        if (ssl_proto.empty() && !r.ssl_proto.empty())
            ssl_proto = r.ssl_proto;
        if (port == 0 && r.port)
            port = r.port;
        if (bind.empty() && !r.bind.empty())
            bind = r.bind;
    }

    for (size_t i = 0; i < extra.size(); ++i) {
        const auto name = extra[i];
        std::string source;
        if (!barch::functions::source_in(space, name, source))
            continue;
        barch::foreign::http_route spec;
        std::string load_err;
        if (!load_route_spec(*slot0, name, source, spec, load_err)) {
            err = name + ": " + load_err;
            return err;
        }
        if (!spec.has_transport)
            continue;
        if (is_http_kind(spec)) {
            if (ssl_cert.empty() && !spec.ssl_cert.empty())
                ssl_cert = spec.ssl_cert;
            if (ssl_key.empty() && !spec.ssl_key.empty())
                ssl_key = spec.ssl_key;
            if (ssl_proto.empty() && !spec.ssl_proto.empty())
                ssl_proto = spec.ssl_proto;
            if (port == 0 && spec.port)
                port = spec.port;
            if (bind.empty() && !spec.bind.empty())
                bind = spec.bind;
            for (const auto& n : spec.extra_keys) {
                if (seen.insert(n).second)
                    extra.push_back(n);
            }
            continue;
        }
        if (!is_route_kind(spec))
            continue;
        if (ssl_cert.empty() && !spec.ssl_cert.empty())
            ssl_cert = spec.ssl_cert;
        if (ssl_key.empty() && !spec.ssl_key.empty())
            ssl_key = spec.ssl_key;
        if (ssl_proto.empty() && !spec.ssl_proto.empty())
            ssl_proto = spec.ssl_proto;
        if (port == 0 && spec.port)
            port = spec.port;
        if (bind.empty() && !spec.bind.empty())
            bind = spec.bind;
        for (const auto& n : spec.extra_keys) {
            if (seen.insert(n).second)
                extra.push_back(n);
        }
        server->routes.push_back(std::move(spec));
    }

    for (auto& r : server->routes) {
        if (!is_websocket_kind(r))
            continue;
        r.call = r.call.empty() ? r.name : fold_name(r.call);
    }

    std::vector<barch::foreign::http_route> live;
    live.reserve(server->routes.size());
    for (auto& r : server->routes) {
        if (is_route_kind(r))
            live.push_back(std::move(r));
    }
    server->routes = std::move(live);
    if (server->routes.empty()) {
        err = "no HTTP functions";
        return err;
    }

    std::unordered_map<std::string, std::string> sources;
    for (const auto& r : server->routes) {
        // a files route is answered in C++ and a websocket one by a stored
        // function, so neither has a handler to load into a VM
        if (!is_resource_kind(r))
            continue;
        std::string src;
        if (!barch::functions::source_in(space, r.name, src)) {
            err = "no source for '" + r.name + "'";
            return err;
        }
        sources[r.name] = std::move(src);
        for (const auto& m : r.methods)
            slot0->methods[r.name + ":" + m.verb] = m.fn_ref;
    }

    unsigned pool = std::thread::hardware_concurrency();
    if (pool < 2)
        pool = 2;
    if (pool > 8)
        pool = 8;
    slot0->epoch = barch::functions::compile_epoch();
    {
        barch::lock_guard g(server->pool_mu);
        server->pool_size = pool;
        server->idle.push_back(std::move(slot0));
    }
    for (unsigned i = 1; i < pool; ++i) {
        auto slot = make_vm_slot(space, deadline, server->luau_bytes);
        for (const auto& r : server->routes) {
            if (!is_resource_kind(r))
                continue;
            std::string load_err;
            if (!load_resource_into(*slot, r.name, sources[r.name], slot->methods, load_err)) {
                err = r.name + ": " + load_err;
                return err;
            }
        }
        slot->epoch = barch::functions::compile_epoch();
        barch::lock_guard g(server->pool_mu);
        server->idle.push_back(std::move(slot));
    }

    if (port == 0)
        port = 18080;
    if (bind.empty())
        bind = "0.0.0.0";
    server->port = port;
    server->bind = bind;
    server->ssl_proto = ssl_proto;
    server->ssl_cert = ssl_cert;
    server->ssl_key = ssl_key;

    server->app = std::make_unique<crow::SimpleApp>();
    // one global in crow, read by every running server's threads: set once, by
    // the first server, before any of those threads exist - TODO 547
    static std::once_flag crow_level;
    std::call_once(crow_level, [&]() { server->app->loglevel(crow::LogLevel::Warning); });
    server->app->signal_clear();
    server->app->concurrency((uint16_t) pool);
    server->app->timeout(30);
    server->app->server_name("barch");

    for (auto& spec : server->routes) {
        if (!parse_route(spec, err))
            return err;
    }
    for (const auto& spec : server->routes) {
        if (is_websocket_kind(spec)) {
            add_websocket_rule(server, spec);
            continue;
        }
        auto& rule = server->app->route_dynamic(spec.crow_route);
        rule.methods(crow::HTTPMethod::Get, crow::HTTPMethod::Post, crow::HTTPMethod::Put,
                     crow::HTTPMethod::Delete, crow::HTTPMethod::Patch,
                     crow::HTTPMethod::Options, crow::HTTPMethod::Head);
        const bool files = is_files_kind(spec);
        std::weak_ptr<space_http> weak_server = server;
        if (spec.templated) {
            // the `<path>` argument is only there because Crow insists the
            // handler's arity match the rule's; the matching itself works off
            // req.url, which is the same text with the prefix still on it
            rule([weak_server, spec, files](const crow::request& req, crow::response& res, std::string) {
                auto s = weak_server.lock();
                if (!s) { res.code = 503; res.end(); return; }
                if (files) handle_file(s, spec, req, res);
                else handle_route(s, spec, req, res);
            });
        } else {
            rule([weak_server, spec, files](const crow::request& req, crow::response& res) {
                auto s = weak_server.lock();
                if (!s) { res.code = 503; res.end(); return; }
                if (files) handle_file(s, spec, req, res);
                else handle_route(s, spec, req, res);
            });
        }
        /*
         * A files route that declares an index needs the bare prefix as well.
         * Crow's `<path>` has to match at least one character - which is right,
         * /notes/{id} should not answer for /notes - so /browser and /browser/
         * reach no rule at all and Crow answers 404 before any of this is
         * consulted. Both spellings get their own rule, and file_path_for turns
         * an empty remainder into the index. See TODO 253.
         */
        if (files && !spec.index.empty() && spec.wild_tail) {
            std::string prefix = spec.crow_route;
            auto at = prefix.rfind("/<path>");
            if (at != std::string::npos && at > 0) {
                /*
                 * With the trailing slash, which is the useful direction: Crow
                 * registers a rule ending in `/` and adds a redirect to it from
                 * the bare form, so /browser answers 301 to /browser/ and both
                 * work. Registering the bare form instead takes the name and
                 * makes the slashed one a 404, and registering both is refused
                 * with "handler already exists".
                 */
                auto& entry = server->app->route_dynamic(prefix.substr(0, at) + "/");
                entry.methods(crow::HTTPMethod::Get, crow::HTTPMethod::Head);
                entry([weak_server, spec](const crow::request& req, crow::response& res) {
                    auto s = weak_server.lock();
                    if (!s) { res.code = 503; res.end(); return; }
                    handle_file(s, spec, req, res);
                });
            }
        }
    }

#ifdef CROW_ENABLE_SSL
    if (!server->ssl_cert.empty()) {
        try {
            if (server->ssl_cert.find("-----BEGIN") != std::string::npos) {
                asio::ssl::context ctx(asio::ssl::context::tls_server);
                ctx.set_options(asio::ssl::context::default_workarounds |
                                asio::ssl::context::no_sslv2 | asio::ssl::context::no_sslv3);
                ctx.use_certificate_chain(asio::buffer(server->ssl_cert));
                if (!server->ssl_key.empty())
                    ctx.use_private_key(asio::buffer(server->ssl_key), asio::ssl::context::pem);
                server->app->ssl(std::move(ctx));
            } else if (server->ssl_key.empty()) {
                server->app->ssl_file(server->ssl_cert);
            } else {
                server->app->ssl_file(server->ssl_cert, server->ssl_key);
            }
        } catch (const std::exception& e) {
            err = std::string("HTTP ssl: ") + e.what();
            return err;
        }
    } else if (!ssl_proto.empty()) {
        err = "ssl.proto set but ssl.cert is empty";
        return err;
    }
#else
    if (!ssl_cert.empty() || !ssl_proto.empty()) {
        err = "HTTP ssl is not built";
        return err;
    }
#endif

    try {
        server->app->bindaddr(bind).port(port);
    } catch (const std::exception& e) {
        err = e.what();
        return err;
    }

    server->running.store(true);
    server->thread = std::thread([server] {
        try {
            server->app->run();
        } catch (const std::exception& e) {
            server->set_fail(e.what());
        }
        server->running.store(false);
        server->pool_cv.notify_all();
    });

    bool up = false;
    for (int i = 0; i < 100; ++i) {
        if (!server->get_fail().empty())
            break;
        if (port_open(bind, port)) {
            up = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    /*
     * `port_open` says something is listening, not that it is us - a socket left by
     * anything else answers the same way. So the run thread gets a moment to report
     * a bind failure, and that is believed over the probe.
     */
    if (up && server->get_fail().empty()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        if (!server->get_fail().empty())
            up = false;
    }
    /*
     * The probe and the sleeps order nothing. The port opens before run() has
     * built Crow's server and its io contexts, and HTTP STOP reads both. Crow's
     * start handshake takes a mutex on both sides, so after it a STOP sees what
     * run() built. The bound only decides how long a failure takes to show -
     * TODO 1053.
     */
    if (up && server->get_fail().empty() &&
        server->app->wait_for_server_start(std::chrono::seconds(30)) == std::cv_status::timeout)
        up = false;
    std::string fail_msg = server->get_fail();
    if (!up || !fail_msg.empty()) {
        finish_stopped_server(server);
        err = fail_msg.empty() ? "HTTP server failed to start" : fail_msg;
        return err;
    }

    {
        barch::lock_guard g(http_mu);
        http_servers[canon] = server;
    }

    reply.push_back("port=" + std::to_string(port));
    reply.push_back("bind=" + bind);
    reply.push_back(ssl_line(ssl_cert, ssl_proto));
    for (const auto& r : server->routes) {
        std::string line = r.name + " " + r.route;
        for (size_t i = 0; i < r.methods.size(); ++i) {
            line += (i == 0 ? " " : ",");
            line += r.methods[i].verb;
        }
        if (is_websocket_kind(r))
            line += " websocket call=" + r.call;
        // a files route reading another space says which - TODO 371
        if (!r.space.empty())
            line += " space=" + r.space;
        reply.push_back(std::move(line));
    }
    return {};
}

int status_space_http(caller& call, const barch::key_space_ptr& space) {
    std::shared_ptr<space_http> server;
    {
        barch::lock_guard g(http_mu);
        auto it = http_servers.find(space->canonical());
        if (it != http_servers.end())
            server = it->second;
    }
    if (!server || !server->running.load())
        return call.push_simple("stopped");
    // read both under the one lock, so the pair adds up to the pool
    size_t idle = 0;
    size_t pool_size = 0;
    {
        barch::lock_guard g(server->pool_mu);
        idle = server->idle.size();
        pool_size = server->pool_size;
    }
    size_t executing = pool_size > idle ? pool_size - idle : 0;
    size_t parked = 0;
    {
        barch::lock_guard g(server->calls_mu);
        parked = server->owed;
    }
    call.start_array();
    call.push_string("port=" + std::to_string(server->port));
    call.push_string("bind=" + server->bind);
    call.push_string(ssl_line(server->ssl_cert, server->ssl_proto));
    call.push_string("vms=" + std::to_string(pool_size));
    call.push_string("executing=" + std::to_string(executing));
    call.push_string("idle=" + std::to_string(idle));
    // handler calls waiting on I/O, which hold no slot - TODO 911
    call.push_string("parked=" + std::to_string(parked));
    call.push_string("luau_bytes=" + std::to_string(server->luau_bytes->load()));
    for (const auto& r : server->routes) {
        std::string line = r.name + " " + r.route;
        for (size_t i = 0; i < r.methods.size(); ++i) {
            line += (i == 0 ? " " : ",");
            line += r.methods[i].verb;
        }
        if (is_websocket_kind(r))
            line += " websocket call=" + r.call;
        // a files route reading another space says which - TODO 371
        if (!r.space.empty())
            line += " space=" + r.space;
        call.push_string(line);
    }
    return call.end_array();
}

#endif

} // namespace

namespace barch {

void stop_http_server(const std::string& space) {
#ifdef BARCH_HAS_CROW
    std::shared_ptr<space_http> server;
    {
        barch::lock_guard g(http_mu);
        auto it = http_servers.find(space);
        if (it == http_servers.end())
            return;
        server = std::move(it->second);
        http_servers.erase(it);
    }
    if (server) {
        server->running.store(false);
        server->pool_cv.notify_all();
        /*
         * The parked handler calls first - TODO 911. Each one waiting is answered
         * 503 on its io thread, and one running a segment is answered as that
         * segment ends. The app stops once every response has ended: after that,
         * nothing posted to its io threads runs, and a connection left with an open
         * response would hold on to it for good.
         */
        std::vector<std::shared_ptr<http_pending>> waiting;
        {
            barch::lock_guard g(server->calls_mu);
            server->stopping = true;
            for (const auto& c : server->calls) {
                if (!std::holds_alternative<http_pending::parked>(c->phase))
                    continue;
                c->phase = http_pending::abandoned{};
                c->stop->store(true);
                waiting.push_back(c);
            }
        }
        for (const auto& c : waiting)
            answer_stopping(c);
        waiting.clear();
        {
            barch::unique_lock g(server->calls_mu);
            while (server->owed != 0)
                server->calls_cv.wait(g.std_lock());
        }
        close_websockets(*server->ws);
        if (server->app) {
            try {
                server->app->stop();
            } catch (...) {
            }
        }
    }
    if (server && server->thread.joinable())
        server->thread.join();
    /*
     * The app has to be destroyed here, and not left to the shared_ptr going out of
     * scope, because it cannot go out of scope: every route handler is a lambda
     * capturing this same shared_ptr, the app owns the handlers, and the server owns
     * the app. That cycle kept the whole thing alive after a STOP, and with it the
     * listening socket - so the port went on accepting connections that nothing
     * would ever answer, and the next START saw the port open, decided it had come
     * up, and stored a server whose own bind had failed. See TODO 257.
     *
     * Destroying the app drops the handlers, which drops their references, which is
     * what lets the rest of it go.
     */
    if (server) {
        server->app.reset();
        server->routes.clear();
        std::vector<std::shared_ptr<http_vm_slot>> going;   // freed outside the lock
        {
            barch::lock_guard g(server->pool_mu);
            going.swap(server->idle);
        }
        going.clear();
        // a handler still running finds its socket gone and sends nothing
        std::lock_guard<std::recursive_mutex> g(server->ws->mu);
        server->ws->peers.clear();
    }
#else
    (void) space;
#endif
}

std::string ensure_http_server(const key_space_ptr& space, const std::string& key,
                               uint16_t port, const std::string& bind, bool& started) {
    started = false;
#ifdef BARCH_HAS_CROW
    if (!barch::foreign::luau_available())
        return "luau not built";
    auto canon = space->canonical();
    auto folded = fold_name(key);
    {
        barch::lock_guard g(http_mu);
        auto it = http_servers.find(canon);
        if (it != http_servers.end() && it->second && it->second->running.load() &&
            it->second->asked_key == folded && it->second->asked_port == port &&
            it->second->asked_bind == bind)
            return {};
    }
    // a different request, or one that is not running: what STOP then START would do
    stop_http_server(canon);
    std::vector<std::string> reply;
    std::string err;
    start_space_http(space, folded, port, bind, {}, reply, err);
    started = err.empty();
    return err;
#else
    (void) space; (void) key; (void) port; (void) bind;
    return "HTTP is not built";
#endif
}

namespace {
/** a websocket id is digits, as the open event gave it */
bool ws_parse_id(const std::string& text, uint64_t& id, std::string& err) {
    id = 0;
    if (text.empty() || text.size() > 16) {
        err = "not a websocket id: '" + text.substr(0, 32) + "'";
        return false;
    }
    for (char c : text) {
        if (c < '0' || c > '9') {
            err = "not a websocket id: '" + text.substr(0, 32) + "'";
            return false;
        }
        id = id * 10 + (uint64_t) (c - '0');
    }
    return true;
}

#ifdef BARCH_HAS_CROW
/** this space's sockets, if it serves HTTP */
std::shared_ptr<ws_hub> ws_hub_of(const key_space_ptr& space) {
    barch::lock_guard g(http_mu);
    auto it = http_servers.find(space->canonical());
    if (it == http_servers.end() || !it->second)
        return nullptr;
    return it->second->ws;
}
#endif
}

int ws_send(const key_space_ptr& space, const std::string& id_text, const std::string& data,
            bool binary, std::string& err) {
    uint64_t id;
    if (!ws_parse_id(id_text, id, err))
        return -1;
#ifdef BARCH_HAS_CROW
    auto hub = space ? ws_hub_of(space) : nullptr;
    if (!hub)
        return 0;
    std::lock_guard<std::recursive_mutex> g(hub->mu);
    auto* conn = ws_target(*hub, id);
    if (!conn)
        return 0;
    if (binary)
        conn->send_binary(data);
    else
        conn->send_text(data);
    return 1;
#else
    (void) space; (void) data; (void) binary;
    return 0;
#endif
}

int ws_close(const key_space_ptr& space, const std::string& id_text, int code,
             const std::string& reason, std::string& err) {
    uint64_t id;
    if (!ws_parse_id(id_text, id, err))
        return -1;
    // what a server may send: 1004-1006 and 1015 are reserved, 1012-1014 are IANA's
    if (!((code >= 1000 && code <= 1003) || (code >= 1007 && code <= 1014) ||
          (code >= 3000 && code <= 4999))) {
        err = "not a close code a server may send: " + std::to_string(code);
        return -1;
    }
    if (reason.size() > 123) {
        err = "a close reason holds 123 bytes, not " + std::to_string(reason.size());
        return -1;
    }
#ifdef BARCH_HAS_CROW
    auto hub = space ? ws_hub_of(space) : nullptr;
    if (!hub)
        return 0;
    std::lock_guard<std::recursive_mutex> g(hub->mu);
    auto* conn = ws_target(*hub, id);
    if (!conn)
        return 0;
    hub->peers[id].shut = true;
    conn->close(reason, (uint16_t) code);
    return 1;
#else
    (void) space;
    return 0;
#endif
}

void stop_http_servers() {
#ifdef BARCH_HAS_CROW
    std::vector<std::string> names;
    {
        barch::lock_guard g(http_mu);
        names.reserve(http_servers.size());
        for (const auto& e : http_servers)
            names.push_back(e.first);
    }
    for (const auto& n : names)
        stop_http_server(n);
#endif
}

}

extern "C" {

/* HTTP START [key] [port] [bind] | STOP | STATUS
 *
 * START looks at stored functions' transport() tables and runs a Crow
 * thread for this space. A named key is the config function: its table
 * can set port/bind/ssl and list other keys. Without a key, every
 * function in the space is asked. Keys with no transport() stay ordinary
 * stored functions.
 */
int HTTP(caller& call, const arg_t& argv) {
    if (argv.size() < 2)
        return call.wrong_arity();
    std::string sub = fold_name(as_text(argv[1]));
#ifndef BARCH_HAS_CROW
    (void) call;
    return call.push_error("HTTP is not built");
#else
    if (sub == "STOP") {
        if (argv.size() != 2)
            return call.wrong_arity();
        barch::stop_http_server(call.kspace()->canonical());
        return call.push_simple("OK");
    }
    if (sub == "STATUS") {
        if (argv.size() != 2)
            return call.wrong_arity();
        return status_space_http(call, call.kspace());
    }
    if (sub != "START")
        return call.push_error("HTTP START [key] [port] [bind]|STOP|STATUS");

    std::string httpkey;
    uint16_t port = 0;
    std::string bind;
    std::vector<std::string> keys;
    size_t i = 2;
    if (i < argv.size() && !is_port_arg(argv[i])) {
        httpkey = fold_name(as_text(argv[i]));
        ++i;
    }
    if (i < argv.size() && is_port_arg(argv[i])) {
        if (!parse_port(as_text(argv[i]), port))
            return call.push_error("HTTP port must be between 1 and 65535");
        ++i;
    }
    if (i < argv.size()) {
        std::string a = as_text(argv[i]);
        if (a.find('.') != std::string::npos || a.find(':') != std::string::npos ||
            a == "*" || a == "localhost") {
            bind = a;
            ++i;
        }
    }
    for (; i < argv.size(); ++i)
        keys.push_back(fold_name(as_text(argv[i])));

    if (!barch::foreign::luau_available())
        return call.push_error("luau not built");

    std::vector<std::string> reply;
    std::string err;
    start_space_http(call.kspace(), httpkey, port, bind, keys, reply, err);
    if (!err.empty())
        return call.push_error(err.c_str());
    call.start_array();
    for (const auto& line : reply)
        call.push_string(line);
    return call.end_array();
#endif
}

}

void register_http_api(function_map& r) {
    r["HTTP"] = {::HTTP, {"write", "data", "function", "admin"}};
}
