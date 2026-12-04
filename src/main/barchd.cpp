//
// barchd - barch as a program, with a RESP listener and no python in the process.
//
// The two other ways barch runs are a python extension the tests import and a valkey
// module. Both do the same start-up in their own idiom: ValkeyModule_OnLoad in
// src/barch.cpp, and the %init block in src/barch.i. This is that sequence written out
// once more, for a plain server: configuration from the environment and the command
// line, the function watcher if one is configured, the default key space, then the
// listener - and a signal handler that saves and stops rather than being killed
// mid-write. See TODO 237.
//
// Nothing here may call ValkeyModule_*. Those are function pointers a module server
// fills in, and outside one they are null - which is why register_valkey_configuration
// is in OnLoad and not in the shared start-up.
//
#include <atomic>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <unistd.h>

#include <version.h>

#include "configuration.h"
#include "repl_api.h"
#include "sastam.h"
#include "traffic.h"
#include "constants.h"
#include "cron.h"
#include "queue_service.h"
#include "fs_api.h"
#include "function_sync.h"
#include "git_repos.h"
#include "logger.h"
#include "module.h"
#include "rpc/server.h"
#include "swig_api.h"
#include "data_dir.h"
#include "key_space.h"
#include "cluster_hooks.h"
#include "crash_report.h"

namespace {

std::mutex stop_mu;
std::condition_variable stop_cv;
std::atomic<int> stop_signal{0};

void on_signal(int sig) {
    // async-signal-safe: set a flag and wake the main thread, nothing else. Logging or
    // saving from inside a handler is how a shutdown turns into a deadlock
    stop_signal.store(sig, std::memory_order_release);
    stop_cv.notify_all();
}

void usage(const char* argv0) {
    std::cout <<
        "barch " BARCH_PROJECT_VERSION " (built " << barch::build_time() << ")\n"
        "\n"
        "usage: " << argv0 << " [options]\n"
        "\n"
        "  -p, --port N          listen on this port (default " << barch::get_server_port() << ")\n"
        "  -b, --bind ADDR       listen on this address (default "
                                 << (barch::get_server_binding().empty()
                                     ? std::string("0.0.0.0")
                                     : barch::get_server_binding()) << ")\n"
        "                        A path with a / in it is a Unix socket. It takes no\n"
        "                        port: leave --port out or make it 0\n"
        "      --dir PATH        work here; barch writes its shards to the working\n"
        "                        directory, so this is where the data lives\n"
        "  -c, --config K=V      set a configuration value, repeatable. The same names\n"
        "                        CONFIG SET takes\n"
        "      --load-fs PATH[:ROOT][@SPACE] import a directory as the file store\n"
        "                        before listening, under ROOT (default /) and into\n"
        "                        SPACE (default the unnamed one). What LOADFS does\n"
        "      --load-keys PATH[:PREFIX][@SPACE] import a directory as keys and\n"
        "                        stored functions before listening. What LOADKEYS does\n"
        "  -g, --from-git URL [SETTING=VALUE ...] install a git repository before\n"
        "                        listening, repeatable. The settings are the ones under\n"
        "                        git/repositories/<name>/ - branch, pull, ms, space, as,\n"
        "                        dir, ssh_key, user and so on - plus name=, which otherwise is\n"
        "                        taken from the URL. asynch defaults to off here, so the\n"
        "                        checkout is in place before the first request and a\n"
        "                        failed clone stops the start; asynch=on lets it happen\n"
        "                        in the background. The settings are saved in the\n"
        "                        configuration space, so the repository stays after the\n"
        "                        option is dropped\n"
        "      --no-save-on-exit exit without saving on SIGINT or SIGTERM\n"
        "  -v, --version         print the version and exit\n"
        "  -h, --help            this\n"
        "\n"
        "Every setting also reads BARCH_<NAME> from the environment - BARCH_MAX_MEMORY_BYTES\n"
        "for max_memory_bytes. The environment is applied first and --config overrides it.\n";
}

/** the value after an option, whether it was written --opt=value or --opt value */
bool take_value(int argc, char** argv, int& i, const char* eq, std::string& out) {
    if (eq) {
        out = eq + 1;
        return !out.empty();
    }
    if (i + 1 >= argc)
        return false;
    out = argv[++i];
    return true;
}

/** one -g: the URL and the settings that followed it on the command line */
struct git_spec {
    std::string url;
    std::vector<std::pair<std::string, std::string>> settings;
    std::string name;
};

/**
 * A repository name from its URL: the last path part without `.git`, with anything
 * that is not a letter, digit, `_`, `.` or `-` turned into `_`. Always the same for
 * the same URL, because the name is part of the configuration keys and a restart has
 * to land on the repository it wrote last time.
 */
std::string repo_name_of(std::string url) {
    while (!url.empty() && (url.back() == '/' || url.back() == '\\'))
        url.pop_back();
#ifdef _WIN32
    // a local path there is C:\repos\app, and the drive's colon isn't where it ends
    auto cut = url.find_last_of("/\\:");
#else
    auto cut = url.find_last_of("/:");
#endif
    if (cut != std::string::npos)
        url = url.substr(cut + 1);
    if (url.size() > 4 && url.compare(url.size() - 4, 4, ".git") == 0)
        url.resize(url.size() - 4);
    for (auto& c : url) {
        if (!isalnum((unsigned char) c) && c != '_' && c != '.' && c != '-')
            c = '_';
    }
    return url.empty() || url == "." || url == ".." ? std::string("repo") : url;
}

}

int main(int argc, char** argv) {
    // a crash says what and where in the log, rather than nothing - TODO 646
    barch::install_crash_report();
    barch::crash_if_asked();
    std::string port;
    std::string bind;
    std::string dir;
    std::vector<std::string> settings;
    std::vector<std::string> load_fs;
    std::vector<std::string> load_keys;
    std::vector<git_spec> from_git;
    bool save_on_exit = true;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        const char* eq = std::strchr(argv[i], '=');
        std::string name = eq ? arg.substr(0, eq - argv[i]) : arg;
        std::string value;

        if (name == "-h" || name == "--help") {
            usage(argv[0]);
            return 0;
        }
        if (name == "-v" || name == "--version") {
            std::cout << BARCH_PROJECT_VERSION << " (built " << barch::build_time() << ")\n";
            return 0;
        }
        if (name == "--no-save-on-exit") {
            save_on_exit = false;
            continue;
        }
        if (name == "--load-fs" || name == "--load-keys") {
            std::string spec;
            if (!take_value(argc, argv, i, eq, spec)) {
                std::cerr << argv[0] << ": " << name << " wants a path\n";
                return 2;
            }
            (name == "--load-fs" ? load_fs : load_keys).push_back(spec);
            continue;
        }
        if (name == "-g" || name == "--from-git") {
            git_spec spec;
            if (!take_value(argc, argv, i, eq, spec.url) || spec.url.empty() ||
                spec.url[0] == '-') {
                std::cerr << argv[0] << ": " << name << " wants a repository URL\n";
                return 2;
            }
            // what follows without a dash and is a repository setting belongs to this
            // one; anything else is left for the loop to call an unknown option
            while (i + 1 < argc && argv[i + 1][0] != '-') {
                std::string tok = argv[i + 1];
                auto at = tok.find('=');
                if (at == std::string::npos)
                    break;
                auto key = tok.substr(0, at);
                if (key == "url") {
                    std::cerr << argv[0] << ": " << name << " takes the URL first, not url=\n";
                    return 2;
                }
                if (key != "name" && !barch::check_repo_setting(key, "").empty())
                    break;
                ++i;
                if (key == "name")
                    spec.name = tok.substr(at + 1);
                else
                    spec.settings.emplace_back(key, tok.substr(at + 1));
            }
            from_git.push_back(std::move(spec));
            continue;
        }
        bool ok = true;
        if (name == "-p" || name == "--port")        ok = take_value(argc, argv, i, eq, port);
        else if (name == "-b" || name == "--bind")   ok = take_value(argc, argv, i, eq, bind);
        else if (name == "--dir")                    ok = take_value(argc, argv, i, eq, dir);
        else if (name == "-c" || name == "--config") {
            ok = take_value(argc, argv, i, eq, value);
            if (ok) settings.push_back(value);
        } else {
            std::cerr << argv[0] << ": unknown option '" << arg << "'\n";
            usage(argv[0]);
            return 2;
        }
        if (!ok) {
            std::cerr << argv[0] << ": " << name << " wants a value\n";
            return 2;
        }
    }

    // before anything reads a key space, since that is what fixes the data location
    if (!dir.empty() && ::chdir(dir.c_str()) != 0) {
        std::cerr << argv[0] << ": cannot work in '" << dir << "': "
                  << std::strerror(errno) << "\n";
        return 1;
    }
    // and that's where the data stays, wherever the working directory goes - TODO 526
    barch::pin_data_dir();
    // and nobody else's: a second process here overwrites this one's saves - TODO 571
    if (std::string why; !barch::data_dir_held(why)) {
        std::cerr << argv[0] << ": " << why << "\n";
        return 1;
    }

    // the environment first and the command line second, so an explicit --config wins
    // over an exported one - the same order the valkey module uses for its config file
    barch::apply_environment_configuration();
    for (const auto& kv : settings) {
        auto at = kv.find('=');
        if (at == std::string::npos) {
            std::cerr << argv[0] << ": --config wants name=value, got '" << kv << "'\n";
            return 2;
        }
        auto name = kv.substr(0, at);
        auto value = kv.substr(at + 1);
        if (barch::set_configuration_value(name, value) != 0) {
            std::cerr << argv[0] << ": cannot set " << name << " to '" << value << "'\n";
            return 2;
        }
    }
    /*
     * Recorded through the configuration like everything else, so `CONFIG GET
     * server_port` reports the port this process is actually on. That used to start
     * a server as a side effect - setting `server_port` restarted the listener on a
     * thread of its own - which is why these two were kept local. They are recorded
     * and not acted on now; TODO 241 has the rest of it.
     */
    /*
     * A binding with a '/' in it is a Unix socket path, and the binding setting turns
     * the port to 0 for it. Port 0 is how START and the docs ask for a socket, so it
     * is taken here too, but only with a path - TODO 1023. A real port with a path
     * is refused rather than dropped.
     */
    const bool socket_path =
        (bind.empty() ? barch::get_server_binding() : bind).find('/') != std::string::npos;
    if (!port.empty()) {
        auto n = strtoul(port.c_str(), nullptr, 10);
        if (port.find_first_not_of("0123456789") != std::string::npos || n > 65535) {
            std::cerr << argv[0] << ": bad port '" << port << "'\n";
            return 2;
        }
        if (n == 0 && !socket_path) {
            std::cerr << argv[0] << ": port 0 is for a Unix socket; give --bind a path\n";
            return 2;
        }
        if (n != 0 && socket_path) {
            std::cerr << argv[0] << ": a socket path takes no port; leave --port out or make it 0\n";
            return 2;
        }
        if (n != 0 && barch::set_configuration_value("server_port", port, false) != 0) {
            std::cerr << argv[0] << ": cannot listen on port '" << port << "'\n";
            return 2;
        }
    }
    if (!bind.empty() && barch::set_configuration_value("server_binding", bind, false) != 0) {
        std::cerr << argv[0] << ": cannot bind '" << bind << "'\n";
        return 2;
    }
    auto listen_port = (uint_least16_t) barch::get_server_port();

    // signals armed before the listener, so a SIGTERM arriving during start-up is not
    // the default disposition
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
#ifdef SIGPIPE
    // windows has no SIGPIPE: a write to a closed socket comes back as an error
    std::signal(SIGPIPE, SIG_IGN);
#endif
#ifdef _WIN32
    /*
     * Nothing outside the process can send windows a SIGTERM: TerminateProcess is a
     * kill, with no save. This is the polite way to stop barchd there instead - set
     * the event named Local\barchd-stop-<pid>, and it stops the way it does on
     * SIGTERM. test/scale.py does that when a test asks for SIGTERM or SIGINT.
     */
    std::thread([] {
        const std::string name = "Local\\barchd-stop-" + std::to_string(GetCurrentProcessId());
        HANDLE stop = CreateEventA(nullptr, TRUE, FALSE, name.c_str());
        if (stop && WaitForSingleObject(stop, INFINITE) == WAIT_OBJECT_0)
            on_signal(SIGTERM);
    }).detach();
#endif

    // the default key space has to exist before a repository can be read out of the
    // configuration space, so the watcher is started after it below

    /*
     * constructing the default key space is what loads the shards out of the working
     * directory and prints the banner.
     *
     * Wrapped, because building a space can refuse: a store saved with a different
     * shard count than this server wants would come up with most of its keys
     * unreachable, so key_space throws rather than serve it - TODO 314. Letting that
     * escape main terminates on an unhandled exception and dumps core, which buries
     * the one line that says what to do about it.
     */
    try {
        if (get_default_ks() == nullptr) {
            std::cerr << argv[0] << ": no default key space\n";
            return 1;
        }
    } catch (const std::exception& e) {
        std::cerr << argv[0] << ": " << e.what() << "\n";
        return 1;
    }

    /*
     * Imports before the listener opens: a directory that fails to load should stop
     * the server starting, not be discovered by the first request. Each is atomic in
     * itself - see TODO 238 - so a failure here leaves the space as it was.
     */
    /*
     * PATH[:SUFFIX][@SPACE], taken from the right: the space first, then the suffix,
     * so a path may contain either character and still parse. The suffix is a root
     * for --load-fs and a key prefix for --load-keys.
     */
    auto split_spec = [&](const std::string& spec, bool want_root,
                          std::string& path, std::string& suffix,
                          barch::key_space_ptr& space) -> std::string {
        path = spec;
        suffix.clear();
        auto at = path.rfind('@');
        std::string space_name;
        if (at != std::string::npos && at + 1 < path.size()) {
            space_name = path.substr(at + 1);
            path = path.substr(0, at);
        }
        auto colon = path.rfind(':');
        // a Windows drive letter is a colon after the first character and not a
        // separator: C:\keys must not split into "C" and "\keys", and C:/keys must
        // not either just because a root's colon wants a slash after it
        bool drive_colon = false;
#ifdef _WIN32
        drive_colon = colon == 1 && std::isalpha((unsigned char) path[0]);
#endif
        // for a root the colon has to be followed by a slash, so a path with a colon
        // in it is not mistaken for one. A prefix has no such shape to check
        if (!drive_colon && colon != std::string::npos && colon + 1 < path.size() &&
            (!want_root || path[colon + 1] == '/')) {
            suffix = path.substr(colon + 1);
            path = path.substr(0, colon);
        }
        if (want_root && suffix.empty())
            suffix = "/";
        if (space_name.empty()) {
            space = get_default_ks();
            return {};
        }
        if (!barch::check_ks_name(space_name))
            return "'" + space_name + "' is not a key space name";
        space = barch::get_keyspace(space_name);
        if (!space)
            return "no key space '" + space_name + "'";
        return {};
    };

    for (const auto& spec : load_fs) {
        std::string path, root;
        barch::key_space_ptr space;
        auto err = split_spec(spec, true, path, root, space);
        std::vector<std::string> reply;
        if (err.empty())
            err = barch::load_fs_directory(path, root, 65536, space, reply);
        if (!err.empty()) {
            std::cerr << argv[0] << ": --load-fs " << spec << ": " << err << "\n";
            return 1;
        }
        std::string line;
        for (const auto& part : reply)
            line += (line.empty() ? "" : " ") + part;
        barch::log({"barchd imported", path, "as", root, "in", space->get_canonical_name(), line});
    }

    for (const auto& spec : load_keys) {
        std::string path, prefix;
        barch::key_space_ptr space;
        auto err = split_spec(spec, false, path, prefix, space);
        std::vector<std::string> reply;
        if (err.empty())
            err = barch::load_keys_directory(path, prefix, space, reply);
        if (!err.empty()) {
            std::cerr << argv[0] << ": --load-keys " << spec << ": " << err << "\n";
            return 1;
        }
        std::string line;
        for (const auto& part : reply)
            line += (line.empty() ? "" : " ") + part;
        barch::log({"barchd imported", path, "as keys in", space->get_canonical_name(), line});
    }

    /*
     * -g: written into the configuration space like a client's SET would, and then
     * they are repositories like any other - read_repos finds them below. asynch is
     * off unless the command line says otherwise, because someone who asked for a
     * repository at start-up expects it there when the first request arrives.
     */
    {
        std::set<std::string> used;
        for (auto& spec : from_git) {
            auto name = spec.name.empty() ? repo_name_of(spec.url) : spec.name;
            if (spec.name.empty()) {
                // two -g for one origin, a branch each, must not land on one name
                auto base = name;
                for (int n = 2; used.count(name); ++n)
                    name = base + "-" + std::to_string(n);
            } else if (used.count(name)) {
                std::cerr << argv[0] << ": --from-git name '" << name << "' used twice\n";
                return 2;
            }
            used.insert(name);
            std::vector<std::pair<std::string, std::string>> settings;
            settings.emplace_back("url", spec.url);
            settings.emplace_back("asynch", "off");
            for (auto& kv : spec.settings)
                settings.push_back(kv);
            auto err = barch::install_repo(name, settings);
            if (!err.empty()) {
                std::cerr << argv[0] << ": --from-git " << spec.url << ": " << err << "\n";
                return 2;
            }
            barch::log({"barchd will install", name, "from", spec.url});
        }
    }

    /*
     * Repositories that said `asynch off` are applied before anything listens,
     * because that is what asking for it synchronously means: they have to be in
     * place before a request can arrive for something they provide. Everything
     * else is left to the sync thread, so start-up never waits on somebody else's
     * network - see TODO 252.
     */
    if (barch::any_repo_configured()) {
        auto err = barch::sync_startup_repos();
        if (!err.empty()) {
            std::cerr << argv[0] << ": git repository " << err << "\n";
            // a package may have started HTTP before the part that failed, and a
            // thread still running when main returns is std::terminate
            barch::stop_background_threads();
            return 1;
        }
    }
    // with or without a repository, like cron below: one set up later has to be
    // polled without a restart - TODO 584
    barch::start_function_sync();
    // node-local, no relation to whether any repository is configured - a cron
    // entry is a key under configuration:cron/jobs/ regardless. See TODO 249.
    barch::cron::start();
    barch::mq::start();

    /*
     * The cluster's groups before the listener - TODO 610. A space replicated with
     * Raft has to be bound to its group before a client can write it, or the write
     * would never reach the log. Nothing happens here when raft_port is 0 or this
     * build has no cluster.
     */
    if (std::string why; !barch::cluster::start(why)) {
        std::cerr << argv[0] << ": the cluster did not start: " << why << "\n";
        barch::stop_background_threads();
        return 1;
    }

    auto listen_on = barch::get_server_binding();
    if (listen_on.empty())
        listen_on = "0.0.0.0";
    std::string failed;
    try {
        failed = barch::server::start(listen_on, listen_port, false);
    } catch (const std::exception& e) {
        failed = e.what();
    }
    if (!failed.empty()) {
        // a busy port used to be logged and then ignored, leaving a barchd with no
        // listener at all - TODO 441
        std::cerr << argv[0] << ": could not listen on " << listen_on << ":"
                  << listen_port << ": " << failed << "\n";
        // the poller, cron and any HTTP a package started are running by now - TODO 584
        barch::cluster::stop();
        barch::stop_background_threads();
        return 1;
    }
    barch::log({"barchd listening on", listen_on, (uint64_t) listen_port});

    {
        std::unique_lock lock(stop_mu);
        stop_cv.wait(lock, [] { return stop_signal.load(std::memory_order_acquire) != 0; });
    }
    barch::log({"barchd stopping on signal", stop_signal.load()});
    // before the server stops: its threads mustn't be left waiting on Raft writes
    // nothing will answer, nor start more - TODO 642
    barch::cluster::quiesce();

    // nothing may start a listener from here on: a restart already on its way would
    // otherwise build one while the process is being torn down - TODO 241
    barch::stop_configuration_restarts();
    barch::stop_repl_restarts();    // START's, as CONFIG SET's - TODO 856
    barch::cron::stop();
    barch::mq::stop();
    barch::server::stop();
    // no client is left, so the groups stop before the save: nothing is applied
    // while the files are written - TODO 610
    barch::cluster::stop();
    // what's queued for replicas goes out while they're still there to take it,
    // so a clean restart carries on instead of making them start over - TODO 502
    barch::repl::finish(10);
    /*
     * Give back the cgroup limit before saving, not after - TODO 350.
     *
     * Two reasons and the second is the one that matters. Releasing at all is so
     * that a limit barch set does not outlive the process that set it, which for
     * a cgroup named in `cgroup_memory_path` it otherwise would. Releasing
     * *here* is because `saveAll` below allocates, the limit is only the working
     * set plus a tick's headroom, and anonymous memory is not reclaimable - so a
     * save that needed more than the headroom would be answered by the OOM
     * killer, during the one operation whose whole point is not losing data.
     *
     * Does nothing unless barch set the limit itself.
     */
    heap::release_cgroup_memory_max();
    // close the traffic recording, if one is open, now that no session can add to
    // it. Without this its last buffered megabyte never reaches the disk and a
    // recording taken right up to a shutdown ends early - TODO 317
    barch::traffic::capture_changed();
    if (save_on_exit) {
        // a database that loses the last minutes of writes because it was asked to stop
        // is not a good default. saveAll, not save: every space, not the default one
        barch::log({"barchd saving"});
        saveAll();
    }
    /*
     * Nothing may run in the background once main returns and the statics start
     * going - TODO 533. The function sync thread was never stopped here, and its
     * std::thread was destroyed still running, which is std::terminate: every
     * SIGTERM with functions_dir set ended in SIGABRT. Before the snapshots, too,
     * since maintenance can still evict or defrag.
     */
    barch::stop_background_threads();
    if (save_on_exit) {
        // the snapshots beside the mapped arenas, last of all: nothing writes
        // after this, which is the only thing that makes them true - TODO 262
        barch::snapshot_arenas();
    }
    barch::log({"barchd stopped"});
    return 0;
}
