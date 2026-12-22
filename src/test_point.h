#pragma once
/*
 * Named test points - TODO 1147. A test stops barchd at a chosen place, or kills
 * it there, to force a race or a crash at a known moment instead of waiting for
 * a slow build to hit it.
 *
 *   BARCH_TEST_POINTS=<name>[,<name>...]   the points this process watches
 *   BARCH_TEST_POINT_DIR=<dir>             where the test's files are
 *
 * At a watched point barchd looks in <dir>:
 *
 *   <name>.crash  it writes <name>.at, logs, and exits with code 91 at once.
 *                 No destructors run and nothing is saved, as in a power cut.
 *   <name>.hold   it writes <name>.at, then waits while <name>.hold exists.
 *                 When the test deletes it, barchd writes <name>.passed and
 *                 goes on.
 *
 * A point that runs once per Raft group passes its group. Such an armed file can
 * hold a group number, and then only that group stops there. Empty means any.
 *
 * With neither file, the point does nothing. A test arms a point by creating
 * the file and disarms it by deleting it, while barchd runs. It knows barchd
 * has stopped there when <name>.at appears. Nothing waits on a clock.
 *
 * Without BARCH_TEST_POINTS a point costs one load of a static. With it, a
 * watched point checks two files each time it runs.
 *
 * The points are listed in docs/TEST-POINTS.md.
 */
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>

namespace barch::test {
    struct point_settings {
        bool on = false;
        std::string names; // ",a,b,"
        std::filesystem::path dir;
    };

    inline point_settings read_points() {
        point_settings s;
        const char* v = std::getenv("BARCH_TEST_POINTS");
        if (!v || !*v)
            return s;
        s.on = true;
        s.names = "," + std::string(v) + ",";
        const char* d = std::getenv("BARCH_TEST_POINT_DIR");
        s.dir = d && *d ? std::filesystem::path(d) : std::filesystem::current_path();
        return s;
    }

    inline const point_settings& point_config() {
        static const point_settings s = read_points();
        return s;
    }

    /** the file is there, and names this group or none */
    inline bool point_armed(const std::filesystem::path& file, long group) {
        std::ifstream in(file);
        if (!in)
            return false;
        long only = -1;
        return !(in >> only) || group < 0 || only == group;
    }

    /** true when this point would crash barchd, for one that leaves a half-done write first */
    inline bool will_crash(const char* name, long group = -1) {
        const auto& c = point_config();
        return c.on && c.names.find("," + std::string(name) + ",") != std::string::npos
               && point_armed(c.dir / (std::string(name) + ".crash"), group);
    }

    [[gnu::noinline]] inline void point_slow(const char* name, long group) {
        const auto& c = point_config();
        if (c.names.find("," + std::string(name) + ",") == std::string::npos)
            return;
        std::error_code ec;
        const auto file = [&](const char* ext) { return c.dir / (std::string(name) + ext); };
        if (point_armed(file(".crash"), group)) {
            std::ofstream(file(".at")) << "crash\n";
            std::fprintf(stderr, "test point %s: exiting with code 91\n", name);
            std::fflush(stderr);
            std::_Exit(91);
        }
        if (!point_armed(file(".hold"), group))
            return;
        std::ofstream(file(".at")) << "hold\n";
        std::fprintf(stderr, "test point %s: held\n", name);
        std::fflush(stderr);
        while (std::filesystem::exists(file(".hold"), ec))
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        std::ofstream(file(".passed")) << "passed\n";
        std::fprintf(stderr, "test point %s: let go\n", name);
        std::fflush(stderr);
    }

    /** a named place a test can hold or crash barchd at - see the top of this file */
    inline void point(const char* name, long group = -1) {
        if (!point_config().on) [[likely]]
            return;
        point_slow(name, group);
    }
}
