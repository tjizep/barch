// the change log: checkpoints mean saved, so replay starts after the last one
// and a trim drops it along with everything before it - TODO 354
#include "aof_log.h"
#include "queue_file.h"
#include <chrono>
#include <cstdio>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>
#include <csignal>
#include <stdexcept>
#include <sys/resource.h>

using namespace barch;

static int failures = 0;
static void check(bool ok, const std::string& what) {
    std::printf("  %-58s %s\n", what.c_str(), ok ? "pass" : "FAIL");
    if (!ok) ++failures;
}

int main() {
    const std::string path = "aoflogtest.dat";
    ::unlink(path.c_str());
    const sync_policy on_demand{sync_when::on_demand, 0};

    std::printf("sequences and appends\n");
    {
        aof::log l(path, on_demand);
        check(l.next_sequence() == 1, "a new log starts at sequence 1");
        const uint64_t a = l.append_set("shop", "k1", "v1");
        const uint64_t b = l.append_set("shop", "k2", "v2", 1789500000000ll);
        const uint64_t c = l.append_erase("shop", "k1");
        check(a == 1 && b == 2 && c == 3, "sequences are handed out in order");
        check(l.records() == 3, "three records");
        l.sync();
    }
    {
        aof::log l(path, on_demand);
        check(l.next_sequence() == 4, "reopening carries on from the highest seen");
    }

    std::printf("replay before any checkpoint\n");
    {
        aof::log l(path, on_demand);
        std::vector<aof::record> seen;
        const auto out = l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(out.records == 3 && !out.stopped_early, "everything replays");
        check(seen.size() == 3 && seen[0].key == "k1" && seen[1].key == "k2"
              && seen[2].type == aof::record_type::erase, "in order, with the types kept");
        check(seen[1].expiry_ms == 1789500000000ll, "and the expiry");
    }

    std::printf("a checkpoint means everything before it is saved\n");
    {
        aof::log l(path, on_demand);
        l.checkpoint("shop");
        l.append_set("shop", "k3", "v3");
        l.append_set("shop", "k4", "v4");
        std::vector<aof::record> seen;
        const auto out = l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(out.records == 2, "replay covers only what follows the checkpoint");
        check(seen.size() == 2 && seen[0].key == "k3" && seen[1].key == "k4",
              "which is the two writes after it");
        check(l.records() == 6, "while the log still holds all six records");
    }

    std::printf("trimming to the last checkpoint\n");
    {
        aof::log l(path, on_demand);
        const auto out = l.trim_to_last_checkpoint();
        // the checkpoint itself stays: it carries the log's id - TODO 520
        check(out.records == 3, "the three records before the checkpoint are dropped");
        check(l.records() == 3, "leaving the checkpoint and the two that follow it");
        std::vector<aof::record> seen;
        l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(seen.size() == 2 && seen[0].key == "k3", "and replay is unchanged by it");
    }

    std::printf("two checkpoints: the last one wins\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, on_demand);
        l.append_set("shop", "a", "1");
        l.checkpoint("shop");
        l.append_set("shop", "b", "2");
        l.checkpoint("shop");
        l.append_set("shop", "c", "3");
        std::vector<aof::record> seen;
        l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(seen.size() == 1 && seen[0].key == "c", "replay starts after the later one");
        const auto out = l.trim_to_last_checkpoint();
        check(out.records == 3 && l.records() == 2, "and the trim drops what it covers, keeping it");
    }

    std::printf("nothing is dropped without a checkpoint\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, on_demand);
        l.append_set("shop", "a", "1");
        l.append_set("shop", "b", "2");
        const auto out = l.trim_to_last_checkpoint();
        check(out.records == 0 && l.records() == 2,
              "with nothing known to be saved, nothing goes");
    }

    std::printf("a torn record is cut off as the log opens, and says why - TODO 466\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "good1", "v");
            l.append_set("shop", "good2", "v");
            l.sync();
        }
        {
            // a partial write, the way a crash under a weak durability leaves one,
            // and something after it that can't be trusted either
            queue_file q(path, {sync_when::on_demand, 0});
            q.add(std::string("not a record at all"));
            q.add(std::string("nor this"));
            q.sync();
        }
        {
            aof::log l(path, on_demand);
            const auto& cut = l.cut_at_open();
            check(cut.stopped_early, "opening the log finds the bad record");
            check(cut.why != aof::decoded::ok, "with a reason: "
                  + std::string(aof::describe(cut.why)));
            check(cut.records == 2 && cut.at_sequence == 2,
                  "and cuts it and the one after it, past sequence 2");
            check(l.records() == 2, "leaving the records that did verify");
            check(l.next_sequence() == 3, "and the sequence comes from the last good record");
            std::vector<aof::record> seen;
            const auto out = l.replay([&](const aof::record& r) { seen.push_back(r); });
            check(!out.stopped_early && seen.size() == 2, "so the replay reads to the end");
            l.append_set("shop", "after", "v");
            l.sync();
        }
        // what was appended after the cut is where a replay can read it
        aof::log l(path, on_demand);
        check(!l.cut_at_open().stopped_early, "the next open finds nothing to cut");
        std::vector<aof::record> seen;
        const auto out = l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(!out.stopped_early && seen.size() == 3 && seen.back().key == "after",
              "and a write made after the cut replays");
    }

    std::printf("a clear record replays in its place - TODO 478\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "before", "v");
            l.append_clear("shop", 2);
            l.append_set("shop", "after", "v");
            l.sync();
        }
        aof::log l(path, on_demand);
        check(!l.cut_at_open().stopped_early, "a log with a clear in it opens whole");
        std::vector<aof::record> seen;
        const auto out = l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(!out.stopped_early && seen.size() == 3, "and replays to the end");
        check(seen.size() == 3 && seen[1].type == aof::record_type::clear
              && seen[1].space == "shop" && seen[1].shard_count == 2,
              "with the clear between the two writes, naming its space");
    }

    std::printf("a checkpoint never covers less than the last one - TODO 479\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            for (int i = 0; i < 5; ++i)
                l.append_set("shop", "k" + std::to_string(i), "v");
            l.checkpoint("shop", 4);            // a LOAD at 4
            l.checkpoint("shop", 2);            // a SAVE that took its mark at 2
            l.append_set("shop", "after", "v");
        }
        aof::log l(path, on_demand);
        std::vector<aof::record> seen;
        l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(seen.size() == 2 && seen[0].key == "k4" && seen[1].key == "after",
              "the older mark doesn't bring back what the newer one covered");
        l.checkpoint("shop", 1);                // and it holds across a reopen
        seen.clear();
        l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(seen.size() == 2, "nor after the log is opened again");
    }

    std::printf("a record type from a newer build isn't cut off - TODO 478\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "a", "v");
            l.append_set("shop", "b", "v");
            l.sync();
        }
        {
            // a whole record, checksum right, of a type this build doesn't know
            aof::record r;
            r.type = aof::record_type::set;
            r.space = "shop";
            r.key = "c";
            r.sequence = 3;
            std::vector<uint8_t> bytes;
            aof::encode(r, bytes);
            bytes[5] = 99;
            const uint32_t crc = aof::crc32c(bytes.data() + 4, bytes.size() - 4);
            for (int i = 0; i < 4; ++i)
                bytes[i] = (uint8_t) (crc >> (8 * i));
            queue_file q(path, {sync_when::on_demand, 0});
            q.add(bytes);
            q.sync();
        }
        bool refused = false;
        try {
            aof::log l(path, on_demand);
        } catch (const std::runtime_error&) {
            refused = true;
        }
        check(refused, "opening it is refused rather than cutting it");
        queue_file q(path, {sync_when::on_demand, 0});
        check(q.size() == 3, "and all three records are still in the file");
    }

    std::printf("a checkpoint after a cut is found, and trims - TODO 466\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "before", "v");
            l.sync();
        }
        {
            queue_file q(path, {sync_when::on_demand, 0});
            q.add(std::string("torn"));
            q.sync();
        }
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "saved", "v");
            l.checkpoint("shop");
            l.append_set("shop", "unsaved", "v");
            const auto out = l.trim_to_last_checkpoint();
            check(!out.stopped_early && out.records == 2,
                  "the trim gets past where the bad record was");
        }
        aof::log l(path, on_demand);
        std::vector<aof::record> seen;
        l.replay([&](const aof::record& r) { seen.push_back(r); });
        check(seen.size() == 1 && seen[0].key == "unsaved",
              "and only the write after the checkpoint replays");
    }

    std::printf("many threads, one log\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, on_demand);
        const int threads = 8, each = 250;
        std::vector<std::thread> workers;
        for (int t = 0; t < threads; ++t) {
            workers.emplace_back([&l, t, each]() {
                for (int i = 0; i < each; ++i)
                    l.append_set("shop", "t" + std::to_string(t) + "k" + std::to_string(i),
                                 std::string((size_t) (i % 50) + 1, 'v'));
            });
        }
        for (auto& w : workers) w.join();
        l.sync();
        check(l.records() == (uint32_t) (threads * each), "every append landed");
        check(l.next_sequence() == (uint64_t) (threads * each) + 1,
              "and each got its own sequence");

        // every record decodes, and no sequence was handed out twice
        std::vector<bool> seen((size_t) threads * each + 2, false);
        int decoded_ok = 0, dupes = 0;
        const auto out = l.replay([&](const aof::record& r) {
            ++decoded_ok;
            if (r.sequence < seen.size()) {
                if (seen[r.sequence]) ++dupes;
                seen[r.sequence] = true;
            }
        });
        check(!out.stopped_early && decoded_ok == threads * each,
              "all of them decode afterwards");
        check(dupes == 0, "with no sequence used twice");
    }

    // TODO 452: a save notes the mark first, and writes keep landing while the
    // shards are saved one after another
    std::printf("writes made while a save runs survive the trim\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "before1", "v");
            l.append_set("shop", "before2", "v");
            const uint64_t mark = l.mark();
            check(mark == 2, "the mark is the last sequence handed out");
            // the save is running: these may be in no shard file
            l.append_set("shop", "during1", "v");
            l.append_erase("shop", "before1");
            l.checkpoint("shop", mark);
            l.append_set("shop", "after", "v");

            std::vector<std::string> seen;
            l.replay([&](const aof::record& r) { seen.push_back(r.key); });
            check(seen == std::vector<std::string>({"during1", "before1", "after"}),
                  "replay covers the writes made during the save, in order");

            const auto out = l.trim_to_last_checkpoint();
            check(out.records == 2, "the trim drops only the two before the mark");
            check(l.records() == 4, "the checkpoint stays behind the writes it doesn't cover");
            seen.clear();
            l.replay([&](const aof::record& r) { seen.push_back(r.key); });
            check(seen.size() == 3 && seen[0] == "during1", "and replay is unchanged by it");
            l.sync();
        }
        {
            aof::log l(path, on_demand);
            std::vector<std::string> seen;
            l.replay([&](const aof::record& r) { seen.push_back(r.key); });
            check(seen.size() == 3 && seen[0] == "during1" && seen[2] == "after",
                  "the same after a restart");
            check(l.next_sequence() == 7, "and the sequence carries on past the checkpoint");

            // the next save with nothing written during it tidies the rest away
            l.checkpoint("shop", l.mark());
            const auto out = l.trim_to_last_checkpoint();
            check(out.records == 4 && l.records() == 1,
                  "a later save drops the old checkpoint, and keeps only itself");
        }
    }

    std::printf("a checkpoint from before the mark was recorded\n");
    {
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "a", "1");
            l.sync();
        }
        {
            // what an older build wrote: a checkpoint with no value
            queue_file q(path, {sync_when::on_demand, 0});
            aof::record r;
            r.type = aof::record_type::checkpoint;
            r.space = "shop";
            r.sequence = 2;
            std::vector<uint8_t> bytes;
            aof::encode(r, bytes);
            q.add(bytes);
            q.sync();
        }
        aof::log l(path, on_demand);
        l.append_set("shop", "b", "2");
        std::vector<std::string> seen;
        l.replay([&](const aof::record& r) { seen.push_back(r.key); });
        check(seen == std::vector<std::string>({"b"}),
              "it still means everything before it");
        const auto out = l.trim_to_last_checkpoint();
        check(out.records == 1 && l.records() == 2, "and the trim takes what it covers, keeping it");
    }

    std::printf("a checkpoint can't cover writes not made yet\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, on_demand);
        l.append_set("shop", "a", "1");
        l.checkpoint("shop", 1000);
        l.append_set("shop", "b", "2");
        std::vector<std::string> seen;
        l.replay([&](const aof::record& r) { seen.push_back(r.key); });
        check(seen == std::vector<std::string>({"b"}), "a write after it still replays");
    }

    /*
     * A reservation holds its room against every other writer - TODO 471.
     *
     * Last, because it lowers this process's file size limit: past it the log
     * can't grow, the way a full disk stops it. The file is filled to just
     * after a doubling, so half of it is free, and most of that is reserved.
     * Another thread then appends until it's refused, and it has to be refused
     * before it reaches the reserved part.
     */
    std::printf("a reservation keeps its room from other writers\n");
    {
        ::unlink(path.c_str());
        const uint64_t limit = 64 * 1024;
        rlimit was{};
        ::getrlimit(RLIMIT_FSIZE, &was);
        std::signal(SIGXFSZ, SIG_IGN);      // a refused write instead of a killed process
        rlimit lowered = was;
        lowered.rlim_cur = limit;
        ::setrlimit(RLIMIT_FSIZE, &lowered);

        const std::string value(1000, 'v');
        {
            aof::log l(path, on_demand);
            int n = 0;
            while (l.file_bytes() < limit && n < 1000)
                l.append_set("shop", "fill" + std::to_string(n++), value);
            check(l.file_bytes() == limit, "the log is at the size limit");
            const uint64_t free = l.free_bytes();
            check(free > 16 * 1024, "with room left in it (" + std::to_string(free) + " bytes)");

            const uint64_t one = aof::log::record_bytes(4, 10, value.size());
            const uint64_t reserve = free - 3 * one;
            uint64_t others = 0, holder = 0;
            bool refused_outright = false;
            {
                aof::log::reservation held(l, reserve);
                check(l.held_bytes() == reserve, "the reservation holds what it asked for");

                // another shard's writer, on another thread
                std::thread other([&] {
                    try {
                        for (int i = 0; i < 1000; ++i) {
                            l.append_set("shop", "othr" + std::to_string(100000 + i), value);
                            ++others;
                        }
                    } catch (const std::exception&) {
                    }
                });
                other.join();
                check(others <= 3, "another thread is refused once only held room is left ("
                                   + std::to_string(others) + " appends got in)");
                check(l.free_bytes() >= l.held_bytes() && l.held_bytes() == reserve,
                      "and the held room is all still there");

                try {
                    aof::log::reservation too_much(l, l.free_bytes() - l.held_bytes() + 1);
                } catch (const std::exception&) {
                    refused_outright = true;
                }
                check(refused_outright, "a second reservation that doesn't fit is refused");
                check(l.held_bytes() == reserve, "and holds nothing");

                // the holder, on this thread, gets every byte it held
                bool holder_refused = false;
                try {
                    while (holder + one <= reserve) {
                        l.append_set("shop", "hold" + std::to_string(100000 + holder), value);
                        holder += one;
                    }
                } catch (const std::exception&) {
                    holder_refused = true;
                }
                check(!holder_refused, "the holder isn't refused anything it held");
                check(holder > 0 && l.file_bytes() == limit,
                      "the holder writes into its room without growing the file");
                check(l.held_bytes() == reserve - holder, "and what it wrote isn't held any more");
            }
            check(l.held_bytes() == 0, "what's left is let go when the reservation ends");

            // the log is full now, and a checkpoint is a record too
            ::setrlimit(RLIMIT_FSIZE, &was);

            // a trim that empties the log keeps the file's length while room is held
            l.checkpoint("shop");
            {
                aof::log::reservation held(l, 1024);
                const uint64_t before = l.file_bytes();
                l.trim_to_last_checkpoint();
                // down to the one checkpoint a trim keeps - TODO 520
                check(l.records() == 1 && l.file_bytes() == before && l.free_bytes() >= 1024,
                      "a trim down to the checkpoint keeps held room in the file");
            }
            l.checkpoint("shop");
            l.trim_to_last_checkpoint();
            check(l.file_bytes() == queue_file::initial_length,
                  "and gives the space back once nothing is held");
        }
        ::setrlimit(RLIMIT_FSIZE, &was);
        std::signal(SIGXFSZ, SIG_DFL);
    }

    /*
     * A failed sync - TODO 499. It used to throw out of the add after the record
     * was already in the file, so the shard undid a write the log still had and a
     * restart brought back. The sequence wasn't advanced either, so the next record
     * took the same number. And a later sync that happened to work was taken as
     * all clear.
     */
    std::printf("a save's sync of what's pending - TODO 523\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, on_demand);
        l.append_set("shop", "k", "v");
        check(l.unsynced_bytes() > 0, "an append under on_demand leaves bytes unsynced");
        l.sync_pending();
        check(l.unsynced_bytes() == 0, "sync_pending puts them on disk");
        queue_file::failing_syncs_for_test = 1;
        bool threw = false;
        try {
            l.sync_pending();   // nothing pending: no sync to fail
        } catch (const std::exception&) {
            threw = true;
        }
        check(!threw, "and with nothing pending it doesn't sync at all");
        l.append_set("shop", "k2", "v");
        threw = false;
        try {
            l.sync_pending();   // the failure armed above lands here
        } catch (const std::exception&) {
            threw = true;
        }
        queue_file::failing_syncs_for_test = 0;
        check(threw, "a sync that fails throws, so the save doesn't go on");
    }

    std::printf("a sync that fails\n");
    {
        ::unlink(path.c_str());
        const sync_policy every_record{sync_when::after_bytes, 1};
        {
            aof::log l(path, every_record);
            const uint64_t a = l.append_set("shop", "before", "1");
            queue_file::failing_syncs_for_test = 1;
            uint64_t b = 0;
            bool threw = false;
            try {
                b = l.append_set("shop", "failed", "2");
            } catch (const std::exception&) {
                threw = true;
            }
            check(!threw && b == a + 1,
                  "the append whose sync fails still stands, it's in the file");
            bool refused = false;
            try {
                l.append_set("shop", "after", "3");
            } catch (const std::exception& e) {
                refused = std::string(e.what()).find("no more changes") != std::string::npos;
            }
            check(refused, "the next append is refused, saying why");
            bool sync_refused = false;
            try {
                l.sync();       // a timer's sync is quiet once it's broken
                sync_refused = true;
            } catch (const std::exception&) {
            }
            check(sync_refused, "a timer sync after it doesn't throw every tick");
            // a commit's sync has to hear of it - TODO 881
            bool commit_heard = false;
            try {
                l.sync_committed();
            } catch (const std::exception& e) {
                commit_heard = std::string(e.what()).find("no more changes") != std::string::npos;
            }
            check(commit_heard, "a commit's sync after it throws, saying why");

            // a save that doesn't cover everything leaves it broken
            bool stays = false;
            try {
                l.checkpoint("shop", a);
            } catch (const std::exception& e) {
                stays = std::string(e.what()).find("stays broken") != std::string::npos;
            }
            check(stays, "a checkpoint short of everything leaves it broken");
        }
        {
            // what a restart would replay: both records that stood, numbered apart
            aof::log l(path, every_record);
            std::vector<aof::record> seen;
            l.replay([&](const aof::record& r) { seen.push_back(r); });
            check(seen.size() == 2 && seen[0].key == "before" && seen[1].key == "failed",
                  "the file holds the two that stood and not the refused one");
            check(seen.size() == 2 && seen[0].sequence != seen[1].sequence,
                  "and no two records share a sequence");
        }
        {
            // a sequence that fails to add is skipped, not handed out twice
            aof::log l(path, every_record);
            const uint64_t before = l.next_sequence();
            queue_file::failing_syncs_for_test = 1;
            l.append_set("shop", "x", "1");                  // stands, and breaks it
            try { l.append_set("shop", "y", "2"); } catch (const std::exception&) {}
            check(l.next_sequence() == before + 2,
                  "a refused append still uses up its sequence");
            // a save covering everything empties it and it takes writes again
            l.checkpoint("shop");
            bool took = true;
            try {
                l.append_set("shop", "z", "3");
            } catch (const std::exception&) {
                took = false;
            }
            check(took, "a checkpoint covering everything brings it back");
            std::vector<aof::record> seen;
            l.replay([&](const aof::record& r) { seen.push_back(r); });
            check(seen.size() == 1 && seen[0].key == "z",
                  "with only what came after it left to replay");
        }
        queue_file::failing_syncs_for_test = 0;
    }

    std::printf("a replay applies with the log's lock let go - TODO 779\n");
    {
        /*
         * A space's replay takes a shard's latch in apply, and a commit appends while
         * it holds one. When replay held the log's lock through apply, that made a
         * lock order cycle, which TSan reports for every space that replays and then
         * commits. It couldn't deadlock, since a space replays before anything else
         * can reach it, but the log now says so instead of holding the lock.
         */
        using namespace std::chrono_literals;
        ::unlink(path.c_str());
        {
            aof::log l(path, on_demand);
            l.append_set("shop", "r1", "1");
            l.append_set("shop", "r2", "2");
            l.sync();
        }
        aof::log l(path, on_demand);
        std::mutex latch;               // stands in for a shard's
        {
            std::lock_guard held(latch);    // a commit's order: the latch, then the log
            l.append_set("shop", "r3", "3");
        }
        std::vector<std::string> seen;
        l.replay([&](const aof::record& r) {
            std::lock_guard held(latch);    // the replay's: the log, then the latch
            seen.push_back(r.key);
        });
        check(seen == std::vector<std::string>{"r1", "r2", "r3"}, "every record is applied, in order");

        // the futures live out here: one that hasn't finished would wait in its
        // destructor, inside the replay, for the lock the old replay held
        std::future<uint64_t> reading;
        std::future<bool> writing;
        bool read_in_time = false, refused_in_time = false;
        l.replay([&](const aof::record& r) {
            if (r.key != "r1")
                return;
            reading = std::async(std::launch::async, [&] { return l.mark(); });
            read_in_time = reading.wait_for(2s) == std::future_status::ready;
            writing = std::async(std::launch::async, [&] {
                try {
                    l.append_set("shop", "late", "x");
                    return false;
                } catch (const std::logic_error&) {
                    return true;
                }
            });
            refused_in_time = writing.wait_for(2s) == std::future_status::ready;
        });
        reading.wait();     // the old replay let them in only now
        writing.wait();
        check(read_in_time && reading.get() == 3, "another thread reads the log while apply runs");
        check(refused_in_time && writing.get(), "and a write while it replays is refused");
        check(l.records() == 3, "leaving nothing in the log");
        bool took = true;
        try {
            l.append_set("shop", "r4", "4");
        } catch (const std::exception&) {
            took = false;
        }
        check(took && l.records() == 4, "after the replay it takes writes again");
        std::future<bool> second;
        bool second_in_time = false;
        l.replay([&](const aof::record& r) {
            if (r.key != "r1")
                return;
            second = std::async(std::launch::async, [&] {
                try {
                    l.replay([](const aof::record&) {});
                    return false;
                } catch (const std::logic_error&) {
                    return true;
                }
            });
            second_in_time = second.wait_for(2s) == std::future_status::ready;
        });
        check(second_in_time && second.get(), "a second replay while one runs is refused");
        bool thrown = false;
        try {
            l.replay([](const aof::record&) { throw std::runtime_error("apply failed"); });
        } catch (const std::runtime_error&) {
            thrown = true;
        }
        bool after_throw = true;
        try {
            l.append_set("shop", "r5", "5");
        } catch (const std::exception&) {
            after_throw = false;
        }
        check(thrown && after_throw, "an apply that throws ends the replay too");
    }

    std::printf("tx commit marker does not block checkpoint_saved (TODO 1211)\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, sync_policy{sync_when::never});
        l.ensure_identity("shop");
        uint64_t s1 = 0, s2 = 0, cm = 0;
        {
            aof::log::tx_tag tag(42);
            s1 = l.append_set("shop", "a", "1", 0, 0, 1, 4);
            s2 = l.append_set("shop", "b", "2", 0, 0, 2, 4);
        }
        cm = l.append_tx_commit("shop", "__tx_commit__", 42);
        check(s1 > 0 && s2 > s1 && cm > s2, "tx writes and commit marker have ascending sequences");
        // Shards 1 and 2 saved past s1 and s2; shards 0 and 3 had no writes.
        // Previously append_tx_commit left shard_count=0 in last_by_count and
        // checkpoint_saved returned false forever.
        check(l.checkpoint_saved("shop", {0, cm, cm, 0}),
              "checkpoint_saved succeeds after local tx commit marker");
        check(l.covered_through() >= cm, "checkpoint covers tx writes and marker");
        const auto trimmed = l.trim_to_last_checkpoint();
        check(trimmed.records >= 3, "trim drops both tx writes and the commit marker");
        check(l.records() == 1, "only the identity-bearing checkpoint remains");
    }

    std::printf("checkpoint_locked keeps covered unchanged when broken queue refuses it (TODO 1213)\n");
    {
        ::unlink(path.c_str());
        aof::log l(path, sync_policy{sync_when::never});
        l.ensure_identity("shop");
        const uint64_t s1 = l.append_set("shop", "k1", "v1", 0, 0, 0, 1);
        l.checkpoint("shop", s1);
        const uint64_t before = l.covered_through();
        const uint64_t s2 = l.append_set("shop", "k2", "v2", 0, 0, 0, 1);
        const uint64_t s3 = l.append_set("shop", "k3", "v3", 0, 0, 0, 1);
        queue_file::failing_syncs_for_test = 1;
        bool sync_threw = false;
        try {
            l.sync();
        } catch (const std::exception&) {
            sync_threw = true;
        }
        check(sync_threw, "injected sync failure marks log broken");
        bool cp_threw = false;
        try {
            // Partial save covering s2 < s3 (last_added) must be refused without advancing covered.
            l.checkpoint("shop", s2);
        } catch (const std::exception&) {
            cp_threw = true;
        }
        check(cp_threw, "partial checkpoint on broken log is refused");
        check(l.covered_through() == before,
              "covered_through stays at pre-error value after refused checkpoint");
        // Full save covering s3 resets and advances covered.
        l.checkpoint("shop", s3);
        check(l.covered_through() == s3, "full checkpoint recovers and advances covered_through");
    }

    ::unlink(path.c_str());
    std::printf("\n%s\n", failures == 0 ? "all aof log checks pass" : "FAILURES above");
    return failures == 0 ? 0 : 1;
}
