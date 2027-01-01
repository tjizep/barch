// The named message queue: the record, at-least-once delivery, and dead lettering.
// See TODO 366.
#include "message_queue.h"

#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <string>
#include <unistd.h>
#include <vector>

static int failures = 0;
static void check(bool ok, const std::string& what) {
    std::printf("  %-60s %s\n", what.c_str(), ok ? "pass" : "FAIL");
    if (!ok) ++failures;
}

int main() {
    const std::string path = "messagequeuetest.dat";
    const std::string dead = path + ".dead";
    const auto fresh = [&]() {
        ::unlink(path.c_str());
        ::unlink(dead.c_str());
    };

    std::printf("the record\n");
    {
        std::vector<uint8_t> buf;
        barch::mq::encode(42, "hello", buf);
        check(buf.size() == 16 + 5, "a five byte message is a 21 byte record");
        barch::mq::message m;
        check(barch::mq::decode(buf.data(), buf.size(), m) == barch::mq::decoded::ok,
              "it decodes");
        check(m.sequence == 42 && m.data == "hello", "with its sequence and its bytes");

        auto torn = buf;
        torn[18] ^= 0x40;                       // a bit in the payload
        check(barch::mq::decode(torn.data(), torn.size(), m) == barch::mq::decoded::bad_checksum,
              "one flipped bit in the payload is caught");
        torn = buf;
        torn[9] ^= 0x01;                        // a bit in the sequence
        check(barch::mq::decode(torn.data(), torn.size(), m) == barch::mq::decoded::bad_checksum,
              "and one in the header");
        check(barch::mq::decode(buf.data(), 8, m) == barch::mq::decoded::too_short,
              "a record shorter than its header is refused");
        auto ver = buf;
        ver[4] = 99;
        check(barch::mq::decode(ver.data(), ver.size(), m) == barch::mq::decoded::bad_version,
              "and a version this build does not know");

        std::vector<uint8_t> empty;
        barch::mq::encode(1, "", empty);
        check(barch::mq::decode(empty.data(), empty.size(), m) == barch::mq::decoded::ok
              && m.data.empty(), "an empty message is a message");
    }

    std::printf("publish and drain\n");
    {
        fresh();
        barch::mq::queue q(path, {barch::sync_when::never, 0});
        check(q.empty() && q.size() == 0, "starts empty");
        const auto a = q.publish("one");
        const auto b = q.publish("two");
        check(a == 1 && b == 2, "sequences start at one and count up");
        check(q.size() == 2, "two messages");

        barch::mq::message m;
        check(q.peek(m) && m.data == "one" && m.sequence == 1, "peek gives the eldest");
        check(m.attempts == 0, "with no attempts against it yet");
        check(q.peek(m) && m.data == "one", "peek does not take it");
        q.remove();
        check(q.peek(m) && m.data == "two", "remove moves on to the next");
        q.remove();
        check(q.empty(), "and the queue drains");
        check(!q.peek(m), "peek on an empty queue says so");
    }

    std::printf("a message outlives the process\n");
    {
        fresh();
        uint64_t seq = 0;
        {
            // `each` is the setting that makes this a promise rather than a hope
            barch::mq::queue q(path, {barch::sync_when::each_add, 0});
            seq = q.publish("survive me");
            // nothing else: no remove, no clean shutdown
        }
        barch::mq::queue q(path, {barch::sync_when::each_add, 0});
        barch::mq::message m;
        check(q.size() == 1, "it is still there after the queue was dropped");
        check(q.peek(m) && m.data == "survive me" && m.sequence == seq,
              "with its bytes and its sequence");
        const auto next = q.publish("after");
        check(next == seq + 1, "and the sequence carries on from what was in the file");
    }

    std::printf("a handler that fails leaves the message alone\n");
    {
        fresh();
        barch::mq::queue q(path, {barch::sync_when::never, 0}, 3);
        q.publish("keeps failing");
        q.publish("behind it");
        barch::mq::message m;

        check(q.peek(m) && m.data == "keeps failing", "the first is handed over");
        check(!q.failed(m), "a first failure does not dead letter it");
        check(q.size() == 2, "and nothing was dropped");
        check(q.peek(m) && m.data == "keeps failing" && m.attempts == 1,
              "the same message comes back, with its attempt counted");
        check(!q.failed(m), "a second failure, still not dead lettered");
        check(q.peek(m) && m.attempts == 2, "attempts keep counting");
        check(q.failed(m), "the third reaches max_attempts and dead letters it");
        check(q.size() == 1, "it left the queue");
        check(q.dead_size() == 1, "and is in the dead letter queue");
        barch::mq::message d;
        check(q.peek_dead(d) && d.data == "keeps failing" && d.sequence == m.sequence,
              "with the same bytes and the same sequence");
        check(q.peek(m) && m.data == "behind it",
              "and the message behind it is now the head - the queue is not stuck");
        check(m.attempts == 0, "which has no attempts of its own");
    }

    std::printf("a success clears the attempts it had\n");
    {
        fresh();
        barch::mq::queue q(path, {barch::sync_when::never, 0}, 3);
        q.publish("flaky");
        barch::mq::message m;
        check(q.peek(m), "handed over");
        check(!q.failed(m), "fails once");
        check(q.peek(m) && m.attempts == 1, "one attempt against it");
        q.remove();                                  // this time the handler worked
        const auto again = q.publish("flaky");
        check(q.peek(m) && m.sequence == again && m.attempts == 0,
              "a later message does not inherit the dead one's count");
    }

    std::printf("a record that does not verify is dropped, not handed over\n");
    {
        fresh();
        uint64_t good = 0;
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            q.publish("torn");
            good = q.publish("intact");
        }
        // flip a bit in the first message's payload, where a torn write lands.
        // 32 is the queue file header, 4 the element length, 16 the record header
        const int fd = ::open(path.c_str(), O_RDWR);
        if (fd >= 0) {
            uint8_t b = 0;
            if (::pread(fd, &b, 1, 32 + 4 + 16) == 1) {
                b ^= 0xFF;
                if (::pwrite(fd, &b, 1, 32 + 4 + 16) != 1) std::perror("pwrite");
            }
            ::close(fd);
        }
        barch::mq::queue q(path, {barch::sync_when::never, 0});
        barch::mq::message m;
        check(q.peek(m) && m.data == "intact" && m.sequence == good,
              "the good message behind the torn one is what comes back");
        check(q.size() == 1, "and the torn one is gone rather than stuck at the head");
    }

    std::printf("a queue that drained doesn't start its sequence again - TODO 511\n");
    {
        fresh();
        uint64_t b = 0;
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            q.publish("a");
            b = q.publish("b");
            barch::mq::message m;
            while (q.peek(m)) {
                q.started(m);
                q.remove();
            }
            check(q.empty() && q.size() == 0, "drained, and the marker left behind isn't counted");
        }
        barch::mq::queue q(path, {barch::sync_when::never, 0});
        check(q.empty(), "still empty after a reopen");
        const auto c = q.publish("c");
        check(c == b + 1, "the next sequence carries on past the drained ones");
        barch::mq::message m;
        check(q.peek(m) && m.data == "c" && m.attempts == 0, "and the marker isn't handed out");
    }

    std::printf("the same without started(): removing the last message keeps the sequence\n");
    {
        fresh();
        uint64_t a = 0;
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            a = q.publish("a");
            q.remove();
        }
        barch::mq::queue q(path, {barch::sync_when::never, 0});
        check(q.publish("next") == a + 1, "past the one removed");
    }

    std::printf("a delivery that never finished counts across a restart - TODO 511\n");
    {
        fresh();
        uint64_t poison = 0;
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0}, 2);
            poison = q.publish("poison");
            q.publish("behind it");
            barch::mq::message m;
            check(q.peek(m) && m.attempts == 0, "handed over the first time with no attempts");
            q.started(m);
            // the process dies here: no remove, no failed
        }
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0}, 2);
            barch::mq::message m;
            check(q.peek(m) && m.sequence == poison && m.attempts == 1,
                  "after a restart the unfinished delivery is one attempt");
            check(q.size() == 2, "and the markers aren't counted as messages");
            q.started(m);
            // and dies again
        }
        barch::mq::queue q(path, {barch::sync_when::never, 0}, 2);
        barch::mq::message m;
        check(q.peek(m) && m.data == "behind it" && m.attempts == 0,
              "at max_attempts it's dead lettered instead of handed over again");
        check(q.dead_size() == 1, "it's in the dead letter queue");
        barch::mq::message d;
        check(q.peek_dead(d) && d.sequence == poison && d.data == "poison",
              "with its sequence and its bytes");
        check(q.size() == 1, "and the one behind it is all that's waiting");
    }
    {
        barch::mq::queue q(path, {barch::sync_when::never, 0}, 2);
        barch::mq::message d;
        check(q.dead_size() == 1 && q.peek_dead(d) && d.data == "poison",
              "and it's still counted as dead after another reopen");
    }

    std::printf("a failure and a crash add up\n");
    {
        fresh();
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0}, 3);
            q.publish("flaky");
            barch::mq::message m;
            check(q.peek(m), "handed over");
            q.started(m);
            check(!q.failed(m), "fails once");
            check(q.peek(m) && m.attempts == 1, "one attempt");
            q.started(m);
            // dies during the second
        }
        barch::mq::queue q(path, {barch::sync_when::never, 0}, 3);
        barch::mq::message m;
        check(q.peek(m) && m.attempts == 2, "two attempts after the restart");
    }

    /*
     * Damage in the middle or at the end of the file - TODO 515. Each message
     * below is "mNNN", so a 20 byte record in a 24 byte element: the first at
     * 32 (after the queue file's header), the second at 56, the third at 80.
     * Below `each` a crash can leave any of these, since nothing orders an
     * element's bytes against the header that counts it.
     */
    const auto poke = [&](uint64_t at, const std::vector<uint8_t>& bytes) {
        const int fd = ::open(path.c_str(), O_RDWR);
        if (fd < 0) return;
        if (::pwrite(fd, bytes.data(), bytes.size(), (off_t) at) != (ssize_t) bytes.size())
            std::perror("pwrite");
        ::close(fd);
    };
    const auto three = [&]() {
        fresh();
        barch::mq::queue q(path, {barch::sync_when::never, 0});
        q.publish("m001");
        q.publish("m002");
        q.publish("m003");
    };
    // opens it, and says what came back: every message, then whether a
    // publish after it works
    const auto reopen = [&](std::vector<std::string>& got, bool& opened, bool& publishes,
                            std::string& why) {
        got.clear();
        opened = publishes = false;
        try {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            opened = true;
            barch::mq::message m;
            while (got.size() < 10 && q.peek(m)) {
                got.push_back(m.data);
                q.remove();
            }
            q.publish("after");
            publishes = q.peek(m) && m.data == "after";
        } catch (const std::exception& e) {
            why = e.what();
        }
    };
    const auto joined = [](const std::vector<std::string>& v) {
        std::string s;
        for (const auto& x : v) s += (s.empty() ? "" : ",") + x;
        return s.empty() ? std::string("nothing") : s;
    };

    std::printf("a record that fails its checksum in the middle - TODO 515\n");
    {
        three();
        poke(56 + 4 + 16, {'X'});                   // a byte of m002's payload
        std::vector<std::string> got;
        bool opened = false, publishes = false;
        std::string why;
        reopen(got, opened, publishes, why);
        check(opened, "it opens (" + (why.empty() ? std::string("ok") : why) + ")");
        // the record after it verifies, so its length was right: only it is lost
        check(joined(got) == "m001,m003", "only it is lost (" + joined(got) + ")");
        check(publishes, "and it takes a publish");
    }

    std::printf("two bad records in a row: nothing after the first is trusted - TODO 515\n");
    {
        three();
        poke(56 + 4 + 16, {'X'});                   // m002's payload
        poke(80 + 4 + 16, {'X'});                   // and m003's
        std::vector<std::string> got;
        bool opened = false, publishes = false;
        std::string why;
        reopen(got, opened, publishes, why);
        check(opened, "it opens (" + (why.empty() ? std::string("ok") : why) + ")");
        check(joined(got) == "m001", "what came before them comes back (" + joined(got) + ")");
        check(publishes, "and it takes a publish");
    }

    std::printf("a bad record at the end is cut off - TODO 515\n");
    {
        three();
        poke(80 + 4 + 16, {'X'});                   // m003's payload, the last record
        std::vector<std::string> got;
        bool opened = false, publishes = false;
        std::string why;
        reopen(got, opened, publishes, why);
        check(opened, "it opens (" + (why.empty() ? std::string("ok") : why) + ")");
        check(joined(got) == "m001,m002", "the two before it come back (" + joined(got) + ")");
        check(publishes, "and a publish after it lands where it can be read");
    }

    std::printf("an impossible length in the middle - TODO 515\n");
    {
        three();
        poke(56, {0xFF, 0xFF, 0xFF, 0xF0});         // m002's length
        std::vector<std::string> got;
        bool opened = false, publishes = false;
        std::string why;
        reopen(got, opened, publishes, why);
        check(opened, "it opens (" + (why.empty() ? std::string("ok") : why) + ")");
        check(joined(got) == "m001", "what came before it comes back (" + joined(got) + ")");
        check(publishes, "and it takes a publish");
    }

    std::printf("an impossible length on the last element - TODO 515\n");
    {
        three();
        poke(80, {0xFF, 0xFF, 0xFF, 0xF0});         // m003's length
        std::vector<std::string> got;
        bool opened = false, publishes = false;
        std::string why;
        reopen(got, opened, publishes, why);
        check(opened, "it opens (" + (why.empty() ? std::string("ok") : why) + ")");
        check(joined(got) == "m001,m002", "the two before it come back (" + joined(got) + ")");
        check(publishes, "and it takes a publish");
    }

    std::printf("a wrong length that still fits in the ring - TODO 515\n");
    {
        three();
        poke(56, {0x00, 0x00, 0x01, 0x00});         // m002 claims 256 bytes
        std::vector<std::string> got;
        bool opened = false, publishes = false;
        std::string why;
        reopen(got, opened, publishes, why);
        check(opened, "it opens (" + (why.empty() ? std::string("ok") : why) + ")");
        check(joined(got) == "m001", "only what came before it comes back (" + joined(got) + ")");
        check(publishes, "and it takes a publish");
    }

    std::printf("batches - TODO 1011\n");
    {
        fresh();
        const auto seqs = [](const std::vector<barch::mq::message>& ms) {
            std::string s;
            for (const auto& m : ms)
                s += (s.empty() ? "" : ",") + std::to_string(m.sequence);
            return s;
        };
        std::vector<barch::mq::message> got;
        std::string got_s;
        const auto take = [&](barch::mq::queue& q, uint32_t n) -> std::string {
            return q.peek_batch(got, n) ? seqs(got) : std::string("none");
        };
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            q.publish("a");
            q.publish("b");
            barch::mq::message m;
            check(q.peek(m), "a head to start");
            q.started(m);                           // a marker between b and c
            q.publish("c");
            q.publish("d");
            q.publish("e");
            // the head's attempt is only counted by a reopen, so it batches here
            got_s = take(q, 3);
            check(got_s == "1,2,3", "three from the head, in order, past the marker (" + got_s + ")");
            check(got[1].data == "b" && got[2].data == "c", "with their bytes");
            q.remove(3);
            check(q.size() == 2, "removing three leaves two");
            got_s = take(q, 10);
            check(got_s == "4,5", "a batch stops at the tail (" + got_s + ")");
            got_s = take(q, 1);
            check(got_s == "4", "a limit of one is the head alone");

            q.batch_failed(5);
            got_s = take(q, 10);
            check(got_s == "4", "after a failed batch the head goes alone (" + got_s + ")");
            check(got[0].attempts == 0, "and nothing was counted against it");
            q.remove();
            got_s = take(q, 10);
            check(got_s == "5", "so does the rest of that batch (" + got_s + ")");
            q.remove(1);
            q.publish("f");
            q.publish("g");
            got_s = take(q, 10);
            check(got_s == "6,7", "and what came after batches again (" + got_s + ")");

            q.failed(got[0]);
            got_s = take(q, 10);
            check(got_s == "6" && got[0].attempts == 1,
                  "a head that failed goes alone, with its count (" + got_s + ")");
            q.remove(5);
            check(q.empty() && !q.peek_batch(got, 10), "removing more than there are empties it");
        }
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            q.publish("h");
            q.publish("i");
            got_s = take(q, 10);
            check(got_s == "8,9", "sequences carry on after a reopen (" + got_s + ")");
            q.started(got.front());
        }
        {
            // a batch that started and never ended: the head's marker counts it
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            got_s = take(q, 10);
            check(got_s == "8" && got[0].attempts == 1, "a batch cut short goes again from its head alone (" + got_s + ")");
            q.remove();
            got_s = take(q, 10);
            check(got_s == "9" && got[0].attempts == 0, "and the next one is not blamed (" + got_s + ")");
        }
    }

    std::printf("a batch's removals wait for a checkpoint - TODO 1011\n");
    {
        fresh();
        {
            barch::mq::queue q(path, {barch::sync_when::checkpoint, 0});
            for (int i = 0; i < 6; ++i)
                q.publish("m" + std::to_string(i));
            std::vector<barch::mq::message> got;
            check(q.peek_batch(got, 4) && got.size() == 4, "four out");
            q.remove(4);
            const auto mark = q.removal_mark();
            check(q.peek_batch(got, 4) && got.size() == 2, "two left");
            q.remove(2);
            q.checkpoint(mark);                     // the first four only
        }
        barch::mq::queue q(path, {barch::sync_when::checkpoint, 0});
        std::vector<barch::mq::message> got;
        check(q.peek_batch(got, 10) && got.size() == 2 && got[0].data == "m4" && got[1].data == "m5",
              "a reopen gives back the batch past the checkpoint");
    }

    std::printf("set_policy from checkpoint, empty remove(), and damaged .dead repair - TODO 1290\n");
    {
        // set_policy switching away from checkpoint commits held removals first
        fresh();
        {
            barch::mq::queue q(path, {barch::sync_when::checkpoint, 0});
            q.publish("m1");
            q.publish("m2");
            barch::mq::message m;
            check(q.peek(m) && m.data == "m1", "peek m1 under checkpoint");
            q.started(m);
            q.remove();
            // now m1 is held-removed; switch away from checkpoint
            q.set_policy({barch::sync_when::each_add, 0});
            check(q.size() == 1, "size stays 1 after policy switch");
            check(q.peek(m) && m.data == "m2", "head stays m2 after policy switch");
        }
        {
            barch::mq::queue q(path, {barch::sync_when::each_add, 0});
            barch::mq::message m;
            check(q.size() == 1 && q.peek(m) && m.data == "m2",
                  "reopen after policy switch keeps m1 committed");
        }

        // 0-arg remove() on empty queue holding only the keeper marker is a safe no-op
        fresh();
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0});
            const auto s1 = q.publish("only");
            q.remove();
            check(q.empty() && q.size() == 0, "empty after removing last message");
            q.remove();
            q.remove();
            check(q.empty() && q.size() == 0, "extra 0-arg remove() leaves keeper marker intact");
            check(q.publish("next") == s1 + 1, "sequence still advances past drained message");
        }

        // damaged .dead file is repaired on open instead of permanently breaking dead lettering
        fresh();
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0}, 1);
            q.publish("dead1");
            q.publish("dead2");
            barch::mq::message m;
            check(q.peek(m) && q.failed(m), "first message dead-lettered");
            check(q.peek(m) && q.failed(m), "second message dead-lettered");
            check(q.dead_size() == 2, "two dead letters on disk");
        }
        // corrupt the second dead letter's length header in .dead (first record is 32 + 4 + 16 + 5 = 57)
        {
            const int dfd = ::open(dead.c_str(), O_RDWR);
            if (dfd >= 0) {
                const uint8_t wild[4] = {0xFF, 0xFF, 0xFF, 0xF0};
                if (::pwrite(dfd, wild, sizeof wild, 32 + 4 + 16 + 5) != (ssize_t) sizeof wild)
                    std::perror("pwrite dead");
                ::close(dfd);
            }
        }
        {
            barch::mq::queue q(path, {barch::sync_when::never, 0}, 1);
            check(q.dead_size() == 1, "damaged tail in .dead was repaired on open");
            barch::mq::message d;
            check(q.peek_dead(d) && d.data == "dead1", "first dead letter survives repair");
            q.publish("dead3");
            barch::mq::message m;
            check(q.peek(m) && q.failed(m), "new dead letter succeeds after .dead repair");
            check(q.dead_size() == 2, "dead_size is 2 after adding new dead letter");
        }
    }

    ::unlink(path.c_str());
    ::unlink(dead.c_str());
    std::printf("\n%s\n", failures == 0 ? "all message queue checks pass"
                                       : "FAILURES: see above");
    return failures == 0 ? 0 : 1;
}
