//
// The queue consumer, and the one way in for publishers - TODO 366.
//
#ifndef BARCH_QUEUE_SERVICE_H
#define BARCH_QUEUE_SERVICE_H

#include "cluster_hooks.h"
#include "key_space.h"
#include "queue_file.h"

#include <cstdint>
#include <string>
#include <vector>

namespace barch::mq {
    /**
     * Put a message on the queue called `name`.
     *
     * `sequence` comes back as the number the message was given, which a sender
     * can hold on to: delivery is at-least-once, so a handler may see the same
     * sequence twice, and this is the end of the string that lets the two sides
     * talk about the same message.
     *
     * False, with `err` filled in, when there is no queue by that name, when it
     * has nowhere to write, or when the write itself failed. A publish that
     * could not reach the file says so rather than returning a sequence nobody
     * will ever see - a queue that quietly drops is worse than no queue.
     *
     * It wakes the consumer before it returns, so the message is handled
     * immediately rather than at the next poll. The poll only exists for
     * messages a crash left behind.
     */
    bool publish(const std::string& name, const std::string& data,
                 uint64_t& sequence, std::string& err);

    /**
     * A queue's durability: everything barch::parse_durability takes, and
     * "checkpoint" - TODO 1008. Only a queue takes "checkpoint".
     */
    bool parse_durability(const std::string& text, sync_policy& into);

    /** one line per declared queue, as FUNCTIONS QUEUES reports it */
    std::string status();

    /**
     * Arm the consumer. A no-op until a server exists to schedule on, the same
     * as cron::start - barchd calls it once at boot and server::start() calls it
     * again once there is a listener, and the second call is the one that works.
     */
    void start();
    /** disarm the consumer, waiting up to 10 s for handlers still out: for shutdown */
    void stop();
    /**
     * Disarm the consumer without waiting, for server::start and stop - TODO
     * 517. A delivery settles itself on the queue whether or not its consumer
     * is still there, and the claim that keeps a second copy from being handed
     * out lives in the queue registry, so a restart has nothing to wait for.
     * It used to wait up to 10 s holding srv_mut.
     */
    void stop_no_wait();
    /** a declaration was written or removed, so look again now */
    void request_rescan();

    /**
     * Push every open queue whose durability is `timer` to the device - TODO
     * 515. `timer` means on_demand to the queue file, and nothing asked, so a
     * timer queue was never synced at all. Called from the maintenance tick,
     * where the change log's own timer sync is, and does the work at most once
     * a poll interval however many spaces call it.
     */
    void sync_timer_queues();

    /**
     * A checkpoint for every queue whose durability is `checkpoint` - TODO 1008.
     *
     * Such a queue never syncs on its own, and holds its removals back. Here
     * the removals so far become final, once the writes their handlers made
     * are on the device:
     *   1. take each queue's removal mark
     *   2. sync every space's change log
     *   3. make the removals up to each mark final, and sync each queue
     * Throws when a sync fails. Then nothing held is made final, and a restart
     * hands those messages out again.
     *
     * A write to the `checkpoint_key` setting's key calls it first. The writer
     * there (Debezium's offset store) treats the key as its own progress, so
     * the key must not get ahead of what the queues have made final.
     */
    void checkpoint_queues();

    /** push every space's change log to the device. Throws when one can't */
    void sync_change_logs();

    /*
     * A queue whose space is replicated with Raft - TODO 682.
     *
     * Its messages are meta keys in that space rather than a ring file, and every
     * change to them (a push, a delivery started, done or failed) is an entry in
     * the space's log that each member applies to its own copy. The entries start
     * with `log_word`, which no client command can be called, and carry what they
     * need (the queue's name, a sequence, max_attempts) so a member never looks at
     * anything but the space and the entry.
     */
    constexpr const char* log_word = "\x01QUEUE";

    /**
     * Run one such entry on this member, from the cluster's command runner. `words`
     * starts with `log_word`. `reply` is what the leader's caller gets back. False
     * only when this member couldn't make the change, which the runner treats as a
     * member that no longer holds what the others do.
     */
    bool run_from_log(const barch::key_space_ptr& space, const std::vector<std::string>& words,
                      barch::cluster::reply_ptr& reply, std::string& err);
}

#endif //BARCH_QUEUE_SERVICE_H
