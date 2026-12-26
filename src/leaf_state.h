//
// Centralized leaf state interpretation for same-space reinsertion and
// shard-to-shard moves - TODO 1194.
//

#ifndef BARCH_LEAF_STATE_H
#define BARCH_LEAF_STATE_H

#include <cstddef>
#include <cstdint>
#include <functional>

#include "abstract_shard.h"
#include "art/nodes.h"
#include "sastam.h"

namespace barch {
    struct shard;

    // Flat single-buffer staging area for copied leaves (one byte vector + offsets).
    struct leaf_batch {
        heap::vector<uint8_t> bytes{};
        heap::vector<size_t> offsets{};

        void push(const art::leaf* l) {
            offsets.push_back(l->append_to(bytes));
        }
        [[nodiscard]] bool empty() const { return offsets.empty(); }
        [[nodiscard]] size_t count() const { return offsets.size(); }
        [[nodiscard]] size_t byte_size() const { return bytes.size(); }
        [[nodiscard]] const art::leaf* at(size_t i) const {
            return art::leaf::from_bytes(bytes.data() + offsets[i]);
        }
        void clear() {
            bytes.clear();
            offsets.clear();
        }
    };

    /**
     * Owns leaf state interpretation for same-space reinsertion and shard-to-shard moves.
     *
     * Callers outside shard.cpp (such as range_index) delegate leaf movement here instead
     * of unpacking tomb, compression, expiry, volatile, or placement flags themselves.
     */
    struct leaf_state {
        /**
         * Reinsert a same-space leaf snapshot into `dst`, keeping tomb, expiry, volatile,
         * and compressed state. `keep_hash_placement` preserves hashed vs tree layout
         * (for defrag); false places the leaf in the tree (for range moves and refiling).
         */
        static void reinsert(shard& dst, const art::leaf& l, bool keep_hash_placement = false);

        /**
         * Move up to `count` leaves off the top (`from_top = true`) or bottom of `from`
         * into `to`. Both shards must be write-locked by the caller.
         *
         * Top moves insert ascending into `to` (rolling back `to` on OOM so both shards
         * stay whole and partitioned) and remove descending from `from` so `from`'s LIFO
         * free list hands slots back in ascending address order.
         */
        static void move_from_end(const shard_ptr& from, const shard_ptr& to,
                                  size_t count, bool from_top,
                                  size_t batch_bytes, size_t& moved);

        /**
         * Move every misplaced leaf across `shards` (`dest_of(key) != src`) into
         * `shards[dest]`, in flat batches capped at `batch_bytes`. All shards must be
         * write-locked by the caller. Each batch inserts into destinations before
         * removing from sources and rolls back on OOM, incrementing `moved` as leaves
         * leave their source shards.
         */
        static void move_routed(const heap::vector<shard_ptr>& shards,
                                const std::function<size_t(art::value_type)>& dest_of,
                                size_t batch_bytes,
                                size_t& moved);
    };
}

#endif // BARCH_LEAF_STATE_H
