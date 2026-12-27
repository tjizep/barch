//
// Centralized leaf state interpretation, decoded reads, and transitions - TODO 1194, 1198.
//

#ifndef BARCH_LEAF_STATE_H
#define BARCH_LEAF_STATE_H

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

#include "abstract_shard.h"
#include "art/nodes.h"
#include "dictionary_compressor.h"
#include "sastam.h"

namespace barch {
    struct shard;
    namespace aof { struct record; }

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
     * Owns leaf state interpretation: visibility, decoded reads, cross-space carry,
     * expiry/compression transitions, AOF/tx encoding, and shard-to-shard moves.
     *
     * Callers outside shard.cpp delegate leaf state handling here instead of unpacking
     * tomb, compression, expiry, volatile, or placement flags themselves.
     */
    struct leaf_state {
        // ---- visibility and pinning queries ----

        [[nodiscard]] static bool is_live(const art::leaf* l) noexcept {
            return l && l->live();
        }
        [[nodiscard]] static bool is_live(const art::node_ptr& n) noexcept {
            return !n.null() && n.is_leaf && n.const_leaf()->live();
        }
        [[nodiscard]] static bool is_tomb(const art::leaf* l) noexcept {
            return l && !l->deleted() && l->is_tomb() && !l->expired();
        }
        [[nodiscard]] static bool is_tomb(const art::node_ptr& n) noexcept {
            return !n.null() && n.is_leaf && is_tomb(n.const_leaf());
        }
        [[nodiscard]] static bool can_pin(const art::leaf* l) noexcept {
            return l && !l->is_compressed() && !l->expiry_ms() && !l->is_volatile();
        }
        [[nodiscard]] static bool try_uncompressed(const art::leaf* l, art::value_type& out) noexcept {
            if (!l || l->is_compressed()) return false;
            out = l->raw_value();
            return true;
        }

        // ---- decoded reads and cross-space carry ----

        // Value as written, decompressed with `space`'s dictionary if needed.
        // A decompressed view points into a reused thread-local buffer.
        [[nodiscard]] static art::value_type value(const art::leaf* l, const std::string& space) {
            auto v = l->raw_value();
            if (l->is_compressed())
                return dictionary::decompress(space, v);
            return v;
        }
        [[nodiscard]] static art::value_type value(const art::leaf* l, const art::node_ptr& n) {
            return value(l, art::space_of(n));
        }
        [[nodiscard]] static art::value_type value(const art::node_ptr& n) {
            return value(n.const_leaf(), n);
        }

        // Copy value and build write options for writing a leaf under another key or space.
        static art::key_options carry(const art::leaf* l, const std::string& from,
                                      const std::string& to, std::string& out,
                                      bool plain = false) {
            art::key_options opts;
            opts.set_keep_ttl(false);
            opts.set_expiry(l->expiry_ms());
            opts.set_volatile(l->is_volatile());
            auto v = l->raw_value();
            if (l->is_compressed()) {
                if (plain || from != to)
                    v = dictionary::decompress(from, v);
                else
                    opts.set_compressed(true);
            }
            out.assign(v.chars(), v.size);
            return opts;
        }
        static art::key_options carry(const art::node_ptr& n, const std::string& to,
                                      std::string& out) {
            return carry(n.const_leaf(), art::space_of(n), to, out);
        }

        // ---- transaction hash and AOF record encoding ----

        [[nodiscard]] static uint64_t tx_hash_of(const art::leaf& l, const std::string& space);
        [[nodiscard]] static uint64_t tx_hash_of(const art::node_ptr& n);

        // Populate `r` from `l`: live -> plain `set`, tomb/expired -> `erase`.
        static void fill_record(const art::leaf& l, const std::string& space, aof::record& r);

        // ---- single-key leaf transitions ----

        // Clone `n` with `ttl` while keeping key, value, volatile, and compressed flags.
        static art::node_ptr with_expiry(alloc_pair& ap, const art::node_ptr& n,
                                         art::leaf::ExpiryType ttl);

        // Compress or decompress one plain key in `dst`, keeping expiry, volatile,
        // and hash/tree placement. Caller must hold `dst`'s write lock.
        static bool set_compressed(abstract_shard& dst, art::value_type key, bool compress);

        // ---- same-space reinsertion and shard-to-shard moves ----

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
