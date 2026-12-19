//
// The value of a found leaf as it was written - TODO 1126.
//

#ifndef BARCH_PLAIN_VALUE_H
#define BARCH_PLAIN_VALUE_H

#include <string>
#include "art/nodes.h"
#include "dictionary_compressor.h"
#include "value_type.h"

namespace barch {
    /**
     * A leaf's value as the writer gave it. A compressed leaf is decompressed with
     * its own space's dictionary. Readers ask here instead of checking the flag.
     * Each reader that checked it alone was one more place to forget: MGET
     * (TODO 1122), MOVE and COPY DB, INCR (TODO 1125).
     *
     * A decompressed view points into a buffer this thread reuses. Copy it before
     * the next decompress on this thread or before the leaf changes. Throws when
     * the space lacks the dictionary the value was compressed with - TODO 518.
     */
    inline art::value_type plain_value(const art::leaf* l, const art::node_ptr& n) {
        auto v = l->get_value();
        if (l->is_compressed())
            return dictionary::decompress(art::space_of(n), v);
        return v;
    }

    inline art::value_type plain_value(const art::node_ptr& n) {
        return plain_value(n.const_leaf(), n);
    }

    /**
     * A leaf made fit to write under another key or in another space - TODO 1132.
     * MOVE, COPY, RENAME and SPACES MERGE each did this their own way, and each
     * got some of it wrong.
     *
     * - The value is copied into `value`. Writing the target can move or free
     *   the leaf, so the caller must not hold its bytes.
     * - A compressed value stays compressed within one space. Going to another
     *   space, or when `plain` asks, it is decompressed with the source's
     *   dictionary. The target has its own. Throws when that fails, as GET does.
     * - The options carry the source's expiry and volatile flag, and never
     *   keep_ttl. A default key_options and leaf::options() both set it, and
     *   onto an existing key it kept the target's old TTL.
     * - Nothing says hash or tree. The target's shard decides - TODO 1130.
     */
    inline art::key_options carried(const art::leaf* l, const std::string& from,
                                    const std::string& to, std::string& value,
                                    bool plain = false) {
        art::key_options opts;
        opts.set_keep_ttl(false);
        opts.set_expiry(l->expiry_ms());
        opts.set_volatile(l->is_volatile());
        auto v = l->get_value();
        if (l->is_compressed()) {
            if (plain || from != to)
                v = dictionary::decompress(from, v);
            else
                opts.set_compressed(true);
        }
        value.assign(v.chars(), v.size);
        return opts;
    }

    inline art::key_options carried(const art::node_ptr& n, const std::string& to,
                                    std::string& value) {
        return carried(n.const_leaf(), art::space_of(n), to, value);
    }
}

#endif //BARCH_PLAIN_VALUE_H
