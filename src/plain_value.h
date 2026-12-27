//
// Forwarding helpers for decoded leaf reads and cross-space copies - TODO 1126, 1198.
//

#ifndef BARCH_PLAIN_VALUE_H
#define BARCH_PLAIN_VALUE_H

#include <string>
#include "leaf_state.h"

namespace barch {
    inline art::value_type plain_value(const art::leaf* l, const art::node_ptr& n) {
        return leaf_state::value(l, n);
    }

    inline art::value_type plain_value(const art::node_ptr& n) {
        return leaf_state::value(n);
    }

    inline art::key_options carried(const art::leaf* l, const std::string& from,
                                    const std::string& to, std::string& value,
                                    bool plain = false) {
        return leaf_state::carry(l, from, to, value, plain);
    }

    inline art::key_options carried(const art::node_ptr& n, const std::string& to,
                                    std::string& value) {
        return leaf_state::carry(n, to, value);
    }
}

#endif //BARCH_PLAIN_VALUE_H
