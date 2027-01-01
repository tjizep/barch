//
// Created by linuxlite on 3/12/25.
//

#ifndef NODE_IMPL_H
#define NODE_IMPL_H
#include "node_content.h"

/**
*  these are virtualized variable pointer nodes for external storage and or memory reduction using
*  pointer offsets or compression
*/
namespace art {

    /**
     * variable pointer size node with 4 children
     */
    template<typename IntegerPtr>
    struct node4_v final : public encoded_node_content<4, 4, node_4, IntegerPtr> {
        typedef encoded_node_content<4, 4, node_4, IntegerPtr> this_type;

        [[nodiscard]] uint8_t type() const override {
            return node_4;
        }

        node4_v() = default;

        explicit node4_v(logical_address address) {
            node4_v::from(address);
        }

        explicit node4_v(logical_address address, node_data *data) {
            node4_v::from(address, data);
        }

        [[nodiscard]] node_ptr_storage get_storage() const override {
            node_ptr_storage storage;
            storage.emplace<node4_v>(*this);
            return storage;
        }

        using this_type::copy_from;
        using this_type::remove_child;
        using this_type::set_child;
        using this_type::add_child;
        using this_type::has_child;

        using this_type::data;
        using this_type::get_child;
        using this_type::nd;
        using this_type::insert_type;
        using this_type::index;

        void remove(node_ptr &ref, unsigned pos, unsigned char) override {
            remove_child(pos);
            // Remove nodes with only a single child
            if (nd().occupants == 1) {
                node_ptr child = get_child(0);
                if (!child.is_leaf) {
                    // Snapshot parent fields before child.modify() can remap the arena - TODO 1282.
                    const auto &src = nd();
                    const unsigned p_len = src.prefix_len();
                    const unsigned p_desc = src.descendants;
                    const unsigned char p_key = src.keys[0];
                    unsigned char merged[max_prefix_llength]{};
                    unsigned prefix = p_len;
                    memcpy(merged, src.partial, std::min<unsigned>(prefix, max_prefix_llength));
                    if (prefix < max_prefix_llength) {
                        merged[prefix] = p_key;
                        ++prefix;
                    }
                    if (prefix < max_prefix_llength) {
                        const auto &cd = child->data();
                        const unsigned sub_prefix = std::min<
                            unsigned>(cd.prefix_len(), max_prefix_llength - prefix);
                        memcpy(merged + prefix, cd.partial, sub_prefix);
                        prefix += sub_prefix;
                    }
                    // this seems counter-intuitive but the trace update at the end will fix it
                    auto &cmod = child.modify()->data();
                    cmod.descendants = p_desc;
                    // Store the prefix in the child
                    memcpy(cmod.partial, merged, std::min<unsigned>(prefix, max_prefix_llength));
                    cmod.set_prefix_len(cmod.prefix_len() + p_len + 1);
                }
                ref = child;
                free_node(this);
            }
        }

        unsigned add_child_inner(unsigned char c, node_ptr child) override {
            unsigned idx = index(c, gt);
            auto &dat = nd();
            // Shift to make room
            memmove(dat.keys + idx + 1, dat.keys + idx, data().occupants - idx);
            memmove(dat.children.data + idx + 1, dat.children.data + idx,
                    (data().occupants - idx) * sizeof(IntegerPtr));
            insert_type(idx);
            // Insert element
            dat.keys[idx] = c;
            set_child(idx, child);
            if (!child.is_leaf) {
                dat.descendants += child->data().descendants;
            }
            ++dat.occupants;
            if (!this->check_data()) {
                abort_with("check failed");
            }
            return idx;
        }

        unsigned add_child(unsigned char c, node_ptr &ref, node_ptr child) override {
            if (data().occupants < 4) {
                if (this->ok_children({child}))
                    return add_child_inner(c, child);
                return this->expand_pointers(ref, {child}).modify()->add_child_inner(c, child);
            } else {
                auto new_node = this->allocate_node(node_16, {child});
                auto *nm = new_node.modify();
                // Copy the child pointers and the key map
                nm->set_children(0, this, 0, data().occupants);
                nm->set_keys(nd().keys, data().occupants);
                nm->copy_header(this);
                ref = new_node;
                free_node(this);
                return nm->add_child(c, ref, child);
            }
        }

        [[nodiscard]] node_ptr last() const override {
            auto &dat = nd();
            unsigned idx = dat.occupants - 1;
            return get_child(idx);
        }

        [[nodiscard]] std::pair<trace_element, bool> lower_bound_child(unsigned char c) const override {
            auto &d = nd();

            for (unsigned i = 0; i < d.occupants; i++) {
                if (d.keys[i] >= c && d.children[i].exists()) {
                    return {{this, get_child(i), i, d.keys[i]}, d.keys[i] == c};
                }
            }
            return {{nullptr, nullptr, d.occupants}, false};
        }

        [[nodiscard]] trace_element next(const trace_element &te) const override {
            unsigned i = te.child_ix + 1;
            if (i < this->data().occupants) {
                return {this, this->get_child(i), i, nd().keys[i]};
            }
            return {};
        }

        [[nodiscard]] trace_element previous(const trace_element &te) const override {
            unsigned i = te.child_ix;
            if (i > 0) {
                return {this, get_child(i - 1), i - 1, nd().keys[i - 1]};
            }
            return {};
        }
    };

    typedef node4_v<int32_t> node4_4;
    typedef node4_v<uintptr_t> node4_8;
    /**
     * Variable pointer node with 16 children
     */
    template<typename IPtrType>
    struct node16_v final : public
            encoded_node_content<16, 16, node_16, IPtrType> {
        typedef encoded_node_content<16, 16, node_16, IPtrType> Parent;
        typedef encoded_node_content<16, 16, node_16, IPtrType> this_type;

        [[nodiscard]] uint8_t type() const override {
            return node_16;
        }

        node16_v() = default;

        explicit node16_v(logical_address address) {
            node16_v::from(address);
        }

        explicit node16_v(logical_address address, node_data *data) {
            node16_v::from(address, data);
        }

        [[nodiscard]] node_ptr_storage get_storage() const override {
            node_ptr_storage storage;
            storage.emplace<node16_v>(*this);
            return storage;
        }
#if 0
        [[nodiscard]] unsigned index(unsigned char c, unsigned operbits) const override
        {
            auto& dat = this->nd();
            if (operbits == gt) {
                return std::min<unsigned>(dat.occupants,simd::first_byte_gt(dat.keys,16,c));
            }
            if (operbits == eq) {
                return std::min<unsigned>(dat.occupants,simd::first_byte_eq(dat.keys,16,c));
            }
            return Parent::index(c, operbits);
        }
#endif

        // unsigned pos = l - children;
        void remove(node_ptr &ref, unsigned pos, unsigned char) override {
            this->remove_child(pos);

            if (this->data().occupants == 3) {

                auto new_node = this->allocate_node(node_4, {});
                new_node.modify()->copy_header(this);
                new_node.modify()->set_keys(this->nd().keys, 3);
                new_node.modify()->set_children(0, this, 0, 3);

                ref = new_node;
                free_node(this); // ???
            }
        }

        unsigned add_child_inner(unsigned char c, node_ptr child) override {
            unsigned idx = this->index(c, gt);
            auto &dat = this->nd();
            // Shift to make room
            memmove(dat.keys + idx + 1, dat.keys + idx, dat.occupants - idx);
            memmove(dat.children.data + idx + 1, dat.children.data + idx,
                    (dat.occupants - idx) * sizeof(IPtrType));
            this->insert_type(idx);
            // Insert element
            dat.keys[idx] = c;
            this->set_child(idx, child);
            if (!child.is_leaf) {
                dat.descendants += child->data().descendants;
            }
            ++dat.occupants;
            if (!this->check_data()) {
                abort_with("check failed");
            }

            return idx;
        }

        unsigned add_child(unsigned char c, node_ptr &ref, node_ptr child) override {
            if (this->data().occupants < 16) {
                if (this->ok_children({child}))
                    return add_child_inner(c, child);
                return this->expand_pointers(ref, {child}).modify()->add_child_inner(c, child);
            } else {
                auto new_node = this->allocate_node(node_48, {child});
                auto *nm = new_node.modify();
                // Copy the child pointers and populate the key map
                const unsigned occ = this->data().occupants;
                nm->set_children(0, this, 0, occ);
                unsigned char keys[16];
                memcpy(keys, this->nd().keys, occ);
                for (unsigned i = 0; i < occ; i++) {
                    nm->set_key(keys[i], i + 1);
                }
                nm->copy_header(this);
                ref = new_node;
                free_node(this);
                return nm->add_child(c, ref, child);
            }
        }

        [[nodiscard]] node_ptr last() const override {
            return this->get_child(this->data().occupants - 1);
        }


        [[nodiscard]] std::pair<trace_element, bool> lower_bound_child(unsigned char c) const override {
#if 0
            unsigned mask = (1 << this->data().occupants) - 1;
            unsigned bf = bits_oper16(this->nd().keys, simd::nuchar<16>(c), mask, OPERATION_BIT::eq | OPERATION_BIT::gt);
            // inverse logic
            if (bf)
            {
                unsigned i = __builtin_ctz(bf);
                return {{this, this->get_child(i), i}, this->nd().keys[i] == c};
            }
#else
            auto &d = this->nd();

            for (unsigned i = 0; i < d.occupants; i++) {
                if (d.keys[i] >= c && d.children[i].exists()) {
                    return {{this, this->get_child(i), i, d.keys[i]}, d.keys[i] == c};
                }
            }
            return {{nullptr, nullptr, d.occupants}, false};
#endif
            return {{nullptr, nullptr, this->data().occupants}, false};
        }

        [[nodiscard]] trace_element next(const trace_element &te) const override {
            unsigned i = te.child_ix + 1;
            auto &dat = this->nd();
            if (i < dat.occupants) {
                return {this, this->get_child(i), i, dat.keys[i]}; // the keys are ordered so fine I think
            }
            return {};
        }

        [[nodiscard]] trace_element previous(const trace_element &te) const override {
            unsigned i = te.child_ix;
            if (i > 0) {
                auto &dat = this->nd();
                return {this, this->get_child(i - 1), i - 1, dat.keys[i - 1]}; // the keys are ordered so fine I think
            }
            return {};
        }
    };

    typedef node16_v<int32_t> node16_4;
    typedef node16_v<uintptr_t> node16_8;
    /**
     * Node with 48 children, but
     * a full 256 byte field.
     */
    template<typename PtrEncodedType>
    struct node48 final : public encoded_node_content<48, 256, node_48, PtrEncodedType> {
        typedef encoded_node_content<48, 256, node_48, PtrEncodedType> this_type;

        using this_type::copy_from;
        using this_type::remove_child;
        using this_type::set_child;
        using this_type::add_child;
        using this_type::has_child;

        using this_type::data;
        using this_type::get_child;
        using this_type::nd;
        using this_type::insert_type;
        using this_type::index;

        node48() = default;

        explicit node48(logical_address address) {
            node48::from(address);
        }

        explicit node48(logical_address address, node_data *data) {
            node48::from(address, data);
        }

        [[nodiscard]] node_ptr_storage get_storage() const override {
            node_ptr_storage storage;
            storage.emplace<node48>(*this);
            return storage;
        }

        [[nodiscard]] uint8_t type() const override {
            return node_48;
        }

        [[nodiscard]] unsigned index(unsigned char c) const override {
            unsigned i = nd().keys[c];
            if (i)
                return i - 1;
            return 256;
        }

        void remove(node_ptr &ref, unsigned pos, unsigned char key) override {
            if ((unsigned) nd().keys[key] - 1 != pos) {
                abort();
            }
            if (nd().keys[key] == 0) {
                return;
            }
            if (nd().children[pos].empty()) {
                abort();
            }
            nd().keys[key] = 0;
            nd().children[pos] = nullptr;
            nd().types[pos] = false;
            --nd().occupants;

            if (data().occupants == 12) {
                auto new_node = this->allocate_node(node_16, {});
                new_node.modify()->copy_header(this);
                unsigned child = 0;
                for (unsigned i = 0; i < 256; i++) {
                    pos = nd().keys[i];
                    if (pos) {
                        node_ptr nn = get_child(pos - 1);
                        if (nn.null()) {
                            abort();
                        }
                        new_node.modify()->set_key(child, i);
                        new_node.modify()->set_child(child, nn);
                        child++;
                    }
                }
                ref = new_node;
                free_node(this);
            }
        }

        unsigned add_child_inner(unsigned char c, node_ptr child) override {
            unsigned pos = 0;
            auto &dat = this->nd();
            // The simd optimization below seems to provide benefits
            // I leave the original here for reference or if
            // some bug emerges
            //while (dat.children[pos].exists()) pos++;
            pos = simd::first_byte_eq(dat.types, node48::KEY_COUNT, 0);

            // not we do not need to call insert_type an empty child is found
            set_child(pos, child);
            dat.keys[c] = pos + 1;
            if (!child.is_leaf) {
                dat.descendants += child->data().descendants;
            }
            ++dat.occupants;
            if (!this->check_data()) {
                abort_with("check failed");
            }
            return pos;
        }

        unsigned add_child(unsigned char c, node_ptr &ref, node_ptr child) override {
            if (nd().occupants < 48) {
                if (this->ok_children({child}))
                    return add_child_inner(c, child);
                return this->expand_pointers(ref, {child}).modify()->add_child_inner(c, child);
            } else {
                auto new_node = this->allocate_node(node_256, {child});
                auto *nm = new_node.modify();
                // Do not hold nd() across expand_pointers(), which can remap the arena - TODO 1282.
                for (unsigned i = 0; i < 256; i++) {
                    const uint8_t slot = nd().keys[i];
                    if (slot) {
                        node_ptr nc = get_child(slot - 1);
                        if (nc.null()) {
                            abort();
                        }
                        if (!nm->ok_children({nc})) {
                            new_node = nm->expand_pointers({nc});
                            nm = new_node.modify();
                        }
                        nm->set_child(i, nc);
                    }
                }
                nm->copy_header(this);
                const auto occ = nm->data().occupants;
                statistics::node256_occupants += occ;
                owned_content_stats::bump(this->get_logical().owned.occupants, (int64_t) occ);
                ref = new_node;
                free_node(this);
                return nm->add_child(c, ref, child);
            }
        }

        [[nodiscard]] node_ptr last() const override {
            return get_child(last_index().first);
        }

        [[nodiscard]] std::pair<unsigned, uint8_t> last_index() const override {
            unsigned idx = 255;
            auto &dat = nd();
            while (!dat.keys[idx]) idx--;
            // the key byte is idx. It answered the slot, so previous() from the last
            // child started at the wrong byte - TODO 1117
            return {dat.keys[idx] - 1, (uint8_t) idx};
        }

        [[nodiscard]] std::pair<unsigned, uint8_t> first_index() const override {
            unsigned uc = 0; // ?
            unsigned i;
            auto &dat = nd();
            for (; uc < 256; uc++) {
                i = dat.keys[uc];
                if (i > 0) {
                    return {i - 1, uc};
                }
            }
            return {256, uc}; // ??
        }

        [[nodiscard]] std::pair<trace_element, bool> lower_bound_child(unsigned char c) const override {
            /*
            * find first not less than
            * todo: make lb faster by adding bit map index and using __builtin_ctz as above
            */
            unsigned uc = c;
            unsigned i = 0;
            auto &dat = this->nd();
            int test = simd::first_byte_gt(dat.keys + uc, 256 - uc, 0) + uc;
            if (test < 256) {
                i = dat.keys[test];
                trace_element te = {this, get_child(i - 1), i - 1, (uint8_t) test};
                // a match is the key byte found being the one asked for. `i` is the
                // child's slot, and a slot that happened to equal `c` sent the search
                // down into a bigger child, past its smallest keys - TODO 652
                return {te, test == (int) c};
            }
#if 0
            for (; uc < 256; uc++)
            {
                i = dat.keys[uc];
                if (i > 0)
                {
                    if (test!=i)
                    {
                        log({"failed test?"});
                    }
                    trace_element te = {this, get_child(i - 1), i - 1,(uint8_t)uc};
                    return {te, (i == c)};
                }
            }
#endif
            return {{nullptr, nullptr, 256}, false};
        }

        // the child before te: it began at te.k itself, so it answered te, and it
        // never looked at key byte 0 - TODO 1117
        [[nodiscard]] trace_element previous(const trace_element &te) const override {
            auto &dat = this->nd();
            for (unsigned uc = te.k; uc-- > 0;) {
                unsigned i = dat.keys[uc];
                if (i > 0) {
                    return {this, get_child(i - 1), i - 1, (uint8_t) uc};
                }
            }
            return {};
        }

        [[nodiscard]] trace_element next(const trace_element &te) const override {
            unsigned uc = te.k + 1, i;
            auto &dat = this->nd();
            for (; uc < 256; uc++) {
                i = dat.keys[uc];
                if (i > 0) {
                    return {this, get_child(i - 1), i - 1, (uint8_t) uc};
                }
            }
            return {};
        }

        [[nodiscard]] virtual unsigned leaf_only_distance(unsigned start, unsigned &size) const {
            size = 0;
            return 0;
            unsigned r = start;
            auto &dat = nd();
            unsigned last_leaf = 256;

            for (; r < 256; ++r) {
                if (dat.types[r] != 0) {
                    if (dat.types[r] == non_leaf_type)
                        return last_leaf < 256 ? dat.keys[last_leaf] - 1 : 256;
                    ++size;
                    last_leaf = r;
                }
            }
            if (last_leaf < 256)
                return dat.keys[last_leaf] - 1;
            return 256;
        }
    };

    typedef node48<int32_t> node48_4;
    typedef node48<uintptr_t> node48_8;
    /**
     * variable pointer size node with 256 children
     */
    template<typename intptr_t>
    struct node256 final : public encoded_node_content<256, 0, node_256, intptr_t> {
        typedef encoded_node_content<256, 0, node_256, intptr_t> this_type;

        using this_type::set_child;
        using this_type::has_child;
        using this_type::data;
        using this_type::get_child;
        using this_type::nd;
        using this_type::has_any;

        node256() = default;

        explicit node256(logical_address address) {
            node256::from(address);
        }

        explicit node256(logical_address address, node_data *data) {
            node256::from(address, data);
        }

        [[nodiscard]] uint8_t type() const override {
            return node_256;
        }

        [[nodiscard]] node_ptr_storage get_storage() const {
            node_ptr_storage storage;
            storage.emplace<node256>(*this);
            return storage;
        }

        [[nodiscard]] unsigned index(unsigned char c) const override {
            if (nd().children[c].exists())
                return c;
            return 256;
        }

        void remove(node_ptr &ref, unsigned pos, unsigned char key) override {
            if (key != pos) {
                abort();
            }
            auto &dat = nd();
            dat.children[key] = nullptr;
            dat.types[key] = 0;
            --dat.occupants;
            --statistics::node256_occupants;
            --this->get_logical().owned.occupants;
            // Resize to a node48 on underflow, not immediately to prevent
            // trashing if we sit on the 48/49 boundary
            const auto occ = dat.occupants;
            if (occ == 37) {

                auto new_node = this->allocate_node(node_48, {});
                ref = new_node;
                new_node.modify()->copy_header(this);

                pos = 0;
                for (unsigned i = 0; i < 256; i++) {
                    if (has_any(i)) {
                        new_node.modify()->set_child(pos, get_child(i)); //[pos] = n->nd().children[i];
                        new_node.modify()->set_key(i, pos + 1);
                        pos++;
                    }
                }

                // Do not read through dat after allocate_node(), which can remap the arena - TODO 1282.
                statistics::node256_occupants -= occ;
                owned_content_stats::bump(this->get_logical().owned.occupants, -(int64_t) occ);
                free_node(this);
            }
        }

        unsigned add_child(unsigned char c, node_ptr &ref, node_ptr child) override {
            if (!this->ok_children({child})) {
                return this->expand_pointers(ref, {child}).modify()->add_child(c, ref, child);
            }
            if (!has_child(c)) {
                auto &dat = nd();
                ++statistics::node256_occupants;
                owned_content_stats::bump(this->get_logical().owned.occupants, 1);
                ++dat.occupants; // just to keep stats ok
                if (!child.is_leaf) {
                    dat.descendants += child->data().descendants;
                }
            }
            set_child(c, child);
            return c;
        }

        [[nodiscard]] node_ptr last() const override {
            return get_child(last_index().first);
        }

        [[nodiscard]] std::pair<unsigned, uint8_t> last_index() const override {
            auto &dat = nd();
            unsigned idx = 255;
            while (dat.children[idx].empty()) idx--;
            return {idx, idx};
        }

        [[nodiscard]] std::pair<unsigned, uint8_t> first_index() const override {
            auto &dat = nd();
            unsigned uc = 0; // ?
            for (; uc < 256; uc++) {
                if (dat.types[uc] > 0) {
                    return {(unsigned) uc, uc};
                }
            }
            return {uc, uc}; // ?
        }

        [[nodiscard]] std::pair<trace_element, bool> lower_bound_child(unsigned char c) const override {
            for (unsigned i = c; i < 256; ++i) {
                if (has_child(i)) {
                    // because nodes are ordered accordingly
                    return {{this, get_child(i), i, (uint8_t) i}, (i == c)};
                }
            }

            return {{nullptr, nullptr, 256}, false};
        }

        [[nodiscard]] trace_element next(const trace_element &te) const override {
            if (te.child_ix > 255) return {};

            //auto& dat = nd();
            //auto r = //simd::first_byte_gt(dat.keys+te.child_ix+1,256-te.child_ix-1,0);
            for (unsigned i = te.child_ix + 1; i < 256; ++i) {
                if (has_child(i)) {
                    return {this, get_child(i), i, (uint8_t) i};
                }
            }
            return {};
        }

        [[nodiscard]] trace_element previous(const trace_element &te) const override {
            // down to child 0: it stopped at 1 - TODO 1117
            for (unsigned i = te.child_ix; i-- > 0;) {
                // these aren't sparse so shouldn't take long
                if (has_child(i)) {
                    // because nodes are ordered accordingly
                    return {this, get_child(i), i, (uint8_t) i};
                }
            }
            return {};
        }

        [[nodiscard]] virtual unsigned leaf_only_distance(unsigned start, unsigned &size) const {
            unsigned r = start;
            auto &dat = nd();
            unsigned last_leaf = 256;
            size = 0;
            for (; r < 256; ++r) {
                if (dat.types[r] != 0) {
                    if (dat.types[r] == non_leaf_type)
                        return last_leaf;
                    ++size;
                    last_leaf = r;
                }
            }
            return last_leaf;
            //r = simd::count_chars(dat.types+start, size,leaf_type);
            //if ( simd::count_chars(dat.types+start,size,non_leaf_type)>0)
            //    return 0;
            //return r;
        };
    };

    typedef node256<int32_t> node256_4;
    typedef node256<uintptr_t> node256_8;
}
#endif //NODE_IMPL_H
