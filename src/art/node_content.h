//
// Created by linuxlite on 3/12/25.
//

#ifndef NODE_ABSTRACT_H
#define NODE_ABSTRACT_H
#include "nodes.h"
#include "../statistics.h"
#include "../simd.h"
#include "../logical_allocator.h"

namespace art {
    template<typename EncodingType>
    bool ok(const uint64_t n, uintptr_t base) {
        if (n == 0) return true;
        if (sizeof(EncodingType) == sizeof(uintptr_t)) return true;

        auto uval = n;

        int64_t ival = uval - base;
        int64_t imax = i64max<EncodingType>();
        int64_t imin = i64min<EncodingType>();
        return (ival > imin && ival < imax);
    }

    /*
     * Node data can sit at any byte offset. The allocator adds a check byte to
     * every allocation (test_memory) and doesn't round sizes up, and that layout
     * is in the file format. So the child arrays use these types, which tell the
     * compiler not to assume alignment. gcc 16 assumed it and vectorized
     * node256::last_index() into an aligned AVX-512 load, which faulted on an
     * odd address - TODO 837.
     *
     * They're declared here and picked by specialization. GCC ignores an
     * attribute on a typedef of a template parameter.
     */
    typedef int32_t unaligned_int32_t __attribute__((aligned(1)));
    typedef uintptr_t unaligned_uintptr_t __attribute__((aligned(1)));

    template<typename T> struct unaligned_of;
    template<> struct unaligned_of<int32_t> { typedef unaligned_int32_t type; };
    template<> struct unaligned_of<uintptr_t> { typedef unaligned_uintptr_t type; };

    static_assert(alignof(unaligned_int32_t) == 1);
    static_assert(alignof(unaligned_uintptr_t) == 1);
    static_assert(sizeof(unaligned_int32_t) == sizeof(int32_t));
    static_assert(sizeof(unaligned_uintptr_t) == sizeof(uintptr_t));

    template<typename EncodingType, bool IsLeaf>
    struct encoded_element {
    private:
        typedef typename unaligned_of<EncodingType>::type stored_type;
        stored_type &value;
        uintptr_t base;

    public:
        encoded_element(stored_type &value, uintptr_t base) : value(value), base(base) {
        }

        encoded_element &operator=(std::nullptr_t) {
            value = 0;
            return *this;
        }

        encoded_element &operator=(const node_ptr &t) {
            if (t.is_leaf != IsLeaf) {
                abort();
            }
            if (t.is_leaf) {
                set_leaf(t.logical);
            } else if (!t.null()) {
                set_node(t.get_node());
            } else {
                value = 0;
            }
            return *this;
        }

        void set_leaf(const logical_leaf &ptr) {
            if (!IsLeaf) {
                abort();
            }
            if (ptr.null()) {
                value = 0;
                return;
            }
            if constexpr (sizeof(EncodingType) == 4) {
                if (ptr.address() >= art::ptr4_limit()) {
                    abort_with("invalid address");
                }
            } else if (ptr.address() > std::numeric_limits<EncodingType>::max()) {
                abort_with("invalid address");
            }
            value = ptr.address();
        }

        [[nodiscard]] node_ptr get_leaf(alloc_pair& alloc) const {
            if (!IsLeaf) {
                abort();
            }
            return logical_address(value,&alloc);
        }

        void set_node(const node *ptr) {
            if (IsLeaf) {
                abort();
            }
            if (ptr == nullptr) {
                value = 0;
                return;
            }
            if constexpr (sizeof(EncodingType) == sizeof(uintptr_t)) {
                value = ptr->get_address().address();
                return;
            }
            if (ptr->get_address().address() >= art::ptr4_limit()) {
                abort_with("invalid node address");
            }
            value = (ptr->get_address().address() - base);
        }

        [[nodiscard]] node_ptr modify() {
            if (IsLeaf) {
                abort();
            }
            if (value == 0) {
                return nullptr;
            }
            return resolve_write_node(logical_address((int64_t) value + base));
        }

        [[nodiscard]] node_ptr get_node(alloc_pair& alloc) const {
            if (IsLeaf) {
                abort_with("this cannot be a leaf");
            }
            if (value == 0) {
                return nullptr;
            }
            return resolve_read_node(logical_address((int64_t) value + base, &alloc));
        }

        [[nodiscard]] node_ptr as_leaf(logical_address parent) const  {
            return get_leaf(parent.get_ap<alloc_pair>());
        }

        [[nodiscard]] node_ptr as_node(logical_address parent) const  {
            return get_node(parent.get_ap<alloc_pair>());
        }

        [[nodiscard]] node_ptr cget() const {
            if (IsLeaf) {
                abort();
            }
            if (value == 0) {
                return nullptr;
            }
            return resolve_read_node(logical_address((int64_t) value + base));
        }

        encoded_element &operator=(const node *ptr) {
            set_node(ptr);
            return *this;
        }

        encoded_element &operator=(const logical_address ptr) {
            set_leaf(ptr);
            return *this;
        }

        [[nodiscard]] bool exists() const {
            return value != 0;
        }

        [[nodiscard]] bool empty() const {
            return value == 0;
        }
    };

    template<typename EncodedType, bool IsLeaf, int SIZE>
    struct node_array {
        typedef encoded_element<EncodedType, IsLeaf> ProxyType;
        typedef typename unaligned_of<EncodedType>::type StoredType;
        StoredType data[SIZE]{};

        [[nodiscard]] uintptr_t get_offset() const {
            return 0;
        }

        [[nodiscard]] bool ok(const node_ptr &n) const {
            if (n.null()) return true;
            if constexpr (sizeof(EncodedType) == 4) {
                return n.logical.address() < art::ptr4_limit();
            }
            return n.logical.address() < std::numeric_limits<EncodedType>::max();
            //return art::ok<EncodedType>(n.logical.address(),get_offset());
        }

        ProxyType operator[](unsigned at) {
            return ProxyType(data[at], get_offset());
        }

        ProxyType operator[](unsigned at) const {
            return ProxyType(const_cast<StoredType &>(data[at]), get_offset());
        }
    };

    /**
     * node content to do common things related to keys and pointers on each node
     */
    template<unsigned SIZE, unsigned KEYS, uint8_t node_type, typename i_ptr_t>
    struct encoded_node_content : public node, private node::node_proxy {
        // test somewhere that sizeof ChildElementType == sizeof LeafElementType
        const static unsigned KEY_COUNT = KEYS;
        typedef i_ptr_t IntPtrType;
        typedef i_ptr_t ChildElementType;
        typedef i_ptr_t LeafElementType;
        typedef node_array<i_ptr_t, false, SIZE> ChildArrayType;
        typedef node_array<i_ptr_t, true, SIZE> LeafArrayType;

        node_data &data() override {
            return *refresh_cache<encoded_data>();
        }

        [[nodiscard]] const node_data &data() const override {
            return *refresh_cache<encoded_data>();
        }

        /*
         * The layout from before the unaligned types, which saved nodes hold.
         * The element type aligned the arrays, so padding sat before them.
         * The unaligned types drop it, so encoded_data puts it back by hand -
         * TODO 837.
         */
        struct legacy_data : node_data {
            unsigned char keys[KEYS]{};
            uint8_t types[SIZE]{};
            i_ptr_t children[SIZE]{};
        };
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Winvalid-offsetof"
        static constexpr size_t legacy_gap =
                offsetof(legacy_data, children) - offsetof(legacy_data, types) - SIZE;
#pragma GCC diagnostic pop

        struct encoded_data : node_data {
            unsigned char keys[KEYS]{};

            uint8_t types[SIZE]{};

            uint8_t gap[legacy_gap]{};

            union {
                LeafArrayType leaves{};
                ChildArrayType children;
            };
        };
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Winvalid-offsetof"
        static_assert(offsetof(encoded_data, types) == offsetof(legacy_data, types));
        static_assert(offsetof(encoded_data, leaves) == offsetof(legacy_data, children));
        static_assert(sizeof(encoded_data) == sizeof(legacy_data));
#pragma GCC diagnostic pop

        encoded_data &nd() {
            return *refresh_cache<encoded_data>();
        }

        const encoded_data &nd() const {
            return *refresh_cache<encoded_data>();
        }

        node_ptr create_node(alloc_pair& alloc) {
            create_data(alloc);
            return this;
        }

        logical_address create_data(alloc_pair& alloc) final {
            address = alloc.get_nodes().new_address(alloc_size());
            encoded_data *r = alloc.get_nodes().modify<encoded_data>(address);
            r->type = node_type;
            r->pointer_size = sizeof(IntPtrType);
            dcache = r;
            dcache_writable = true;
            switch (node_type) {
                case node_4:
                    ++statistics::n4_nodes;
                    owned_content_stats::bump(alloc.owned.n4, 1);
                    break;
                case node_16:
                    ++statistics::n16_nodes;
                    owned_content_stats::bump(alloc.owned.n16, 1);
                    break;
                case node_48:
                    ++statistics::n48_nodes;
                    owned_content_stats::bump(alloc.owned.n48, 1);
                    break;
                case node_256:
                    ++statistics::n256_nodes;
                    owned_content_stats::bump(alloc.owned.n256, 1);
                    break;
                default:
                    abort();
            }

            return address;
        }

        void free_data() final {
            alloc_pair& alloc = this->address.template get_ap<alloc_pair>();
            switch (node_type) {
                case node_4:
                    --statistics::n4_nodes;
                    owned_content_stats::bump(alloc.owned.n4, -1);
                    break;
                case node_16:
                    --statistics::n16_nodes;
                    owned_content_stats::bump(alloc.owned.n16, -1);
                    break;
                case node_48:
                    --statistics::n48_nodes;
                    owned_content_stats::bump(alloc.owned.n48, -1);
                    break;
                case node_256:
                    --statistics::n256_nodes;
                    owned_content_stats::bump(alloc.owned.n256, -1);
                    break;
                default:
                    abort();
            }
            //if (address.is_null_base())
            //    abort();
            alloc.get_nodes().free(address, alloc_size());
        }

        encoded_node_content() = default;

        encoded_node_content &create(alloc_pair& alloc) {
            create_data(alloc);
            return *this;
        }

        void from(logical_address address, node_data *data) {
            set_lazy<IntPtrType, node_type>(address, data);
        };

        ~encoded_node_content() override = default;

        void check_object() const {
        }

        encoded_node_content(const encoded_node_content &content) = default;

        encoded_node_content &operator=(const encoded_node_content &) = delete;

        [[nodiscard]] logical_address get_address() const final {
            return address;
        }

        node_ptr allocate_node(unsigned nt, const art::children_t &c) {
            alloc_pair& alloc = this->address.template get_ap<alloc_pair>();
            auto new_node = alloc_node_ptr(alloc, sizeof(i_ptr_t), nt, c);
            return new_node;
        }

        [[nodiscard]] size_t alloc_size() const final {
            return sizeof(encoded_data);
        }

        void set_leaf(unsigned at) final {
            check_object();
            if (SIZE <= at)
                abort();
            nd().types[at] = leaf_type;
        }

        void set_child(unsigned at, node_ptr node) final {
            check_object();
            if (SIZE <= at)
                abort();
            auto &dat = nd();
            dat.types[at] = node.is_leaf ? leaf_type : non_leaf_type;
            if (node.is_leaf) {
                dat.leaves[at] = node.logical;
            } else {
                dat.children[at] = node;
            }
        }

        [[nodiscard]] bool is_leaf(unsigned at) const final {
            check_object();
            if (SIZE <= at)
                abort();
            bool is = nd().types[at] == leaf_type;
            return is;
        }

        [[nodiscard]] bool check_data() const final {
            if (node_checks == 0) return true;
            auto &dat = nd();
            if (dat.occupants > SIZE) {
                return false;
            }
            if (KEYS == 0 || KEYS == 256) return true;

            uint8_t prev = 0;
            for (unsigned at = 0; at < dat.occupants; ++at) {
                if (dat.keys[at] < prev) {
                    return false;
                }
                prev = dat.keys[at];
            }
            return true;
        };

        [[nodiscard]] bool has_child(unsigned at) const final {
            check_object();
            if (SIZE <= at)
                abort();
            return nd().children[at].exists();
        }

        [[nodiscard]] node_ptr get_node(unsigned at) const final {
            check_object();
            if (at < SIZE) {
                auto &dat = nd();
                return dat.types[at] == leaf_type ? dat.leaves[at].as_leaf(address) : dat.children[at].as_node(address);
            }
            return nullptr;
        }

        node_ptr get_node(unsigned at) final {
            check_object();
            if (at < SIZE)
                return nd().types[at] == leaf_type ? nd().leaves[at].as_leaf(address) : nd().children[at].as_node(address);

            return nullptr;
        }
#if 0
        node_ptr get_child(unsigned at) final
        {
            check_object();
            return get_node(at);
        }
#endif
        [[nodiscard]] node_ptr get_child(unsigned at) const final {
            check_object();
            return get_node(at);
        }

        [[nodiscard]] bool ok_child(node_ptr np) const override {
            check_object();
            if (np.is_leaf)
                return nd().leaves.ok(np);
            return nd().children.ok(np);
        }

        [[nodiscard]] bool ok_children(const children_t &child) const final {
            check_object();
            for (auto np: child) {
                // TODO: compress leaf addresses again
                if (np.is_leaf) {
                    if (!nd().leaves.ok(np)) {
                        return false;
                    }
                } else {
                    if (!nd().children.ok(np)) {
                        return false;
                    }
                }
            }
            return true;
        }
        // TODO: NB check where this function is used
        [[nodiscard]] unsigned index_eq(unsigned char c) const  {
            check_object();
            auto &dat = nd();
            if (UNLIKELY(KEYS < dat.occupants)) {
                return dat.occupants;
            }
            if (dat.occupants == 0) return 0;
            auto at = static_cast<const uint8_t *>(memchr(dat.keys, c, dat.occupants));
            if (!at) return dat.occupants;
            return static_cast<unsigned>(at - dat.keys);
        }

        // TODO: NB check where this function is used
        [[nodiscard]] unsigned index(unsigned char c, unsigned operbits) const override {
            check_object();
            auto &dat = nd();
            unsigned i;
            if (KEYS < dat.occupants) {
                return dat.occupants;
            }
            if ((operbits & (eq | gt)) == (eq | gt)) {
                for (i = 0; i < dat.occupants; ++i) {
                    if (dat.keys[i] >= c)
                        return i;
                }
                if (operbits == (eq | gt)) return data().occupants;
            }
            if (operbits & eq) {
                if (KEYS > 0) {
                    auto at = (const uint8_t*)memchr(dat.keys, c, dat.occupants);
                    return at ? static_cast<unsigned>(at - dat.keys) : dat.occupants;
                }
            }
            if ((operbits & (eq | lt)) == (eq | lt) && KEYS > 0) {
                for (i = 0; i < dat.occupants; ++i) {
                    if (dat.keys[i] <= c)
                        return i;
                }
                if (operbits == (eq | lt)) return data().occupants;
            }

            if (operbits & gt && KEYS > 0) {
                for (i = 0; i < dat.occupants; ++i) {
                    if (dat.keys[i] > c)
                        return i;
                }
            }
            if (KEYS > 0 && operbits & lt) {
                for (i = 0; i < dat.occupants; ++i) {
                    if (dat.keys[i] < c)
                        return i;
                }
            }
            return dat.occupants;
        }

        [[nodiscard]] unsigned index(unsigned char c) const override {
            check_object();
            return index_eq(c);
        }

        [[nodiscard]] node_ptr find(unsigned char c) const override {
            check_object();
            return get_child(index(c));
        }

        [[nodiscard]] node_ptr find(unsigned char c, unsigned operbits) const override {
            check_object();
            return get_child(index(c, operbits));
        }

        [[nodiscard]] std::pair<unsigned, uint8_t> first_index() const override {
            check_object();
            auto &dat = nd();
            if (KEYS == 0) return {0, 0x00};
            if (dat.occupants == 0) return {0, 0x00};
            return {0, dat.keys[0]};
        };


        [[nodiscard]] virtual std::pair<unsigned, uint8_t> last_index() const {
            auto &dat = this->nd();
            if (KEYS == 0) return {0, 0x00};
            if (dat.occupants == 0) return {0, 0x00};
            return {dat.occupants - 1, dat.keys[dat.occupants - 1]};
        }

        [[nodiscard]] const unsigned char *get_keys() const override {
            check_object();
            return nd().keys;
        }

        [[nodiscard]] const unsigned char &get_key(unsigned at) const final {
            check_object();
            if (at < KEYS)
                return nd().keys[at];
            abort();
        }

        void set_key(unsigned at, unsigned char k) final {
            check_object();

            auto max_keys = KEYS;
            if (at < max_keys) {
                nd().keys[at] = k;
                return;
            }
            abort();
        }

        unsigned char &get_key(unsigned at) final {
            check_object();
            if (at < KEYS)
                return nd().keys[at];
            abort();
        }

        bool has_any(unsigned pos) {
            check_object();
            if (SIZE <= pos)
                abort();

            return nd().children[pos].exists();
        }

        void set_keys(const unsigned char *other_keys, unsigned count) final {
            check_object();
            if (KEYS < count)
                return;
            memcpy(nd().keys, other_keys, count);
        }

        void insert_type(unsigned pos) {
            check_object();
            if (SIZE <= pos)
                abort();
            unsigned count = data().occupants;
            auto &n = nd();
            for (unsigned p = count; p > pos; --p) {
                n.types[p] = n.types[p - 1];
            }
        }

        void remove_type(unsigned pos) {
            check_object();
            if (SIZE < pos)
                abort();
            unsigned count = data().occupants;
            auto &n = nd();
            for (unsigned p = pos; p < count - 1; ++p) {
                n.types[p] = n.types[p + 1];
            }
            /*
             * And clear the slot the shift vacated - see TODO 327.
             *
             * `remove_child` nulls `children[count - 1]` and leaves the type
             * beside it alone, so a node that has just lost a child carries one
             * slot saying `non_leaf_type` over a null pointer. Nothing reads past
             * `occupants`, so nothing dereferences it, but `remove_child`'s own
             * guard is that type - and `get_node` answers anything that is not
             * `leaf_type` out of `children`, so the pair is one bad index away
             * from a null dereference. gcc's analyzer found it by taking that
             * index. Zero is what an untouched slot holds, and neither the guard
             * nor `get_node` treats it as a child.
             */
            if (count)
                n.types[count - 1] = 0;
        }

        [[nodiscard]] uint8_t child_type(unsigned at) const override {
            check_object();
            return nd().types[at];
        }

        void set_children(unsigned dpos, const node *other, unsigned spos, unsigned count) override {
            check_object();
            if (dpos <= SIZE && count <= SIZE - dpos) {
                auto &dat = nd();

                for (unsigned d = 0; d < count; ++d) {
                    auto n = other->get_child(d + spos);
                    if (n.is_leaf) {
                        dat.leaves[d + dpos] = n.logical;
                    } else
                        dat.children[d + dpos] = n;
                }
                for (unsigned t = 0; t < count; ++t) {
                    dat.types[t + dpos] = other->child_type(t + spos);
                }
            } else {
                abort();
            }
        }

        template<typename S>
        void set_children(unsigned pos, const S *other, unsigned count) {
            check_object();
            set_children(pos, other, 0, count);
        }

        void remove_child(unsigned pos) {
            check_object();
            if (pos < KEYS && KEYS == SIZE) {
                auto &dat = nd();
                if (dat.types[pos] == non_leaf_type) {
                    /*
                     * The null check is for a node that should not exist - see
                     * TODO 327. A slot typed `non_leaf_type` with no child in it
                     * is a corrupt node, and the honest response to one is to
                     * leave the descendant count alone rather than dereference
                     * nothing. gcc's analyzer reaches this by taking a `pos` past
                     * `occupants`, which no caller does; the branch costs one
                     * predictable test on a delete and buys the build four fewer
                     * warnings to read past.
                     */
                    if (const auto child = get_child(pos); !child.null()) {
                        dat.descendants -= child->data().descendants;
                    }
                }
                memmove(dat.keys + pos, dat.keys + pos + 1, dat.occupants - 1 - pos);
                memmove(dat.children.data + pos, dat.children.data + pos + 1,
                        (dat.occupants - 1 - pos) * sizeof(ChildElementType));

                remove_type(pos);
                dat.keys[dat.occupants - 1] = 0;
                dat.children[dat.occupants - 1] = nullptr;

                --dat.occupants;
            } else {
                abort();
            }
        }

        void copy_header(node_ptr src) override {
            check_object();
            auto &dat = nd();
            auto &sd = src->data();
            if (sd.occupants > SIZE) {
                abort();
            }
            dat.occupants = sd.occupants;
            dat.set_prefix_len(sd.prefix_len());
            memcpy(dat.partial, sd.partial, std::min<unsigned>(max_prefix_llength, sd.prefix_len()));
            dat.descendants = sd.descendants;
        }

        void copy_from(node_ptr s) override {
            check_object();
            if (s->data().occupants > SIZE) {
                abort_with("invalid occupant count");
            }
            this->copy_header(s);
            if constexpr (KEYS == 256) {
                // node48: sparse 256-byte key map and sparse 48 child slots
                set_keys(s->get_keys(), KEYS);
                set_children(0, (node *) s, 0, SIZE);
            } else if constexpr (KEYS == 0) {
                // node256: direct-indexed 256 child slots (occupants may be 0 mid-growth)
                set_children(0, (node *) s, 0, SIZE);
            } else {
                set_keys(s->get_keys(), s->data().occupants);
                set_children(0, (node *) s, 0, s->data().occupants);
            }
            if (data().occupants != s->data().occupants) {
                abort();
            }
        }

        alloc_pair& get_logical() {
            return this->address.template get_ap<alloc_pair>();
        }
        [[nodiscard]] node_ptr expand_pointers(node_ptr &ref, const children_t &children) override {
            check_object();
            if (ok_children(children)) return this;
            node_ptr n = alloc_8_node_ptr(get_logical(), type());
            n.modify()->copy_from(this);
            free_node(this);
            ref = n;
            return n;
        }

        [[nodiscard]] node_ptr expand_pointers(const children_t &children) override {
            check_object();
            if (ok_children(children)) return this;
            node_ptr n = alloc_8_node_ptr(get_logical(), type());
            n.modify()->copy_from(this);
            free_node(this);
            return n;
        }

        [[nodiscard]] unsigned ptr_size() const override {
            check_object();
            return sizeof(ChildElementType);
        };

        [[nodiscard]] virtual unsigned leaf_only_distance(unsigned, unsigned &size) const {
            size = 0;
            auto &dat = nd();
            __builtin_prefetch(dat.keys);
            return 256;
        }

    protected:
    };
}
#endif //NODE_ABSTRACT_H
