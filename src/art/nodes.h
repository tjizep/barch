#pragma once
#include <algorithm>
#include <cstdint>
#include <cstddef>
#include <limits>
#include <array>
#include <atomic>
#include <type_traits>
#include "../logical_allocator.h"
#include "../value_type.h"
#include "../keyspec.h"

#include "key_options.h"
namespace art {
    struct leaf;

    template<typename I>
    int64_t i64max() {
        return std::numeric_limits<I>::max();
    }

    template<typename I>
    int64_t i64min() {
        return std::numeric_limits<I>::min();
    }
    extern void set_leaf_lru(art::leaf * l);
    // Exclusive upper bound for logical addresses stored in 4-byte ART node slots.
    // Defaults to INT32_MAX; tests may lower it to exercise 4->8 pointer expansion
    // without allocating >2 GiB of arenas - TODO 1283.
    extern std::atomic<uint64_t> ptr4_max_address;
    [[nodiscard]] inline uint64_t ptr4_limit() {
        return ptr4_max_address.load(std::memory_order_relaxed);
    }
    enum key_types {
        tinteger = 1u,
        tdouble = 2u,
        tstring = 3u,
        tcomposite = 4u,
        tshort = 5u,
        tfloat = 6u,
        /**
         * A multi part key that a caller asked for, as opposed to one barch built.
         *
         * A key containing the separator is stored as several components, and so is the
         * key a list, hash or ordered set lives under. They were both tagged tcomposite,
         * which made them the same bytes: `SET "1.1 a"` and the container for a name
         * "1.1" with a member "a" are indistinguishable, and the container for "1.1" is a
         * strict prefix of the plain key. Anything trying to tell a collection from an
         * ordinary key by looking at the keys around it was therefore guessing, and
         * guessed wrong - see TODO 53.
         *
         * A plain multi part key carries this instead, so the two can never be confused.
         */
        tplain = 7u,

        /**
         * The lead byte of a container's keys, one value per kind of container.
         *
         * All three kinds used to live under tcomposite, which made them one namespace
         * under any given name. Nothing separated them, so HLEN walked the prefix and
         * counted an ordered set's entries as fields, and ZCARD returned the favour. The
         * fix that was tried first - a type tag stored alongside the data - can disagree
         * with the data it describes, can be missing, and can outlive the collection.
         *
         * Putting the kind in the lead byte instead makes it part of the address. A hash
         * and an ordered set under one name are simply different key ranges, so neither
         * can see the other and there is nothing to keep in step. It costs no extra entry
         * and no extra lookup.
         *
         * What it does not do is stop both existing. Two kinds under one name are no
         * longer a miscount but they are still two objects sharing a name, so the kind is
         * claimed when a container is created - see barch::claim_container_kind.
         */
        tcomposite_list = 8u,
        tcomposite_hash = 9u,
        tcomposite_ordered_map = 10u,

        /**
         * Reserved, and deliberately spent now rather than later.
         *
         * The byte after this one is the real type code, which buys another 256 kinds
         * without a third level of indirection. Nothing writes it yet. It exists because
         * adding an escape hatch to a stored format costs a version bump and a migration
         * once the format is in the wild, and costs nothing at all today.
         */
        tcomposite_extend = 11u,
        tfunction = 12u,
        /**
         * State that belongs to a space's data rather than to a caller: the fs and
         * graph id counters, and later the layout markers and the dictionary - TODO
         * 527. Stored like any other key, so it's saved, logged, replicated and
         * copied with the rest, but nothing a client sends can name it: every key a
         * command takes goes through encode_key, which never makes this lead. And
         * it's kept out of every walk a client sees, out of eviction and out of
         * cold key compression - see barch::meta.
         *
         * 13 sorts above everything else, functions included.
         */
        tmeta = 13u,
        tlast_valid = 16u,
        tend = 255u,
        tnone = 65536
    };

    /**
     * Does this lead byte begin a multi part key?
     *
     * Every site that decodes a key has to answer this, and each one used to answer it
     * with its own chain of comparisons - which is how tplain came to be accepted in
     * three places in keys.cpp and one in conversion.h, and would have had to be added to
     * all four again for every container kind. Worse, the fall through at keys.cpp is a
     * bare abort(), and inside valkey an abort deadlocks on the signal handler lock, so a
     * lead byte that one of those chains had not been taught about does not produce a
     * wrong answer - it produces a server stuck at zero cpu.
     *
     * One predicate, so the next type is one edit.
     */
    inline bool is_composite_lead(uint8_t lead) {
        return lead == tcomposite
            || lead == tplain
            || (lead >= tcomposite_list && lead <= tcomposite_extend)
            // tfunction sits next to tcomposite_extend and is deliberately not folded
            // into the range above: is_container_lead tests the same span, and a
            // function is not a container. Nothing claims a kind for one, so
            // claim_container_kind must never see it.
            || lead == tfunction
            // a meta key is a composite too, so a walk that meets one decodes it
            // rather than aborting - TODO 527
            || lead == tmeta;
    }

    /** a meta key, which no client may see or name - TODO 527 */
    inline bool is_meta_lead(uint8_t lead) {
        return lead == tmeta;
    }

    /** the container kinds only, for deciding what a name is being used as */
    inline bool is_container_lead(uint8_t lead) {
        return lead >= tcomposite_list && lead <= tcomposite_extend;
    }

    /**
     * Whether this process ever made or loaded a key with a container lead - TODO 843.
     * It starts false and never goes back. `make_leaf` sets it, since every leaf is
     * built there, and so does `load_hash`, since every load walks its leaves there.
     * While it's false no list, hash or ordered set can exist, so the probes that ask
     * whether one does can answer none without locking a shard.
     */
    extern std::atomic<bool> container_keys_seen;
    inline void note_key_lead(const uint8_t* bytes, size_t size) {
        if (size && is_container_lead(bytes[0]) && !container_keys_seen.load(std::memory_order_relaxed))
            container_keys_seen.store(true, std::memory_order_seq_cst);
    }
    [[nodiscard]] inline bool container_keys_possible() {
        return container_keys_seen.load(std::memory_order_seq_cst);
    }

    struct composite_type {
        uint8_t id{};

        composite_type(int id) : id(id) {
        }
    };

    static composite_type ts_composite{tcomposite};
    /** the leading tag of a caller's multi part key - see tplain */
    static composite_type ts_plain{tplain};
    /** the lead of a stored function's key - see tfunction */
    static composite_type ts_function{tfunction};
    /** the lead of a meta key - see tmeta */
    static composite_type ts_meta{tmeta};
    /** one lead per container kind - see tcomposite_list */
    static composite_type ts_list{tcomposite_list};
    static composite_type ts_hash{tcomposite_hash};
    static composite_type ts_ordered_map{tcomposite_ordered_map};
    static composite_type ts_end{tend};

    enum node_kind {
        node_4 = 1u,
        node_16 = 2u,
        node_48 = 3u,
        node_256 = 4u
    };

    enum constants {
        max_prefix_llength = 10u,
        max_alloc_children = 8u,
        initial_node = node_4
    };

    enum {
        leaf_expiry_flag = 1u,
        leaf_volatile_flag = 2u,
        leaf_deleted_flag = 4u,
        leaf_large_flag = 8u,
        leaf_hashed_flag = 16u,
        leaf_lru_flag = 32u,
        leaf_tomb_flag = 64u,
        leaf_compressed_flag = 128u,
        leaf_last_flag = (1<<(7+1))-1
    };

    struct leaf;

    void free_leaf_node(art::leaf *l, logical_address logical);

    typedef logical_address logical_leaf;

    struct node_ptr_storage {
        uint8_t storage[node_pointer_storage_size]{};
        uint32_t size{};

        node_ptr_storage() {
        };

        node_ptr_storage(const node_ptr_storage &src)  = default;

        template<class T, typename... Args>
        T *emplace(Args &&... args) {
            static_assert(sizeof(T) < sizeof(storage));
            new(&storage[0]) T(std::forward<Args>(args)...);
            size = sizeof(T);
            return reinterpret_cast<T *>(&storage[0]);
        }

        node_ptr_storage &operator=(const node_ptr_storage &src) = default;

        template<typename T>
        void set(const T *t) {
            static_assert(sizeof(T) < sizeof(storage));
            size = sizeof(T);
            memcpy(storage, t, size);
        }

        template<typename T>
        T *ptr() {
            //if(null()) return nullptr;
            static_assert(sizeof(T) < sizeof(storage));
            return reinterpret_cast<T *>(&storage[0]);
        }

        [[nodiscard]] bool null() const {
            return size == 0;
        }

        template<typename T>
        const T *ptr() const {
            //if(null()) return nullptr;
            static_assert(sizeof(T) < sizeof(storage));
            return reinterpret_cast<const T *>(&storage[0]);
        }
    };

    template<typename node_t>
    struct node_ptr_t {
        bool is_leaf{false};
        node_ptr_t() = default;

        node_ptr_t(const node_ptr_storage &s) : storage(s) {

            logical = storage.ptr<node_t>()->get_address();
        };

        node_ptr_t(const node_ptr_t &p) = default;

        node_ptr_t(const node_t *p): logical(p->get_address()), storage(p->get_storage()) {
        }

        node_ptr_t(logical_address cl) : is_leaf(true), logical(cl) {
        }

        node_ptr_t(std::nullptr_t) : is_leaf(false) {
        }

        [[nodiscard]] bool null() const {
            check();
            if (is_leaf) return logical.null();
            return storage.null();
        }

        logical_address logical{nullptr};
        node_ptr_storage storage{};

        void set(std::nullptr_t) {
            storage.size = 0;
            is_leaf = false;
            logical = nullptr;
        }

        void set(const node_t *n) {
            storage = n->get_storage();
            logical = n->get_address();
            is_leaf = false;
        }

        void set(const logical_leaf &lf) {
            logical = lf;
            is_leaf = true;
        }

        bool operator ==(std::nullptr_t) const {
            if (is_leaf) return logical.null();
            return storage.null();
        }

        bool operator !=(const node_ptr_t &p) const {
            return !(*this == p);
        };

        bool operator ==(const node_ptr_t &p) const {
            return is_leaf == p.is_leaf && logical == p.logical;
        };

        node_ptr_t &operator =(const node_ptr_t &n) {
            if (&n == this) return *this;
            this->is_leaf = n.is_leaf;
            this->storage = n.storage;
            this->logical = n.logical;
            check();
            return *this;
        }

        node_ptr_t &operator =(const node_t *n) {
            set(n);
            return *this;
        }

        node_ptr_t &operator =(node_t *n) {
            set(n);
            return *this;
        }

        node_ptr_t &operator =(const logical_leaf &l) {
            set(l);
            return *this;
        }

        node_ptr_t &operator =(std::nullptr_t l) {
            set(l);
            return *this;
        }

        void check() const {

            if (is_leaf && is_leaf != true) {
                abort_with("heap corruption detected");
            }
            if (storage.size > 256) {
                abort_with("heap corruption detected");
            }
        }

        void free_from_storage() {
            if (is_leaf) {
                if (!logical.null()) {
                    free_leaf_node(l(), logical);
                }
            } else if (!logical.null() && !storage.null()) {
                modify()->free_data();
            }
        }

        leaf *l() {
            if (!is_leaf)
                abort();
            check();
            auto& ap = logical.get_ap<alloc_pair>();
            auto *l = ap.get_leaves().modify<leaf>(logical);
            if (l == nullptr) {
                abort_with("invalid leaf address");
            }
            if (ap.opt_all_keys_lru) {
                ap.set_lru(logical);
            }
            return l;
        }

        [[nodiscard]] const leaf *l() const {
            return const_leaf();
        }

        /**
         * The leaf for writing, without stamping the LRU bit.
         *
         * For rewriting a value in place of another - SET replacing what a key
         * held, defrag moving a leaf, the background compressor swapping in a
         * shorter form. None of those is a read, and `make_leaf` already stopped
         * stamping on creation for the same reason (DONE 300), so a replacement
         * stamping would leave creation and replacement disagreeing about what
         * the bit means.
         *
         * It matters most to the background compressor, which swaps a shorter
         * value in for a longer one: through `l()` that rewrite marked the key
         * as read, so the pass kept finding hot exactly the keys it had just
         * finished with. See TODO 300.
         */
        leaf *modify_leaf() {
            if (!is_leaf)
                abort();
            check();
            auto& ap = logical.get_ap<alloc_pair>();
            auto *l = ap.get_leaves().modify<leaf>(logical);
            if (l == nullptr) {
                abort_with("invalid leaf address");
            }
            return l;
        }

        [[nodiscard]] const leaf *const_leaf() const {
            if (!is_leaf)
                abort();
            check();
            auto& ap = logical.get_ap<alloc_pair>();
            const leaf *l = ap.get_leaves().read<leaf>(logical);
            if (l == nullptr) {
                abort_with("invalid leaf address");
            }
            if (ap.opt_all_keys_lru) {
                ap.set_lru(logical);
            }
            return l;
        }

        [[nodiscard]] const leaf *cl() const {
            return const_leaf();
        }

        /**
         * The leaf without stamping the LRU bit.
         *
         * For looking at a leaf that the caller has not asked for - the hash
         * probe compares candidate keys on the way to the one it wants, and
         * every candidate it rejected used to come back through const_leaf()
         * and get marked recently used. That told the sweep a lie about keys
         * nobody read, and the more collisions a lookup walked the bigger the
         * lie. The found key is stamped by whoever asks for it afterwards.
         * See TODO 306.
         */
        [[nodiscard]] const leaf *peek_leaf() const {
            if (!is_leaf)
                abort();
            check();
            auto& ap = logical.get_ap<alloc_pair>();
            const leaf *l = ap.get_leaves().read<leaf>(logical);
            if (l == nullptr) {
                abort_with("invalid leaf address");
            }
            return l;
        }

        node_t *modify() {
            if (is_leaf) {
                abort();
            }
            check();
            return storage.ptr<node_t>();
        }

        [[nodiscard]] const node_t *get_node() const {
            if (is_leaf) {
                abort();
            }

            return storage.ptr<node_t>();
        }
#if 0
        node_t* operator ->()
        {
            return get_node();
        }
#endif
        const node_t *operator ->() const {
            return get_node();
        }

        explicit operator const node_t *() const {
            return get_node();
        }

        explicit operator node_t *() {
            return modify();
        }
    };

    typedef uint32_t unaligned_uint32_t __attribute__((aligned(1)));
    typedef uint64_t unaligned_uint64_t __attribute__((aligned(1)));

    struct node_data {
        uint8_t type = 0;
        uint8_t pointer_size = 0;
        /*
         * How long the node's prefix is, in two parts. It used to be this one
         * byte on its own, so a prefix of 256 bytes or more - every sorted set
         * whose name is about 250 bytes, since all its keys share the name -
         * was stored modulo 256 while the children sat at the full depth, and
         * lookups went down the wrong branch - TODO 473.
         *
         * The rest goes in what was padding. Nodes are saved as their bytes,
         * and every allocation is zeroed (initialize_memory), so in a file
         * written before this the high part reads as 0 and the length as it
         * was. The layout is pinned below.
         *
         * Node allocations sit at any byte offset (see TODO 837), so the
         * multi-byte fields use alignment 1 to keep node_data and encoded_data
         * free of alignment assumptions - TODO 1073.
         */
        uint8_t partial_len_low = 0;
        uint8_t occupants = 0;
        unaligned_uint32_t partial_len_high = 0;
        unaligned_uint64_t descendants = 0;
        unsigned char partial[max_prefix_llength]{};
        // keeps the 32-byte saved layout now that alignof(node_data) is 1
        uint8_t tail_pad[6]{};

        [[nodiscard]] unsigned prefix_len() const {
            return (unsigned) partial_len_low | ((unsigned) partial_len_high << 8);
        }
        void set_prefix_len(unsigned n) {
            partial_len_low = (uint8_t) (n & 0xffu);
            partial_len_high = n >> 8;
        }
    };
    // the saved layout: these are where they were before TODO 473, and the high
    // part of the prefix length sits in what was padding
    static_assert(sizeof(node_data) == 32);
    static_assert(alignof(node_data) == 1);
    static_assert(offsetof(node_data, partial_len_low) == 2);
    static_assert(offsetof(node_data, occupants) == 3);
    static_assert(offsetof(node_data, partial_len_high) == 4);
    static_assert(offsetof(node_data, descendants) == 8);
    static_assert(offsetof(node_data, partial) == 16);
    // a prefix is never longer than a key, and keys are capped at
    // maximum_allocation_size, which is the only reason the length can't wrap.
    // prefix_len() and set_prefix_len() go through unsigned, so that's the range
    // that has to hold it - TODO 474
    static_assert((uint64_t) maximum_allocation_size <= std::numeric_limits<unsigned>::max(),
                  "the longest key must fit in a node's prefix length - see TODO 473");

    struct node {
        typedef node_ptr_t<node> node_ptr;

        struct trace_element {
            node_ptr parent = nullptr;
            node_ptr child = nullptr;
            unsigned child_ix = 0;
            unsigned char k = 0;

            [[nodiscard]] bool empty() const {
                return parent.null() && child.null() && child_ix == 0;
            }

            bool operator!=(const trace_element &rhs) const {
                return parent != rhs.parent || child_ix != rhs.child_ix || child != rhs.child;
            }

            bool operator==(const trace_element &rhs) const {
                return parent == rhs.parent && child_ix == rhs.child_ix && child == rhs.child;
            }

            [[nodiscard]] bool valid() const {
                return !parent.null() && !child.null();
            }

            bool operator==(const std::pair<unsigned, uint8_t> &rhs) const {
                return child_ix == rhs.first && k == rhs.second;
            }

            bool operator!=(const std::pair<unsigned, uint8_t> &rhs) const {
                return !(*this == rhs);
            }
        };

        typedef std::array<node_ptr, max_alloc_children> children_t;

        struct node_proxy {
            /*
             * The const path resolves every time and writes nothing.
             *
             * dcache and last_ticker are mutable, so this used to update them from
             * a const method - and const methods here run under the *shared* latch,
             * which is exactly the case where several readers run at once on one
             * node_proxy. They then raced on the two fields, and because the two
             * are written in order and read in order with nothing ordering them, a
             * reader could see the new last_ticker beside the previous dcache,
             * conclude its cache was current, and return a pointer to where the
             * page used to be. Harmless while compression is off and pages do not
             * move; a dangling read once they do. See TODO 202.
             *
             * A writer holds the latch exclusively, so the non-const overload below
             * keeps its cache - nothing else can be looking at it.
             */
            template<typename T>
            const T *refresh_cache() const
            {
                return address.get_ap<alloc_pair>().get_nodes().read<T>(address);
            }

            /*
             * Only a pointer that came from modify<> is good for writing through.
             * Inside a transaction a read of an untouched page is the committed
             * page itself, not the copy-on-write one, so a node resolved for
             * reading and then written has to resolve once more or its write
             * lands in the pages a backup is reading - TODO 416.
             */
            template<typename T>
            T *refresh_cache() {
                if (!dcache || !dcache_writable ||
                    last_ticker != page_modifications::get_ticker(address.page())) {
                    dcache = address.get_ap<alloc_pair>().get_nodes().modify<T>(address);
                    last_ticker = page_modifications::get_ticker(address.page());
                    dcache_writable = true;
                }
                return (T *) dcache;
            }
            mutable node_data *dcache = nullptr;
            /** dcache came from modify<>, not from a read */
            mutable bool dcache_writable = false;
            mutable uint32_t last_ticker = page_modifications::get_ticker(0);
            mutable logical_address address{nullptr};

            node_proxy(const node_proxy &) = default;

            node_proxy() = default;

            template<typename IntPtrType, uint8_t NodeType>
            void set_lazy(logical_address in_address, node_data *data) {
                if (node_checks == 1) {
                    if (in_address.null()) {
                        abort_with("invalid lazy node address");
                    }
                    if (data->type != NodeType || data->pointer_size != sizeof(IntPtrType)) {
                        abort_with("type and pointer size does not match");
                    }
                }
                this->address = in_address;
                last_ticker = page_modifications::get_ticker(in_address.page());
                dcache = data; // it will get loaded as required
                dcache_writable = false; // might be a read pointer - see refresh_cache
            }
        };

        node() = default;

        virtual ~node() = default;

        [[nodiscard]] virtual uint8_t type() const = 0;

        virtual node_data &data() = 0;

        [[nodiscard]] virtual const node_data &data() const = 0;

        virtual void set_leaf(unsigned at) = 0;

        virtual void set_child(unsigned at, node_ptr child) = 0;

        [[nodiscard]] virtual bool is_leaf(unsigned at) const = 0;

        [[nodiscard]] virtual bool has_child(unsigned at) const = 0;

        virtual node_ptr get_node(unsigned at) = 0;

        [[nodiscard]] virtual node_ptr get_node(unsigned at) const = 0;

        //virtual node_ptr get_child(unsigned at) = 0;
        [[nodiscard]] virtual node_ptr get_child(unsigned at) const = 0;

        [[nodiscard]] virtual unsigned index(unsigned char, unsigned operbits) const = 0;

        [[nodiscard]] virtual unsigned index(unsigned char c) const = 0;

        [[nodiscard]] virtual node_ptr find(unsigned char, unsigned operbits) const = 0;

        [[nodiscard]] virtual node_ptr find(unsigned char) const = 0;

        [[nodiscard]] virtual node_ptr last() const = 0;

        [[nodiscard]] virtual std::pair<unsigned, uint8_t> last_index() const = 0;

        virtual void remove(node_ptr &ref, unsigned pos, unsigned char key) = 0;

        virtual unsigned add_child(unsigned char c, node_ptr &ref, node_ptr child) = 0;

        virtual unsigned add_child_inner(unsigned char, node_ptr) {
            return 0;
        }

        [[nodiscard]] virtual const unsigned char &get_key(unsigned at) const = 0;

        virtual unsigned char &get_key(unsigned at) = 0;

        unsigned check_prefix(const unsigned char *, unsigned, unsigned) const;

        [[nodiscard]] virtual std::pair<unsigned, uint8_t> first_index() const = 0;

        [[nodiscard]] virtual std::pair<trace_element, bool> lower_bound_child(unsigned char c) const = 0;

        [[nodiscard]] virtual trace_element next(const trace_element &te) const = 0;

        [[nodiscard]] virtual trace_element previous(const trace_element &te) const = 0;

        virtual void set_keys(const unsigned char *other_keys, unsigned count) = 0;

        [[nodiscard]] virtual const unsigned char *get_keys() const = 0;

        virtual void set_key(unsigned at, unsigned char k) = 0;

        virtual void copy_from(node_ptr s) = 0;

        virtual void copy_header(node_ptr src) = 0;

        virtual void set_children(unsigned dpos, const node *other, unsigned spos, unsigned count) = 0;

        [[nodiscard]] virtual uint8_t child_type(unsigned at) const = 0;

        // returns true if node does not need to be rebuilt
        [[nodiscard]] virtual bool ok_child(node_ptr np) const = 0;

        [[nodiscard]] virtual bool ok_children(const children_t &child) const = 0;

        [[nodiscard]] virtual unsigned ptr_size() const = 0;

        [[nodiscard]] virtual node_ptr expand_pointers(node_ptr &ref, const children_t &child) = 0;

        [[nodiscard]] virtual node_ptr expand_pointers(const children_t &child) = 0;

        [[nodiscard]] virtual size_t alloc_size() const = 0;

        [[nodiscard]] virtual logical_address get_address() const = 0;

        [[nodiscard]] virtual node_ptr_storage get_storage() const = 0;

        [[nodiscard]] virtual logical_address create_data(alloc_pair& nodes) = 0;

        virtual void free_data() = 0;

        [[nodiscard]] virtual unsigned leaf_only_distance(unsigned start, unsigned &size) const = 0;

        [[nodiscard]] virtual bool check_data() const = 0;
    };

    typedef node::node_ptr node_ptr;

    /**
     * The key space a leaf belongs to, taken from the allocator that owns it.
     *
     * This is the identifier a per space dictionary is keyed on (TODO 300), and
     * it comes from the data rather than from the caller's idea of context so
     * that a command operating on one space cannot accidentally decompress with
     * another space's dictionary. `alloc_pair::name` is one value per space and
     * never changes once the space is built.
     */
    inline const std::string& space_of(const node_ptr& n) {
        return n.logical.get_ap<alloc_pair>().name;
    }
    typedef node::trace_element trace_element;
    typedef node::children_t children_t;

    node_ptr alloc_node_ptr(unsigned ptrsize, unsigned nt, const children_t &c);

    node_ptr alloc_8_node_ptr(unsigned nt); // magic 8 ball
    extern node_ptr resolve_read_node(logical_address address);

    extern node_ptr resolve_write_node(logical_address address);


    typedef heap::vector<trace_element> trace_list;

    /**
     * Represents a leaf. These are
     * of arbitrary size, as they include the key.
     */
    struct leaf {
        typedef uint8_t LeafSize;
        typedef int64_t ExpiryType;        // ms since the epoch; long is 32 bits on windows

        leaf() = delete;

        leaf(unsigned kl, unsigned vl, int64_t expiry, bool is_volatile, bool is_compressed) {
            if (kl >= std::numeric_limits<LeafSize>::max() || vl >= std::numeric_limits<LeafSize>::max()) {
                set_is_large();
            }
            set_key_len(kl);
            set_val_len(vl);
            if (expiry && now() > expiry) {
                //err({"key already expired:"});
            }
            if (expiry > 0) set_is_expiry();
            if (is_volatile) set_volatile();
            set_expiry(expiry);
            set_compressed(is_compressed);
        }
        [[nodiscard]] key_options options() const {
            return {expiry_ms(),true,is_volatile(),is_hashed(),is_compressed()};
        }
        /*
         * Atomic because the read path writes it. `set_lru` stamps this byte on
         * every access when an LRU policy is on (see TODO 305), and GET holds
         * only a shared lock, so that store runs concurrently with other readers
         * testing the *other* bits in the same byte - is_compressed() in GET,
         * is_tomb() in shard::search, large() in key(). TSan reported 39 races
         * on exactly those pairs; the same run with eviction off reported none.
         *
         * Relaxed throughout. Nothing here orders anything else: the bits are
         * independent, and every one that has to be seen in step with a value is
         * already written under the shard's unique latch. So on x86 a read is
         * still a plain byte load and costs nothing, and only the mutations
         * become a locked RMW - which on the write path is noise beside the
         * latch already held, and on the read path is paid only by the LRU stamp
         * and only when a policy asked for one. See TODO 306.
         *
         * A plain byte reached through atomic_ref, not a std::atomic member - TODO 885.
         * The atomic made leaf neither trivially copyable nor an implicit-lifetime
         * type, and leaves are byte-copied between pages and read back from disk.
         * Only atomic_ref keeps that defined. Every access still goes through the
         * three below.
         */
        flags_t flags{};

        [[nodiscard]] std::atomic_ref<flags_t> flags_ref() const {
            return std::atomic_ref<flags_t>(const_cast<flags_t&>(flags));
        }
        /** every reader goes through this: relaxed, so a plain load. */
        [[nodiscard]] flags_t flag_bits() const {
            return flags_ref().load(std::memory_order_relaxed);
        }
        /** every setter goes through this, so none of them can race the stamp. */
        void set_flag(flags_t bit) {
            flags_ref().fetch_or(bit, std::memory_order_relaxed);
        }
        /** and every clear. */
        void clear_flag(flags_t bit) {
            flags_ref().fetch_and((flags_t)~bit, std::memory_order_relaxed);
        }
        LeafSize _key_len{}; // does not include null terminator (which is hidden: see make_leaf)
        LeafSize _val_len{};

        [[nodiscard]] unsigned key_len() const {

            if (large()) {
                uint32_t l;
                memcpy(&l, data, sizeof(uint32_t));
                return l;
            }
            return _key_len;
        }

        [[nodiscard]] unsigned val_len() const {
            if (bad()) {
                abort_with("invalid leaf flags");
            }
            if (large()) {
                uint32_t l;
                memcpy(&l, data+sizeof(uint32_t), sizeof(uint32_t));
                return l;
            }
            return _val_len;
        }
        void set_key_len(uint32_t l) {
            if (large()) {
                memcpy(data, &l, sizeof(uint32_t));
                return;
            }
            if ( l >= std::numeric_limits<LeafSize>::max()) {
                abort_with("key length too large");
            }
            _key_len = l;
        }
        void set_val_len(uint32_t l) {
            if (large()) {
                memcpy(data+sizeof(uint32_t), &l, sizeof(uint32_t));
                return;
            }
            if (l >= std::numeric_limits<LeafSize>::max()) {
                abort_with("value length too large");
            }
            _val_len = l;
        }

        unsigned char data[];
        void set_hashed() {
            set_flag(leaf_hashed_flag);
        }

        void set_volatile() {
            set_flag(leaf_volatile_flag);
        }

        /*
         * Load before storing. This runs on every read of every key a lookup
         * returns, and an unconditional `lock orb` drags the cache line into
         * Modified state on the reading core each time - eight threads reading
         * one hot key ping-pong a single line between eight cores, once per
         * read. Once the bit is set the load is enough and the line stays
         * Shared. The sweep clears it, so there is a short flurry of real
         * stores after each pass and quiet in between.
         *
         * It also shrinks the one race left over from DONE 296 to almost
         * nothing: SCAN and KEYS copy whole pages under a shared latch while
         * this writes a byte inside one, and now it usually does not write.
         * See TODO 306.
         */
        void set_lru() {
            if ((flag_bits() & leaf_lru_flag) == leaf_lru_flag) return;
            set_flag(leaf_lru_flag);
        }

        void unset_lru() {
            clear_flag(leaf_lru_flag);
        }

        [[nodiscard]] bool is_lru() const {
            return (flag_bits() & leaf_lru_flag) == leaf_lru_flag;
        }

    private:
        // Only the tree changes the tomb flag, so tomb_stones moves with it - TODO
        // 1141. Use tree::mark_tomb and tree::erase_tomb.
        friend struct tree;
        void set_tomb() {
            set_flag(leaf_tomb_flag);
        }

        void unset_tomb() {
            clear_flag(leaf_tomb_flag);
        }
    public:

        [[nodiscard]] bool is_tomb() const {
            return (flag_bits() & leaf_tomb_flag) == leaf_tomb_flag;
        }

        void set_compressed() {
            set_flag(leaf_compressed_flag);
        }

        void unset_compressed() {
            clear_flag(leaf_compressed_flag);
        }

        void set_compressed(bool value) {
            if (value)
                set_compressed();
            else
                unset_compressed();
        }

        [[nodiscard]] bool is_compressed() const {
            return (flag_bits() & leaf_compressed_flag) == leaf_compressed_flag;
        }

        void set_deleted() {
            set_flag(leaf_deleted_flag);
        }

        void unset_volatile() {
            clear_flag(leaf_volatile_flag);
        }


        [[nodiscard]] bool is_volatile() const {
            return (flag_bits() & leaf_volatile_flag) == leaf_volatile_flag;
        }

        [[nodiscard]] bool is_expiry() const {
            return (flag_bits() & leaf_expiry_flag) == leaf_expiry_flag;
        }
        [[nodiscard]] bool is_hashed() const {
            return (flag_bits() & leaf_hashed_flag) == leaf_hashed_flag;
        }

        void set_is_expiry() {
            set_flag(leaf_expiry_flag);
        }

        void set_is_large() {
            set_flag(leaf_large_flag);
        }

        void unset_is_expiry() {
            clear_flag(leaf_expiry_flag);
        }
        /*
         * The flags byte keeps its place and size, since make_size and byte_size put
         * sizeof(leaf) in front of the key and every .dat file on disk was written
         * against that number. atomic_ref has to work on it as it lies, and without
         * a lock. See TODO 306 and 885.
         */
        static_assert(alignof(flags_t) >= std::atomic_ref<flags_t>::required_alignment,
                      "the leaf flags byte is not aligned for atomic_ref");
        static_assert(std::atomic_ref<flags_t>::is_always_lock_free,
                      "leaf flags would take a lock, which the read path cannot pay");

        /**
         * Turn this space into a leaf that walks correctly and holds nothing.
         *
         * Written into the tail left behind when a value is compressed in place
         * (TODO 308). `page_iterator` steps by `next_leaf()`, so the filler has
         * to report exactly the size of the gap and be marked deleted so the
         * walker skips it rather than handing it to a caller.
         *
         * `bytes` is the whole gap including the trailing test byte, which is
         * why the header it builds is one smaller. Returns false when the gap is
         * too small to describe itself, or cannot be described exactly - above
         * min_logical_allocation_for_pad a size that is not a multiple of the
         * padding has no representation, and the caller must not shrink by that
         * much.
         *
         * A gap of at least `quiet_gap` bytes starts with one large filler - TODO
         * 824. Its body is never read, so `quiet` gets the offset and length of
         * that body inside the gap, and the caller may give its RAM back. Left at
         * {0, 0} otherwise.
         */
        static constexpr size_t quiet_gap = 8192;
        static bool fill_gap(uint8_t *at, size_t bytes, std::pair<size_t, size_t> *quiet = nullptr) {
            if (quiet) *quiet = {0, 0};
            /*
             * More than one filler, in general. A filler's size is
             * `alloc_pad(body) + test_memory`, and `alloc_pad` leaves anything
             * up to min_logical_allocation_for_pad alone - so a chunk of at
             * most 1025 bytes describes itself exactly, whatever its size,
             * while a bigger one has to be a multiple of the padding and then
             * the trailing test byte puts it one out. Hence chunks, not one
             * filler: a 20,480 byte gap becomes twenty of 1024.
             *
             * `_val_len` is a LeafSize (one byte), so a chunk also cannot
             * describe more value than that holds; the cap below keeps every
             * chunk inside both limits at once.
             */
            constexpr size_t max_chunk = sizeof(leaf) + 1 + 255 + test_memory;
            constexpr size_t min_chunk = sizeof(leaf) + 1 + test_memory;
            if (bytes < min_chunk) return false;

            size_t left = bytes;
            uint8_t *p = at;
            /*
             * The large filler. Above min_logical_allocation_for_pad its body has
             * to be a multiple of the padding, so it takes the most it can and
             * leaves at least `min_chunk` for the small ones below, or nothing.
             */
            if (bytes >= quiet_gap) {
                size_t chunk = bytes;
                if ((chunk - test_memory) % logical_allocation_padding != 0) {
                    chunk = bytes - min_chunk;
                    chunk -= (chunk - test_memory) % logical_allocation_padding;
                }
                const size_t body = chunk - test_memory;
                const size_t head = sizeof(leaf) + sizeof(uint32_t) * 2 + 1; // lengths, terminator
                auto *f = (leaf *) p;
                f->flags_ref().store(0, std::memory_order_relaxed);
                f->_key_len = 0;
                f->_val_len = 0;
                f->set_is_large();
                f->set_key_len(0);
                f->set_val_len((uint32_t) (body - head));
                f->data[sizeof(uint32_t) * 2] = 0;
                f->set_deleted();
                if (f->next_leaf() != chunk) {
                    abort_with("large gap filler does not describe its part of the gap");
                }
                if (quiet) *quiet = {head, body - head};
                p += chunk;
                left -= chunk;
            }
            while (left) {
                size_t chunk = std::min<size_t>(left, max_chunk);
                // never leave a scrap too small to describe itself
                if (left - chunk != 0 && left - chunk < min_chunk) {
                    chunk = left - min_chunk;
                }
                if (chunk < min_chunk) return false;
                const size_t body = chunk - test_memory;
                if (alloc_pad(body) != body) return false;
                auto *f = (leaf *) p;
                f->flags_ref().store(0, std::memory_order_relaxed);
                f->_key_len = 0;
                f->_val_len = (LeafSize) (body - sizeof(leaf) - 1); // 1 = hidden terminator
                f->set_deleted();
                if (f->next_leaf() != chunk) {
                    abort_with("gap filler does not describe the gap");
                }
                p += chunk;
                left -= chunk;
            }
            return true;
        }

        /**
         * Replace this leaf's value with a shorter one, in place.
         *
         * The key does not move - it sits before the value and its length does
         * not change - so the address stays valid and nothing that points at
         * this leaf has to be told. What the caller still has to do is fill the
         * tail with `fill_gap` and tell the allocator with `shrink`, in that
         * order. See TODO 308.
         */
        void set_shorter_value(value_type v, bool compressed) {
            if (v.size > val_len()) {
                abort_with("set_shorter_value given a longer value");
            }
            // expiry_ms sits at val() + val_len(), so read it before shrinking
            // val_len and move it to the new tail - TODO 1170
            const bool has_exp = is_expiry();
            const ExpiryType exp = has_exp ? expiry_ms() : 0;
            if (v.size) {
                memcpy(val(), v.bytes, v.size);
            }
            set_val_len(v.size);
            if (has_exp) {
                set_expiry(exp);
            }
            set_compressed(compressed);
        }

        static size_t make_size(unsigned kl, unsigned vl,bool expires, bool unused(is_volatile)) {
            // NB the + 1 is for a hidden 0 byte contained in the key not reflected by length()
            bool large = kl >= std::numeric_limits<LeafSize>::max() || vl >= std::numeric_limits<LeafSize>::max();
            size_t esize = (expires ? sizeof(uint64_t) : 0);
            size_t lsize = (large ? sizeof(uint32_t)*2:0);
            return sizeof(leaf) + kl + 1 + vl + lsize + esize;
        }
        [[nodiscard]] size_t byte_size() const {
            // NB the + 1 is for a hidden 0 byte contained in the key not reflected by length()
            size_t esize = (is_expiry() ? sizeof(uint64_t) : 0);
            size_t lsize = (large() ? sizeof(uint32_t)*2:0);
            return key_len() + 1 + val_len() + lsize + esize + sizeof(leaf);
        }
        size_t next_leaf() const {
            return alloc_pad(byte_size()) + test_memory;
        }

        [[nodiscard]] bool expired() const {
            ExpiryType expiry = expiry_ms();
            if (!expiry) return false;
            auto n = now();
            return n > expiry;
        }
        [[nodiscard]] bool bad() const {
            return  false; //flag_bits() > leaf_last_flag ;
        }
        /*
         * Whether a read sees this leaf - TODO 1127. Not a tomb, not past its
         * expiry, not freed. GET, every key walk and every count ask this and
         * nothing else. Each one used to pick its own subset of the three.
         */
        [[nodiscard]] bool live() const {
            return !deleted() && !is_tomb() && !expired();
        }
        [[nodiscard]] bool deleted() const {
            if (bad()) {
                abort_with("invalid leaf flags");
            }
            return (flag_bits() & leaf_deleted_flag) == leaf_deleted_flag;
        }

        [[nodiscard]] bool large() const {
            return  (flag_bits() & leaf_large_flag) == leaf_large_flag;
        }

        [[nodiscard]] unsigned val_start() const {
            if (bad()) {
                abort_with("invalid leaf flags");
            }
            return key_len() + 1 + (large() ? sizeof(uint32_t)*2:0);
        };

        unsigned char *val() {
            return data + val_start();
        };

        [[nodiscard]] const unsigned char *val() const {
            return data + val_start();
        };
        void check_key(const uint8_t* k)const {
            if (k){
                // a stronger check would be without the 0x00
                // but then auth doesnt work because it doesnt use type bytes
                if ( k[0] > tlast_valid && k[key_len()] != 0x00) {
                    abort_with("invalid key");
                }
                if ( k[0] == tinteger && key_len()+1 != numeric_key_size) {
                    barch::err({"invalid key (int) len",key_len()});
                    abort_with("invalid key (int)");
                }
                if ( k[0] == tdouble && key_len()+1 != numeric_key_size) {
                    barch::err({"invalid key (double) len",key_len()});
                    abort_with("invalid key (double)");
                }
            }
        }

        unsigned char *key() {
            auto k = key_bytes();
            check_key(k);
            return k;
        };

        /**
         * Where the key goes, without check_key. set_key writes through this: the
         * bytes are not a key yet, and since TODO 965 they are whatever the memory
         * held before, not zeros.
         */
        unsigned char *key_bytes() {
            if (bad()) {
                abort_with("invalid leaf flags");
            }
            return data + (large() ? sizeof(uint32_t)*2:0);
        }

        [[nodiscard]] const unsigned char *key() const {
            if (bad()) {
                abort_with("invalid leaf flags");
            }
            auto k = data + (large() ? sizeof(uint32_t)*2:0);
            check_key(k);
            return k;
        };

        [[nodiscard]] value_type get_raw_key() const {
            return {key(), key_len()};
        }

        [[nodiscard]] value_type get_key() const {
            return {key(),  key_len() + 1};
        }

        [[nodiscard]] value_type get_clean_key() const {
            return {key() + 1, (unsigned) key_len()};
        }

        void set_key(const unsigned char *k, unsigned len) {
            auto l = std::min<unsigned>(len, key_len());
            if (l) memcpy(key_bytes(), k, l);
        }

        void set_key(value_type k) {
            auto l = std::min<unsigned>(k.size, key_len());
            auto ok = key_bytes();
            if (l) memcpy(ok, k.bytes, l);
            ok[l] = 0;
        }

        void set_value(const void *v, unsigned len) {
            auto l = std::min<unsigned>(len, val_len());
            if (l) memcpy(val(), v, l);
        }

        void set_value(const unsigned char *v, unsigned len) {
            auto l = std::min<unsigned>(len, val_len());
            if (l) memcpy(val(), v, l);
        }

        void set_value(const char *v, unsigned len) {
            auto l = std::min<unsigned>(len, val_len());
            if (l) memcpy(val(), v, l);
        }

        [[nodiscard]] ExpiryType expiry_ms() const {
            if (!is_expiry()) return 0;
            ExpiryType r = 0;
            memcpy(&r, val() + val_len(), sizeof(ExpiryType));
            return r;
        }

        bool set_expiry(ExpiryType v) {
            if (!is_expiry()) return false;
            memcpy(val() + val_len(), &v, sizeof(ExpiryType));
            return true;
        }

        void set_value(value_type v) {
            auto l = std::min<unsigned>(v.size, val_len());
            if (l) memcpy(val(), v.bytes, l);
        }

        [[nodiscard]] const char *s() const {
            return (const char *) val();
        }

        [[nodiscard]] char *s() {
            return (char *) val();
        }

        explicit operator value_type() {
            return {s(), val_len()};
        }

        // Stored bytes without decompression. Call barch::leaf_state::value()
        // when reading user values - TODO 1198.
        [[nodiscard]] value_type raw_value() const {
            return {s(), val_len()};
        }

        /**
         * Checks if a leaf matches
         * @return 0 on success.
         */
        [[nodiscard]] int compare(value_type k) const {
            return compare(k.bytes, k.length(), 0);
        }

        [[nodiscard]] int prefix(value_type k) const {
            return prefix(k.bytes, k.length());
        }

        int compare(const unsigned char *key, unsigned key_len, unsigned unused(depth)) const {
            unsigned left_len = this->key_len();
            unsigned right_len = key_len;
            unsigned n = std::min<unsigned>(left_len, right_len);
            int r = n ? memcmp(this->key(), key, n) : 0;
            if (r == 0) {
                if (left_len < right_len) return -1;
                if (left_len > right_len) return 1;
                return 0;
            }
            return r;
        }

        int prefix(const unsigned char *key, unsigned key_len) const {
            unsigned left_len = this->key_len();
            unsigned right_len = key_len;
            if (left_len < right_len) return -1;
            unsigned n = std::min<unsigned>(left_len, right_len);
            int r = n ? memcmp(this->key(), key, n) : 0;
            return r;
        }

        // Copy this leaf's raw bytes into `out` (one memcpy, reuses capacity) - TODO 1194.
        template<class TV>
        void copy_to(TV& out) const {
            const size_t n = byte_size();
            out.resize(n);
            std::memcpy(out.data(), this, n);
        }

        // Copy this leaf's raw bytes into a new vector (one alloc, one memcpy) - TODO 1194.
        [[nodiscard]] heap::vector<uint8_t> to_vector() const {
            heap::vector<uint8_t> out;
            copy_to(out);
            return out;
        }

        // Append this leaf's raw bytes to a flat batch buffer and return its byte offset - TODO 1194.
        template<class TV>
        size_t append_to(TV& buf) const {
            const size_t off = buf.size();
            const size_t n = byte_size();
            buf.resize(off + n);
            std::memcpy(buf.data() + off, this, n);
            return off;
        }

        [[nodiscard]] static const leaf* from_bytes(const uint8_t* p) {
            return reinterpret_cast<const leaf*>(p);
        }

         operator const art::key_options() const {
            key_options opts;
            opts.set_expiry(this->expiry_ms());
            opts.set_volatile(is_volatile());
            return opts;
        }
    };
    // pages are byte-copied and loaded from disk, then read as leaves - TODO 885
    static_assert(std::is_trivially_copyable_v<leaf>, "a leaf has to survive a memcpy");
    static_assert(alignof(leaf) == 1, "leaves sit at arbitrary byte offsets in flat buffers");


    template<typename T>
    static T *get_node(node *n) {
        return static_cast<T *>(n);
    }

    template<typename T>
    static T *get_node(const node_ptr &n) {
        return static_cast<T *>(n.get_node());
    }

    template<typename T>
    static const T *get_node(const node_ptr &n) {
        return static_cast<const T *>(n.get_node());
    }

    template<typename T>
    static const T *get_node(const node *n) {
        return static_cast<T *>(n);
    }

    /**
     * free a node while updating statistics
     */

    void free_node(node_ptr n);
    node_ptr make_leaf(alloc_pair& alloc, value_type key, value_type v, key_options options);
    node_ptr make_leaf(alloc_pair& alloc, value_type key, value_type v, leaf::ExpiryType ttl = 0, bool is_volatile = false, bool is_compressed = false);
    node_ptr make_leaf_at(uint8_t * key_store, logical_address addr, value_type key, value_type v, leaf::ExpiryType ttl, bool is_volatile, bool is_compressed );

    node_ptr alloc_8_node_ptr(alloc_pair& alloc, unsigned nt);

    void free_leaf_node(art::node_ptr n);
    // page iterator callbacks
    extern void page_iterator_ptr(const uint8_t* page_data, unsigned size, std::function<bool(const leaf *, uint32_t pos)> cb, unsigned from = 0) ;
    extern void page_iterator(const heap::buffer<uint8_t> &page_data, unsigned size, std::function<bool(const leaf *, uint32_t pos)> cb) ;
}
