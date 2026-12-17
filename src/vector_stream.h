//
// Created by teejip on 4/1/25.
//

#ifndef VECTOR_STREAM_H
#define VECTOR_STREAM_H
#include "sastam.h"
#include "work_memory.h"
#include "test_fault.h"
#include <new>
#include <vector>
#include <algorithm>
#include <cstring>

#include "ioutil.h"

struct vector_stream  {
    // stats not collected for this stream type
    [[nodiscard]] bool nostats() const {
        return true;
    }
    size_t pos{};
    // Every writer fills what it claims, so the buffer is not zeroed when it
    // grows - TODO 1112.
    heap::unzeroed_vector<uint8_t> buf{};
    enum class usage { local, reply };
    usage kind = usage::local;
    barch::work::charge capacity;
    vector_stream() = default;
    explicit vector_stream(usage kind) : kind(kind) {}
    vector_stream(const vector_stream&) = default;
    vector_stream& operator=(const vector_stream&) = default;
    vector_stream(art::value_type vt) {
        buf.insert(buf.end(), vt.begin(), vt.end());
    }
    vector_stream(vector_stream&& other) noexcept { *this = std::move(other); }
    vector_stream& operator=(art::value_type& other) {
        clear();
        buf.insert(buf.end(), other.begin(), other.end());
        return *this;
    }

    vector_stream& operator=(vector_stream&& other) noexcept {
        pos = other.pos;
        buf = std::move(other.buf);
        kind = other.kind;
        last_large = other.last_large;
        capacity = std::move(other.capacity);
        other.pos = 0;
        return *this;
    }
    // Every reply write lands here. Only the first write after a clear, or one
    // that outgrows the buffer, changes a charge - TODO 1097.
    void grow(size_t n) {
        if (kind == usage::local || (n <= buf.capacity() && capacity.size())) [[likely]] {
            buf.resize(n);
            return;
        }
        charge_and_grow(n);
    }
    [[gnu::noinline]] void charge_and_grow(size_t n) {
        // Keep the old charge until reserve has copied and released the old block.
        if (n > buf.capacity()) {
            // Replies already handed to the socket stay on the shared total.
            // Only the growth is this command's - TODO 1114.
            const auto earlier = capacity.shared_only();
            refuse_for_test(n > earlier ? n - earlier : 0);
            size_t next = std::max(n, buf.size() * 2);
            // past the cap, go straight to the size of the last large reply
            // rather than double up to it again - TODO 1112
            if (n > reply_keep_bytes && last_large > next)
                next = last_large;
            barch::work::charge replacement(barch::work::shared_current(), next, earlier);
            barch::work::explicit_buffer separate;
            buf.reserve(next);
            replacement.resize(buf.capacity());
            capacity = std::move(replacement);
        } else if (!capacity.size()) {
            capacity = barch::work::charge(barch::work::shared_current(), buf.capacity());
        }
        buf.resize(n);
    }
    // BARCH_TEST_FAULT=reply_limit refuses a reply buffer larger than
    // request_work_bytes, as a failed reservation would - TODO 1103. The check
    // uses the size the write needs, not the doubled capacity, so a test knows
    // which write fails. Earlier replies in the batch are not counted - TODO 1114.
    void refuse_for_test(size_t n) const {
        if (kind != usage::reply || !barch::test::knob("reply_limit")) [[likely]]
            return;
        const auto limit = barch::work::request_limit.load(std::memory_order_relaxed);
        if (limit && n > limit)
            throw std::bad_alloc();
    }
    [[nodiscard]] bool empty() const {
        return buf.empty();
    }
    void write(const char *data, size_t size) {
        if (!size) return;
        if (nullptr == data) {
            throw_exception<std::invalid_argument>("parameter null");
        }

        if (buf.size() < pos + size)
            grow(pos + size);

        memcpy(buf.data() + pos, data, size);
        pos += size;
        assert(pos <= buf.size());
    }

    /**
     * Room for n more bytes at pos, taken now. Writes that fit in it don't allocate,
     * so they can't fail. pos and the size stay - TODO 1118.
     */
    void reserve_more(size_t n) {
        const size_t keep = buf.size();
        if (pos + n <= keep) return;
        grow(pos + n);
        buf.resize(keep);
    }

    /** room for size more bytes at pos, which moves past them */
    char* claim(size_t size) {
        if (buf.size() < pos + size)
            grow(pos + size);
        char* r = (char*) buf.data() + pos;
        pos += size;
        return r;
    }

    void read(char *data, size_t size) {
        if (pos + size > buf.size()) {
            throw std::out_of_range("vector_stream::read");
        }
        memcpy(data, buf.data()+pos, size);
        pos += size;
    }

    [[nodiscard]] size_t tellg() const {
        return pos;
    }

    [[nodiscard]] size_t tellp() const {
        return pos;
    }

    void seek(size_t to) {
        pos = to;
    }

    // Drop what was written after `at`. The capacity stays, so a short write
    // after it does not need to grow the buffer - TODO 1103.
    void truncate(size_t at) {
        if (at > buf.size()) return;
        buf.resize(at);
        pos = at;
    }

    // A reply buffer keeps its block for the next reply, up to this size.
    // A larger block is freed, or each connection would hold the largest
    // reply it has seen until it closes - TODO 1110.
    static constexpr size_t reply_keep_bytes = 64 * 1024;
    // How much the last reply over the cap wrote. The block is freed, but the
    // next large reply reserves this much in one step - TODO 1112.
    size_t last_large{};

    void clear() {
        pos = 0;
        if (kind == usage::reply && buf.capacity() > reply_keep_bytes) {
            last_large = buf.size();
            heap::unzeroed_vector<uint8_t>().swap(buf);
        } else {
            buf.clear();
        }
        capacity = {};
    }

    bool good() const {
        return pos <= buf.size();
    }
    bool fail() const {
        return !good();
    }
    void flush(){};
};
#endif //VECTOR_STREAM_H
