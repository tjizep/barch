//
// Created by teejip on 4/1/25.
//

#ifndef VECTOR_STREAM_H
#define VECTOR_STREAM_H
#include "sastam.h"
#include "work_memory.h"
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
    heap::std_vector<uint8_t> buf{};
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
            const size_t next = std::max(n, buf.size() * 2);
            barch::work::charge replacement(barch::work::shared_current(), next);
            barch::work::explicit_buffer separate;
            buf.reserve(next);
            replacement.resize(buf.capacity());
            capacity = std::move(replacement);
        } else if (!capacity.size()) {
            capacity = barch::work::charge(barch::work::shared_current(), buf.capacity());
        }
        buf.resize(n);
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

    void clear() {
        pos = 0;
        buf.clear();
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
