//
// Copyright (C) 2010 Square, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// A modified derivative work: Square's Tape QueueFile translated to C++ for
// barch. See queue_file.h and TODO 351 for what was changed and why.
//
#include "queue_file.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <cstdio>
#include <fcntl.h>
#include <sys/stat.h>
#ifndef _WIN32
#include <sys/uio.h>
#endif
#include <unistd.h>

namespace queue_file_anon {
    /** the leading bit says "versioned", and the version is 1 */
    constexpr uint32_t versioned_header = 0x80000001u;

    [[noreturn]] void qf_fail(const std::string& what, const std::string& path) {
        throw std::runtime_error(what + " [" + path + "]: " + std::strerror(errno));
    }
    [[noreturn]] void qf_fail_plain(const std::string& what) {
        throw std::runtime_error(what);
    }

    int retry_ftruncate(int fd, off_t length) {
        int rc;
        do {
            rc = ::ftruncate(fd, length);
        } while (rc != 0 && errno == EINTR);
        return rc;
    }

    int retry_fsync(int fd) {
        int rc;
        do {
            rc = ::fsync(fd);
        } while (rc != 0 && errno == EINTR);
        return rc;
    }

    int retry_fdatasync(int fd) {
        int rc;
        do {
            rc = ::fdatasync(fd);
        } while (rc != 0 && errno == EINTR);
        return rc;
    }

    bool pwrite_all(int fd, const uint8_t* data, size_t count, off_t offset) {
        size_t done = 0;
        while (done < count) {
            const ssize_t n = ::pwrite(fd, data + done, count - done, offset + (off_t) done);
            if (n < 0) {
                if (errno == EINTR) continue;
                return false;
            }
            if (n == 0) {
                errno = EIO;
                return false;
            }
            done += (size_t) n;
        }
        return true;
    }

    void sync_parent_dir(const std::string& path) {
#ifndef _WIN32
        const auto slash = path.find_last_of('/');
        const std::string dir = slash == std::string::npos
            ? "." : (slash == 0 ? "/" : path.substr(0, slash));
        const int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
        if (dfd >= 0) {
            (void) retry_fsync(dfd);
            ::close(dfd);
        }
#else
        (void) path;
#endif
    }

    /*
     * Big endian on disk, byte by byte, because that is what the Java writes and
     * the point of the port is that either can read the other's files. Not
     * htobe64: this has to be exact, not merely consistent.
     */
    void qf_put_u32(uint8_t* b, uint32_t v) {
        b[0] = (uint8_t) (v >> 24); b[1] = (uint8_t) (v >> 16);
        b[2] = (uint8_t) (v >> 8);  b[3] = (uint8_t) v;
    }
    uint32_t qf_get_u32(const uint8_t* b) {
        return ((uint32_t) b[0] << 24) | ((uint32_t) b[1] << 16)
             | ((uint32_t) b[2] << 8)  | (uint32_t) b[3];
    }
    void qf_put_u64(uint8_t* b, uint64_t v) {
        for (int i = 0; i < 8; ++i)
            b[i] = (uint8_t) (v >> (56 - 8 * i));
    }
    uint64_t qf_get_u64(const uint8_t* b) {
        uint64_t v = 0;
        for (int i = 0; i < 8; ++i)
            v = (v << 8) | (uint64_t) b[i];
        return v;
    }
} // namespace queue_file_anon

using namespace queue_file_anon;

namespace barch {

    queue_file::queue_file(const std::string& path, sync_policy sync, bool zero_removed,
                           bool force_legacy)
        : path(path), policy(sync), zero_removed(zero_removed) {
        // only `each_add` needs the file itself to be synchronous; the others
        // sync when they are told to, or when enough has piled up - TODO 352
        const int sync_flag = policy.when == sync_when::each_add ? O_DSYNC : 0;

        /*
         * A new file is built under a temporary name and renamed into place, so
         * an interrupted creation cannot leave a half-written header that the
         * next open would try to read. The rename is the atomic step.
         */
        if (::access(path.c_str(), F_OK) != 0) {
            const std::string tmp = path + ".tmp";
            const int t = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC | sync_flag, 0644);
            if (t < 0)
                qf_fail("could not create the queue file", tmp);
            uint8_t head[32]{};
            uint32_t head_len = 0;
            if (force_legacy) {
                qf_put_u32(head, (uint32_t) initial_length);   // leading bit clear: legacy
                head_len = 16;
            } else {
                qf_put_u32(head, versioned_header);
                qf_put_u64(head + 4, initial_length);
                head_len = 32;
            }
            bool ok = retry_ftruncate(t, (off_t) initial_length) == 0
                      && pwrite_all(t, head, head_len, 0)
                      && retry_fsync(t) == 0;
            const int saved = ok ? 0 : errno;
            ::close(t);
            if (!ok) {
                ::unlink(tmp.c_str());
                errno = saved;
                qf_fail("could not initialise the queue file", tmp);
            }
            if (::rename(tmp.c_str(), path.c_str()) != 0) {
                const int ren_err = errno;
                ::unlink(tmp.c_str());
                errno = ren_err;
                qf_fail("could not rename the new queue file into place", tmp);
            }
            sync_parent_dir(path);
        }

        fd = ::open(path.c_str(), O_RDWR | sync_flag);
#ifdef _WIN32
        if (fd >= 0 && policy.when == sync_when::each_add)
            fd = barch_win32_write_through(fd);
#endif
        if (fd < 0)
            qf_fail("could not open the queue file", path);

        // Close fd if any validation or header read throws before the constructor
        // completes (~queue_file does not run on a thrown constructor) - TODO 1284.
        struct fd_guard {
            int& handle;
            bool armed = true;
            ~fd_guard() {
                if (armed && handle >= 0) {
                    ::close(handle);
                    handle = -1;
                }
            }
        } guard{fd};

        uint8_t buffer[32]{};
        read_at(0, buffer, 32);

        // force_legacy only affects creation; existing files use their header bit.
        versioned = (buffer[0] & 0x80) != 0;
        uint64_t first_offset = 0;
        uint64_t last_offset = 0;
        if (versioned) {
            header_length = 32;
            const uint32_t version = qf_get_u32(buffer) & 0x7FFFFFFFu;
            if (version != 1) {
                qf_fail_plain("cannot read queue file version " + std::to_string(version)
                           + " [" + path + "]: only version 1 and legacy are understood");
            }
            file_length = qf_get_u64(buffer + 4);
            element_count = qf_get_u32(buffer + 12);
            first_offset = qf_get_u64(buffer + 16);
            last_offset = qf_get_u64(buffer + 24);
        } else {
            header_length = 16;
            file_length = qf_get_u32(buffer);
            element_count = qf_get_u32(buffer + 4);
            first_offset = qf_get_u32(buffer + 8);
            last_offset = qf_get_u32(buffer + 12);
        }

        /*
         * Two sanity checks that turn a corrupt file into a refusal rather than
         * into wild reads. The length in the header is the authority on how big
         * the ring is, so a file shorter than it says has lost its tail, and one
         * that claims to be smaller than its own header is nonsense.
         */
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            qf_fail("could not stat the queue file", path);
        }
        if (file_length > (uint64_t) st.st_size) {
            const auto actual = std::to_string((uint64_t) st.st_size);
            qf_fail_plain("queue file is truncated [" + path + "]: header says "
                       + std::to_string(file_length) + " bytes, the file is " + actual);
        }
        if (file_length <= header_length) {
            const auto claimed = std::to_string(file_length);
            qf_fail_plain("queue file is corrupt [" + path + "]: the length in its header ("
                       + claimed + ") is not larger than the header");
        }
        // Any non-zero element offset must sit inside the ring [header_length, file_length).
        // Without this, wrap_position() could leave position >= file_length and underflow
        // (file_length - position) in ring_read() - TODO 1083.
        if ((first_offset != 0 && (first_offset < header_length || first_offset >= file_length))
            || (last_offset != 0 && (last_offset < header_length || last_offset >= file_length))) {
            qf_fail_plain("queue file is corrupt [" + path + "]: element offset outside ring");
        }
        if (element_count == 0 && (first_offset != 0 || last_offset != 0)) {
            qf_fail_plain("queue file is corrupt [" + path + "]: empty queue has non-zero element offset");
        }
        if (element_count > 0 && (first_offset == 0 || last_offset == 0)) {
            qf_fail_plain("queue file is corrupt [" + path + "]: non-empty queue has zero element offset");
        }

        // a length that can't be right leaves the file damaged rather than
        // unopenable - TODO 515. A caller walks it and truncates to what reads
        try {
            first = read_element(first_offset);
        } catch (const std::exception& e) {
            damaged_reason = e.what();
            first = element{first_offset, 0};
        }
        try {
            last = read_element(last_offset);
        } catch (const std::exception& e) {
            if (damaged_reason.empty())
                damaged_reason = e.what();
            last = element{last_offset, 0};
        }
        if (damaged_reason.empty() && element_count > 0 && used_bytes() > file_length) {
            damaged_reason = "element lengths exceed ring size";
        }
        guard.armed = false;
    }

    void queue_file::check_framed() const {
        if (!damaged_reason.empty())
            qf_fail_plain("the queue file [" + path + "] has an element that doesn't frame ("
                          + damaged_reason + ") and has to be truncated to what reads first");
    }

    queue_file::~queue_file() {
        if (fd >= 0)
            ::close(fd);
    }

    void queue_file::read_at(uint64_t position, uint8_t* into, uint32_t count) const {
        uint32_t done = 0;
        while (done < count) {
            const ssize_t n = ::pread(fd, into + done, count - done, (off_t) (position + done));
            if (n < 0) {
                if (errno == EINTR) continue;
                qf_fail("reading the queue file", path);
            }
            if (n == 0)
                qf_fail_plain("queue file ended early [" + path + "] reading "
                           + std::to_string(count) + " bytes at " + std::to_string(position));
            done += (uint32_t) n;
        }
    }

    void queue_file::check_usable() const {
        if (!broken_reason.empty())
            qf_fail_plain("the queue file [" + path + "] takes no more changes: " + broken_reason);
    }

    void queue_file::fail_broken(const std::string& what) const {
        const std::string why = what + ": " + std::strerror(errno);
        if (broken_reason.empty())
            broken_reason = why;
        qf_fail_plain(why + " [" + path + "]");
    }

    bool queue_file::datasync() const {
        uint32_t left = failing_syncs_for_test.load(std::memory_order_relaxed);
        while (left > 0) {
            if (failing_syncs_for_test.compare_exchange_weak(left, left - 1)) {
                errno = EIO;
                return false;
            }
        }
        return retry_fdatasync(fd) == 0;
    }

    void queue_file::write_at(uint64_t position, const uint8_t* from, uint32_t count) const {
        writes_for_test.fetch_add(1, std::memory_order_relaxed);
        uint32_t done = 0;
        while (done < count) {
            const ssize_t n = ::pwrite(fd, from + done, count - done, (off_t) (position + done));
            if (n < 0) {
                if (errno == EINTR) continue;
                // part of it may be down and part not, so nothing after this
                // can be trusted to land where the header says - TODO 499
                fail_broken("writing the queue file failed");
            }
            if (n == 0) {
                errno = EIO;
                fail_broken("writing the queue file failed");
            }
            done += (uint32_t) n;
        }
    }

    uint64_t queue_file::wrap_position(uint64_t position) const {
        return position < file_length ? position : header_length + position - file_length;
    }

    void queue_file::ring_read(uint64_t position, uint8_t* into, uint32_t count) const {
        position = wrap_position(position);
        if (position < header_length || position >= file_length || count > file_length - header_length) {
            qf_fail_plain("queue file ring_read out of bounds [" + path + "]");
        }
        if (count <= file_length - position) {
            read_at(position, into, count);
            return;
        }
        // the read runs off the end, so it comes back round to just after the header
        const auto before_end = (uint32_t) (file_length - position);
        read_at(position, into, before_end);
        read_at(header_length, into + before_end, count - before_end);
    }

    void queue_file::ring_write(uint64_t position, const uint8_t* from, uint32_t count) const {
        position = wrap_position(position);
        if (position < header_length || position >= file_length || count > file_length - header_length) {
            qf_fail_plain("queue file ring_write out of bounds [" + path + "]");
        }
        if (count <= file_length - position) {
            write_at(position, from, count);
            return;
        }
        const auto before_end = (uint32_t) (file_length - position);
        write_at(position, from, before_end);
        write_at(header_length, from + before_end, count - before_end);
    }

    /*
     * Under each_add every write waits on the device, so writing the length and
     * the bytes apart cost an add a wait more than it needs - TODO 1007. Together
     * they are still before the header, which is the order that matters. An
     * element that wraps, or is too big to copy cheaply, keeps two writes.
     */
    void queue_file::write_element(uint64_t position, const uint8_t* data, uint32_t count) const {
        uint8_t head[element_header_length]{};
        qf_put_u32(head, count);
        position = wrap_position(position);
#ifndef _WIN32
        if (position + element_header_length + count <= file_length) {
            writes_for_test.fetch_add(1, std::memory_order_relaxed);
            struct iovec iov[2]{};
            iov[0].iov_base = head;
            iov[0].iov_len = element_header_length;
            int iov_idx = 0;
            int iov_cnt = 1;
            if (count > 0) {
                iov[1].iov_base = const_cast<uint8_t*>(data);
                iov[1].iov_len = count;
                iov_cnt = 2;
            }
            uint64_t off = position;
            while (iov_idx < iov_cnt) {
                const ssize_t n = ::pwritev(fd, iov + iov_idx, iov_cnt - iov_idx, (off_t) off);
                if (n < 0) {
                    if (errno == EINTR) continue;
                    fail_broken("writing the queue file failed");
                }
                if (n == 0) {
                    errno = EIO;
                    fail_broken("writing the queue file failed");
                }
                size_t rem = (size_t) n;
                off += rem;
                while (iov_idx < iov_cnt && rem >= iov[iov_idx].iov_len) {
                    rem -= iov[iov_idx].iov_len;
                    ++iov_idx;
                }
                if (iov_idx < iov_cnt && rem > 0) {
                    iov[iov_idx].iov_base = static_cast<uint8_t*>(iov[iov_idx].iov_base) + rem;
                    iov[iov_idx].iov_len -= rem;
                }
            }
            return;
        }
        ring_write(position, head, element_header_length);
        if (count > 0)
            ring_write(position + element_header_length, data, count);
#else
        if (count > one_write_limit || position + element_header_length + count > file_length) {
            ring_write(position, head, element_header_length);
            if (count > 0)
                ring_write(position + element_header_length, data, count);
            return;
        }
        std::vector<uint8_t> framed(element_header_length + count);
        std::memcpy(framed.data(), head, element_header_length);
        if (count > 0)
            std::memcpy(framed.data() + element_header_length, data, count);
        write_at(position, framed.data(), (uint32_t) framed.size());
#endif
    }

    void queue_file::ring_erase(uint64_t position, uint64_t length) const {
        static const std::vector<uint8_t> zeroes(initial_length, 0);
        while (length > 0) {
            const auto chunk = (uint32_t) std::min<uint64_t>(length, zeroes.size());
            ring_write(position, zeroes.data(), chunk);
            length -= chunk;
            position += chunk;
        }
    }

    queue_file::element queue_file::read_element(uint64_t position) const {
        if (position == 0)
            return element{};
        uint8_t head[element_header_length]{};
        ring_read(position, head, element_header_length);
        const uint32_t length = qf_get_u32(head);
        /*
         * A length no ring this size could hold is refused here rather than
         * further on - TODO 363.
         *
         * This is the state the durability note in the header describes: below
         * `each_add` nothing orders the element's bytes against the header that
         * points at them, so a crash can leave a header counting an element
         * whose first four bytes never arrived. Those four bytes are the
         * length, so what comes back is whatever was in that space.
         *
         * It was caught anyway, one read later, by the file ending early. The
         * reason to catch it here is that the caller sizes a buffer from this
         * first: a 0xFFFFFFFF length meant asking for four gigabytes and then
         * failing, which on a machine that overcommits is a real allocation of
         * a real four gigabytes before the error arrives.
         */
        // saturating, because a corrupt header can claim a length barely over the
        // header's own and the subtraction would wrap into a number that refuses
        // nothing - the open time check only guarantees file_length > header_length
        const uint64_t ring = file_length - header_length;
        if (const uint64_t room = ring > element_header_length
                                  ? ring - element_header_length : 0;
            length > room) {
            qf_fail_plain("queue file element is not possible [" + path + "]: the element at "
                       + std::to_string(position) + " says it is " + std::to_string(length)
                       + " bytes and the whole ring holds " + std::to_string(room));
        }
        return element{position, length};
    }

    void queue_file::write_header(uint64_t length, uint32_t count, uint64_t first_position,
                                  uint64_t last_position) const {
        uint8_t buffer[32]{};
        if (versioned) {
            qf_put_u32(buffer, versioned_header);
            qf_put_u64(buffer + 4, length);
            qf_put_u32(buffer + 12, count);
            qf_put_u64(buffer + 16, first_position);
            qf_put_u64(buffer + 24, last_position);
            write_at(0, buffer, 32);
            return;
        }
        qf_put_u32(buffer, (uint32_t) length);     // signed in Java, so the top bit is clear
        qf_put_u32(buffer + 4, count);
        qf_put_u32(buffer + 8, (uint32_t) first_position);
        qf_put_u32(buffer + 12, (uint32_t) last_position);
        write_at(0, buffer, 16);
    }

    void queue_file::set_file_length(uint64_t new_length) const {
        if (retry_ftruncate(fd, (off_t) new_length) != 0)
            qf_fail("could not resize the queue file", path);
        // the length is metadata, so it needs its own sync: O_DSYNC does not cover it
        if (retry_fsync(fd) != 0)
            fail_broken("could not sync the queue file's new length");
    }

    uint64_t queue_file::used_bytes() const {
        // held removals still own their room - TODO 1008
        if (disk_count() == 0)
            return header_length;
        const uint64_t head = disk_first().position;
        if (last.position >= head) {
            // one contiguous run
            return (last.position - head)
                   + element_header_length + last.length
                   + header_length;
        }
        // wrapped: the tail is before the head in the file
        return last.position
               + element_header_length + last.length
               + file_length - head;
    }

    uint64_t queue_file::remaining_bytes() const {
        const uint64_t used = used_bytes();
        return file_length > used ? file_length - used : 0;
    }

    void queue_file::expand_for_bytes(uint64_t needed_bytes) {
        uint64_t remaining = remaining_bytes();
        if (remaining >= needed_bytes)
            return;

        // Legacy headers store file_length in 31 bits (bit 31 is the versioned flag).
        const uint64_t max_file_length = versioned
            ? (uint64_t) std::numeric_limits<off_t>::max()
            : 0x7FFFFFFFULL;
        // double until it fits, which keeps the length a power of two
        uint64_t previous = file_length;
        uint64_t new_length = previous;
        do {
            if (previous > max_file_length / 2)
                qf_fail_plain("queue file cannot grow further [" + path + "]");
            remaining += previous;
            new_length = previous << 1;
            previous = new_length;
        } while (remaining < needed_bytes);

        set_file_length(new_length);

        if (disk_count() == 0) {
            write_header(new_length, 0, 0, 0);
            file_length = new_length;
            return;
        }

        /*
         * If the ring wrapped, the part that sits at the front of the file now
         * has room after the old end, so it is copied there and the queue
         * becomes one contiguous run again. Source and destination cannot
         * overlap: the copy goes to the old end, and what is copied is at most
         * everything before it.
         */
        const uint64_t head = disk_first().position;
        const uint64_t end_of_last = wrap_position(last.position + element_header_length
                                                   + last.length);
        uint64_t copied = 0;
        if (end_of_last <= head) {
            const uint64_t count = end_of_last - header_length;
            std::vector<uint8_t> chunk(std::min<uint64_t>(count, initial_length));
            uint64_t moved = 0;
            while (moved < count) {
                const auto n = (uint32_t) std::min<uint64_t>(count - moved, chunk.size());
                read_at(header_length + moved, chunk.data(), n);
                write_at(file_length + moved, chunk.data(), n);
                moved += n;
            }
            copied = count;
        }

        // commit: the header is what makes the new length and positions real
        if (last.position < head) {
            const uint64_t new_last = file_length + last.position - header_length;
            write_header(new_length, disk_count(), head, new_last);
            last = element{new_last, last.length};
            // with removals held the live head can be in the part that moved too
            if (held_removed > 0 && !first.null() && first.position < head)
                first = element{file_length + first.position - header_length, first.length};
        } else {
            write_header(new_length, disk_count(), head, last.position);
        }

        file_length = new_length;

        if (zero_removed && copied > 0)
            ring_erase(header_length, copied);
    }

    void queue_file::expand_if_necessary(uint64_t data_length) {
        if (data_length > std::numeric_limits<uint64_t>::max() - element_header_length)
            qf_fail_plain("queue file expansion size overflow [" + path + "]");
        expand_for_bytes(element_header_length + data_length);
    }

    void queue_file::reserve(uint64_t bytes) {
        if (bytes == 0)
            return;
        check_usable();
        check_framed();
        if (bytes > std::numeric_limits<uint64_t>::max() - held)
            qf_fail_plain("queue file reserve size overflow [" + path + "]");
        const uint64_t want = held + bytes;
        expand_for_bytes(want);

        /*
         * Growing is an ftruncate, which leaves a hole: the size is there but no
         * blocks are, and on a full disk the write into it is what fails. So the
         * free part gets its blocks now. A filesystem without fallocate keeps
         * the hole - there's nothing better to do there.
         */
        auto allocate = [&](uint64_t from, uint64_t to) {
            if (to <= from)
                return;
            int rc;
            do {
                rc = ::fallocate(fd, 0, (off_t) from, (off_t) (to - from));
            } while (rc != 0 && errno == EINTR);
            if (rc != 0 && errno != EOPNOTSUPP && errno != ENOSYS)
                qf_fail("could not allocate room in the queue file", path);
        };
        if (disk_count() == 0) {
            allocate(header_length, file_length);
        } else {
            const uint64_t head = disk_first().position;
            const uint64_t end_of_last = wrap_position(last.position + element_header_length
                                                       + last.length);
            if (end_of_last > head) {
                allocate(end_of_last, file_length);         // after the run, then
                allocate(header_length, head);              // before it, where it wraps to
            } else {
                allocate(end_of_last, head);                // wrapped: the gap between
            }
        }
        held = want;
    }

    void queue_file::release(uint64_t bytes) {
        held -= std::min(bytes, held);
    }

    void queue_file::add(const uint8_t* data, uint32_t count, uint64_t from_held) {
        if (data == nullptr && count > 0)
            qf_fail_plain("queue_file::add given no data [" + path + "]");
        if (count > max_element_length)
            qf_fail_plain("element of " + std::to_string(count) + " bytes is larger than this"
                       " format can address [" + path + "]");

        check_usable();
        check_framed();
        // what's held for someone else stays free, so this one needs room past it
        from_held = std::min<uint64_t>({from_held, held, element_header_length + (uint64_t) count});
        const uint64_t extra_held = held - from_held;
        if (extra_held > std::numeric_limits<uint64_t>::max() - count)
            qf_fail_plain("queue file expansion size overflow [" + path + "]");
        expand_if_necessary(count + extra_held);

        // empty on disk, not just to a reader: held removals keep their room
        const bool was_empty = disk_count() == 0;
        const uint64_t position = was_empty
            ? header_length
            : wrap_position(last.position + element_header_length + last.length);

        write_element(position, data, count);

        /*
         * The header last, which is what makes this atomic: until it is written
         * the element is bytes nobody is looking at, and after it the element is
         * in the queue. There is no third state.
         */
        const uint64_t first_position = was_empty ? position : disk_first().position;
        write_header(file_length, disk_count() + 1, first_position, position);

        const bool none_live = empty();
        last = element{position, count};
        ++element_count;
        if (none_live)
            first = last;
        held -= from_held;      // it's in the queue now, so that much is used

        if (policy.when == sync_when::after_bytes) {
            unsynced += element_header_length + count;
            if (policy.bytes > 0 && unsynced >= policy.bytes) {
                try {
                    sync();
                } catch (const std::exception&) {
                    // the element is in the queue already, as written as any
                    // other since the last sync. sync() marked the file broken,
                    // so the next change is the one refused - TODO 499
                }
            }
        } else if (policy.when != sync_when::each_add) {
            unsynced += element_header_length + count;
        }
    }

    void queue_file::add(const std::string& data) {
        if (data.size() > max_element_length)
            qf_fail_plain("element of " + std::to_string(data.size()) + " bytes is larger than this"
                       " format can address [" + path + "]");
        add(reinterpret_cast<const uint8_t*>(data.data()), (uint32_t) data.size());
    }

    void queue_file::add(const std::vector<uint8_t>& data, uint64_t from_held) {
        if (data.size() > max_element_length)
            qf_fail_plain("element of " + std::to_string(data.size()) + " bytes is larger than this"
                       " format can address [" + path + "]");
        add(data.data(), (uint32_t) data.size(), from_held);
    }

    bool queue_file::peek(std::vector<uint8_t>& into) const {
        if (empty())
            return false;
        check_framed();
        into.resize(first.length);
        if (first.length > 0)
            ring_read(first.position + element_header_length, into.data(), first.length);
        return true;
    }

    void queue_file::for_each(const std::function<bool(const uint8_t*, uint32_t)>& fn) const {
        uint64_t position = first.position;
        std::vector<uint8_t> data;
        for (uint32_t i = 0; i < element_count; ++i) {
            const element current = read_element(position);
            data.resize(current.length);
            if (current.length > 0)
                ring_read(wrap_position(current.position + element_header_length),
                          data.data(), current.length);
            if (!fn(data.data(), current.length))
                return;
            position = wrap_position(current.position + element_header_length + current.length);
        }
    }

    void queue_file::remove() {
        remove(1);
    }

    void queue_file::remove(uint32_t n) {
        if (n == 0)
            return;
        check_usable();
        check_framed();
        if (empty())
            qf_fail_plain("cannot remove from an empty queue file [" + path + "]");
        if (n > element_count)
            qf_fail_plain("cannot remove " + std::to_string(n) + " elements from a queue file"
                       " holding " + std::to_string(element_count) + " [" + path + "]");
        const bool hold = policy.when == sync_when::checkpoint;
        if (n == element_count && !hold) {
            removed_total += n;
            clear();
            return;
        }
        if (hold) {
            /*
             * TODO 1008: the header on disk keeps its head, so nothing is
             * written. Removing the last live one doesn't walk on: past `last`
             * is no element.
             */
            if (held_removed == 0)
                kept_first = first;
            if (n == element_count) {
                first = element{};
            } else {
                element at = first;
                for (uint32_t i = 0; i < n; ++i)
                    at = read_element(wrap_position(at.position + element_header_length + at.length));
                first = at;
            }
            element_count -= n;
            held_removed += n;
            removed_total += n;
            return;
        }

        const uint64_t erase_from = first.position;
        uint64_t erase_length = 0;

        /*
         * Walk n elements forward to find the new head, through read_element so
         * a length that can't be right is refused before anything is written -
         * TODO 515. A bare read here made a garbage length the head, and the
         * next peek sized its buffer from it: up to 4 GB, the thing TODO 363
         * stopped on every other path.
         */
        uint64_t new_first = first.position;
        uint32_t new_first_length = first.length;
        for (uint32_t i = 0; i < n; ++i) {
            erase_length += element_header_length + new_first_length;
            const element next = read_element(
                wrap_position(new_first + element_header_length + new_first_length));
            new_first = next.position;
            new_first_length = next.length;
        }

        write_header(file_length, element_count - n, new_first, last.position);
        element_count -= n;
        removed_total += n;
        first = element{new_first, new_first_length};

        if (zero_removed)
            ring_erase(erase_from, erase_length);
    }

    void queue_file::commit_removals(uint64_t mark) {
        const uint64_t committed = removed_total - held_removed;
        mark = std::min(mark, removed_total);
        if (mark <= committed)
            return;
        check_usable();
        check_framed();
        const auto n = (uint32_t) (mark - committed);
        if (n == disk_count()) {
            // everything on disk goes, live ones too, since n <= held_removed
            clear();
            return;
        }
        // n < disk_count(), so every step lands on an element
        const uint64_t erase_from = kept_first.position;
        uint64_t erase_length = 0;
        element at = kept_first;
        for (uint32_t i = 0; i < n; ++i) {
            erase_length += element_header_length + at.length;
            at = read_element(wrap_position(at.position + element_header_length + at.length));
        }
        write_header(file_length, disk_count() - n, at.position, last.position);
        held_removed -= n;
        kept_first = held_removed > 0 ? at : element{};
        if (zero_removed)
            ring_erase(erase_from, erase_length);
    }

    void queue_file::truncate(uint32_t keep) {
        if (keep >= element_count)
            return;
        check_usable();
        // a clear drops held removals too. Only a repair at open truncates,
        // and nothing is held then
        if (keep == 0) {
            clear();
            return;
        }

        // validate the head too so truncate(1) cannot clear damaged_reason over a bad first element
        element at = read_element(first.position);
        const element head_el = at;
        for (uint32_t i = 1; i < keep; ++i)
            at = read_element(wrap_position(at.position + element_header_length + at.length));

        const uint64_t erase_from = wrap_position(at.position + element_header_length + at.length);
        const uint64_t erase_to = wrap_position(last.position + element_header_length + last.length);

        // the header is what makes it so, the same as remove(). Held removals
        // stay held - TODO 1008
        write_header(file_length, keep + held_removed, disk_first().position, at.position);
        element_count = keep;
        first = head_el;
        last = at;
        damaged_reason.clear();         // what's left all framed on the way here
        if (zero_removed) {
            const uint64_t erase_length = erase_to >= erase_from
                ? erase_to - erase_from
                : (file_length - erase_from) + (erase_to - header_length);
            ring_erase(erase_from, erase_length);
        }
    }

    void queue_file::sync() const {
        // a sync after a failed one can succeed without the pages that failed,
        // so it's never taken as good news - TODO 499
        check_usable();
        if (policy.when == sync_when::each_add) {
            unsynced = 0;               // O_DSYNC already put it there
            return;
        }
        if (!datasync())
            fail_broken("could not sync the queue file");
        unsynced = 0;
    }

    void queue_file::sync_failed(int error) const {
        errno = error;
        fail_broken("could not sync the queue file");
    }

    void queue_file::reset() {
        const std::string was = broken_reason;
        broken_reason.clear();
        try {
            clear();
            if (!datasync())
                fail_broken("could not sync the queue file after emptying it");
        } catch (...) {
            if (broken_reason.empty())
                broken_reason = was;
            throw;
        }
        unsynced = 0;
    }

    void queue_file::clear() {
        check_usable();
        // held room is part of the length, so while any is held the file keeps
        // its length rather than going back to the initial one - TODO 471
        const uint64_t length = held > 0 ? file_length : initial_length;
        if (file_length < length)
            set_file_length(length);
        write_header(length, 0, 0, 0);
        damaged_reason.clear();

        element_count = 0;
        first = element{};
        last = element{};
        // held removals go with the rest - TODO 1008
        held_removed = 0;
        kept_first = element{};
        const uint64_t old_length = file_length;
        file_length = length;

        if (zero_removed)
            ring_erase(header_length, length - header_length);
        if (old_length > length)
            set_file_length(length);
    }
}
