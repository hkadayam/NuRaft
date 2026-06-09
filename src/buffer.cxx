/************************************************************************
Modifications Copyright 2017-2019 eBay Inc.
Author/Developer(s): Jung-Sang Ahn

Original Copyright:
See URL: https://github.com/datatechnology/cornerstone

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#include "buffer.hxx"
#include "stat_mgr.hxx"

#include <cstring>
#include <iostream>
#include <new>

namespace nuraft {

ptr<buffer> buffer::alloc(const size_t size) {
    static stat_elem& num_allocs = *stat_mgr::get_instance()->create_stat
        (stat_elem::COUNTER, "num_buffer_allocs");
    static stat_elem& num_active = *stat_mgr::get_instance()->create_stat
        (stat_elem::COUNTER, "num_active_buffers");

    if (size >= 0x80000000) {
        throw std::out_of_range( "size exceed the max size that "
                                 "nuraft::buffer could support" );
    }

    // One allocation holds the buffer header followed by the data bytes.
    char* mem = new char[sizeof(buffer) + size];
    byte* data = reinterpret_cast<byte*>(mem) + sizeof(buffer);
    buffer* buf = new (mem) buffer(data, static_cast<uint32_t>(size), 0);

    num_allocs++;
    num_active++;

    return ptr<buffer>(buf, [](buffer* p) {
        static stat_elem& na = *stat_mgr::get_instance()->create_stat
            (stat_elem::COUNTER, "num_active_buffers");
        na--;
        p->~buffer();
        delete[] reinterpret_cast<char*>(p);
    });
}

ptr<buffer> buffer::take_ownership(byte* data,
                                   size_t size,
                                   std::function<void(byte*)> free_fn) {
    static stat_elem& num_allocs = *stat_mgr::get_instance()->create_stat
        (stat_elem::COUNTER, "num_buffer_allocs");
    static stat_elem& num_active = *stat_mgr::get_instance()->create_stat
        (stat_elem::COUNTER, "num_active_buffers");

    if (size >= 0x80000000) {
        throw std::out_of_range( "size exceed the max size that "
                                 "nuraft::buffer could support" );
    }

    buffer* buf = new buffer(data, static_cast<uint32_t>(size), 0);

    num_allocs++;
    num_active++;

    return ptr<buffer>(buf, [fn = std::move(free_fn)](buffer* p) mutable {
        static stat_elem& na = *stat_mgr::get_instance()->create_stat
            (stat_elem::COUNTER, "num_active_buffers");
        na--;
        if (fn) { fn(p->data_); }
        delete p;
    });
}

ptr<buffer> buffer::copy(const buffer& buf) {
    ptr<buffer> other = alloc(buf.size() - buf.pos());
    other->put(buf);
    other->pos(0);
    return other;
}

ptr<buffer> buffer::clone(const buffer& buf) {
    ptr<buffer> other = alloc(buf.size());
    ::memcpy(other->data_begin(), buf.data_begin(), buf.size());
    other->pos(0);
    return other;
}

ptr<buffer> buffer::expand(const buffer& buf, uint32_t new_size) {
     if (new_size >= 0x80000000) {
        throw std::out_of_range( "size exceed the max size that "
                                 "nuraft::buffer could support" );
    }

    if (new_size < buf.size()) {
        throw std::out_of_range( "realloc() new_size is less than "
                                 "old size" );
    }
    ptr<buffer> other = alloc(new_size);
    ::memcpy(other->data_begin(), buf.data_begin(), buf.size());
    other->pos(buf.pos());
    return other;
}

size_t buffer::container_size() const {
    return sizeof(buffer) + size_;
}

size_t buffer::size() const {
    return size_;
}

size_t buffer::pos() const {
    return pos_;
}

byte* buffer::data() const {
    return data_ + pos_;
}

byte* buffer::data_begin() const {
    return data_;
}

int32 buffer::get_int() {
    if (size_ - pos_ < sz_int) {
        throw std::overflow_error
              ( "insufficient buffer available for an int32 value" );
    }

    byte* d = data();
    int32 val = 0;
    for (size_t i = 0; i < sz_int; ++i) {
        int32 byte_val = (int32)*(d + i);
        val += (byte_val << (i * 8));
    }

    pos_ += sz_int;
    return val;
}

ulong buffer::get_ulong() {
    if (size_ - pos_ < sz_ulong) {
        throw std::overflow_error
              ( "insufficient buffer available for an ulong value" );
    }

    byte* d = data();
    ulong val = 0L;
    for (size_t i = 0; i < sz_ulong; ++i) {
        ulong byte_val = (ulong)*(d + i);
        val += (byte_val << (i * 8));
    }

    pos_ += sz_ulong;
    return val;
}

byte buffer::get_byte() {
    if (size_ - pos_ < sz_byte) {
        throw std::overflow_error
              ( "insufficient buffer available for a byte" );
    }

    byte val = *data();
    pos_ += sz_byte;
    return val;
}

const byte* buffer::get_bytes(size_t& len)
{
    if (size_ - pos_ < sz_int) {
        throw std::overflow_error
              ( "insufficient buffer available for a bytes length (int32)" );
    }

    byte* d = data();
    int32 val = 0;
    for (size_t i = 0; i < sz_int; ++i) {
        int32 byte_val = (int32)*(d + i);
        val += (byte_val << (i * 8));
    }

    pos_ += sz_int;
    len = val;

    d = data();
    if ( size_ - pos_ < len) {
        throw std::overflow_error
              ( "insufficient buffer available for a byte array" );
    }

    pos_ += len;
    return reinterpret_cast<const byte*>(d);
}

void buffer::pos(size_t p) {
    pos_ = (p > size_) ? size_ : static_cast<uint32_t>(p);
}

const char* buffer::get_str() {
    size_t p = pos_;
    size_t s = size_;
    size_t i = 0;
    byte* d = data();
    while ( (p + i) < s && *(d + i) ) ++i;
    if (i == 0) {
        // Empty string, move forward 1 byte for NULL character.
        pos_ += static_cast<uint32_t>(i + 1);
    }
    if (p + i >= s || i == 0) {
        return nilptr;
    }

    pos_ += static_cast<uint32_t>(i + 1);
    return reinterpret_cast<const char*>(d);
}

void buffer::put(byte b) {
    if (size_ - pos_ < sz_byte) {
        throw std::overflow_error("insufficient buffer to store byte");
    }

    byte* d = data();
    *d = b;
    pos_ += sz_byte;
}

void buffer::put(const char* ba, size_t len) {
    put( (const byte*)ba, len );
}

void buffer::put(const byte* ba, size_t len)
{
    if (size_ - pos_ < sz_int) {
        throw std::overflow_error("insufficient buffer to store int32 length");
    }

    byte* d = data();
    for (size_t i = 0; i < sz_int; ++i) {
        *(d + i) = (byte)(len >> (i * 8));
    }

    pos_ += sz_int;

    put_raw(ba, len);
}

void buffer::put(int32 val) {
    if (size_ - pos_ < sz_int) {
        throw std::overflow_error("insufficient buffer to store int32");
    }

    byte* d = data();
    for (size_t i = 0; i < sz_int; ++i) {
        *(d + i) = (byte)(val >> (i * 8));
    }

    pos_ += sz_int;
}

void buffer::put(ulong val) {
    if (size_ - pos_ < sz_ulong) {
        throw std::overflow_error("insufficient buffer to store unsigned long");
    }

    byte* d = data();
    for (size_t i = 0; i < sz_ulong; ++i) {
        *(d + i) = (byte)(val >> (i * 8));
    }

    pos_ += sz_ulong;
}

void buffer::put(const std::string& str) {
    if (size_ - pos_ < (str.length() + 1)) {
        throw std::overflow_error("insufficient buffer to store a string");
    }

    byte* d = data();
    for (size_t i = 0; i < str.length(); ++i) {
        *(d + i) = (byte)str[i];
    }

    *(d + str.length()) = (byte)0;
    pos_ += static_cast<uint32_t>(str.length() + 1);
}

void buffer::get(ptr<buffer>& dst) {
    size_t sz = dst->size() - dst->pos();
    ::memcpy(dst->data(), data(), sz);
    pos_ += static_cast<uint32_t>(sz);
}

void buffer::put(const buffer& buf) {
    size_t src_remaining = buf.size() - buf.pos();
    if ((size_ - pos_) < src_remaining) {
        throw std::overflow_error
              ( "insufficient buffer to hold the other buffer" );
    }

    ::memcpy(data(), buf.data(), src_remaining);
    pos_ += static_cast<uint32_t>(src_remaining);
}

byte* buffer::get_raw(size_t len) {
    if ( size_ - pos_ < len) {
        throw std::overflow_error
              ( "insufficient buffer available for a raw byte array" );
    }

    byte* d = data();
    pos_ += static_cast<uint32_t>(len);
    return d;
}

void buffer::put_raw(const byte* ba, size_t len) {
    if ( size_ - pos_ < len) {
        throw std::overflow_error
              ( "insufficient buffer to store a raw byte array" );
    }

    ::memcpy(data(), ba, len);
    pos_ += static_cast<uint32_t>(len);
}

}  // namespace nuraft;
using namespace nuraft;

std::ostream& nuraft::operator << (std::ostream& out, buffer& buf) {
    if (!out) {
        throw std::ios::failure("bad output stream.");
    }

    out.write(reinterpret_cast<char*>(buf.data()), buf.size() - buf.pos());

    if (!out) {
        throw std::ios::failure("write failed");
    }

    return out;
}

std::istream& nuraft::operator >> (std::istream& in, buffer& buf) {
    if (!in) {
        throw std::ios::failure("bad input stream");
    }

    char* data = reinterpret_cast<char*>(buf.data());
    int size = buf.size() - buf.pos();
    in.read(data, size);

    if (!in) {
        throw std::ios::failure("read failed");
    }

    return in;
}
