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

#ifndef _LOG_ENTRY_HXX_
#define _LOG_ENTRY_HXX_

#include "basic_types.hxx"
#include "async_compat.hxx"
#include "buffer.hxx"
#include "log_val_type.hxx"
#include "ptr.hxx"

#include <cstdint>
#include <cstring>
#include <vector>

#ifdef _NO_EXCEPTION
#include <cassert>
#endif
#include <stdexcept>

// Defined in src/crc32.cxx with C linkage. Forward-declared here so the inline log_entry ctors and
// change_buf can compute the CRC over the entry's payload without pulling in the private crc32.hxx header.
extern "C" uint32_t crc32_8(const void* data, size_t len, uint32_t prev_value);

namespace nuraft {

// Chain type for log_entry's bufs_.  bufs_[0] is always the 9-byte [term | val_type] header (auto-allocated
// by composing ctors); bufs_[1..] are value parts.  SmallVec picks the leanest small-vector already in the
// current dep graph (see async_compat.hxx); 4 inline slots cover the common case (header + 1-3 value parts).
using log_entry_chain = SmallVec< ptr<buffer>, 4 >;

class log_entry {
public:
    // 9-byte header at the start of bufs_[0]: [term (8B) | val_type (1B)]. After §11, term and val_type live
    // here instead of as separate members — same bytes feed the wire/disk record and the in-memory entry,
    // so a serialized record wraps zero-copy into a log_entry via from_serialized().
    static constexpr size_t kHdrSize = sizeof(uint64_t) + sizeof(uint8_t);

    // Single-value composing ctor. Allocates a 9-byte header buf, sets bufs_ = [hdr, value_buf]. Existing
    // call sites in nuraft that construct log_entries from a single buffer keep working unchanged.
    log_entry(ulong term,
              const ptr<buffer>& value_buf,
              log_val_type value_type = log_val_type::app_log,
              uint64_t log_timestamp = 0,
              bool has_crc32 = false,
              uint32_t crc32 = 0,
              bool compute_crc = true)
        : timestamp_us_(log_timestamp)
        , has_crc32_(has_crc32)
        , crc32_(crc32)
    {
        auto hdr = buffer::alloc(kHdrSize);
        write_header(*hdr, term, value_type);
        bufs_.push_back(hdr);
        if (value_buf) { bufs_.push_back(value_buf); }
        if (compute_crc && !has_crc32) {
            crc32_ = compute_chain_crc();
            has_crc32_ = true;
        }
    }

    // Chain composing ctor. Allocates a 9-byte header buf, sets bufs_ = [hdr, *value_bufs]. Used by senders
    // that ship multi-part payloads zero-copy (e.g., ReplicaSet::write — ReplLogHeader + value).
    log_entry(ulong term,
              log_entry_chain value_bufs,
              log_val_type value_type = log_val_type::app_log,
              uint64_t log_timestamp = 0,
              bool has_crc32 = false,
              uint32_t crc32 = 0,
              bool compute_crc = true)
        : timestamp_us_(log_timestamp)
        , has_crc32_(has_crc32)
        , crc32_(crc32)
    {
        auto hdr = buffer::alloc(kHdrSize);
        write_header(*hdr, term, value_type);
        bufs_.push_back(hdr);
        for (auto& b : value_bufs) { bufs_.push_back(std::move(b)); }
        if (compute_crc && !has_crc32) {
            crc32_ = compute_chain_crc();
            has_crc32_ = true;
        }
    }

    // Convenience overload — accepts std::vector for legacy callers (tests, examples) that already build
    // a vector of bufs. Body forwards to the small_vector chain ctor.
    log_entry(ulong term,
              std::vector< ptr<buffer> > const& value_bufs,
              log_val_type value_type = log_val_type::app_log,
              uint64_t log_timestamp = 0,
              bool has_crc32 = false,
              uint32_t crc32 = 0,
              bool compute_crc = true)
        : log_entry(term, log_entry_chain(value_bufs.begin(), value_bufs.end()),
                    value_type, log_timestamp, has_crc32, crc32, compute_crc) {}

    // Internal-use tag for from_serialized's std::make_shared path — keeps construction via the wrap ctor
    // out of casual reach.
    struct serialized_tag { explicit serialized_tag() = default; };

    // Wrap ctor (use via from_serialized). `serialized` already contains [term (8B) | val_type (1B) |
    // value bytes] in one contiguous slab — typically take_ownership'd from disk read or wire decode.
    // bufs_ ends up as a single element pointing at the serialized buf. Zero copy.
    log_entry(serialized_tag,
              ptr<buffer> serialized,
              uint64_t log_timestamp,
              bool has_crc32,
              uint32_t crc32)
        : timestamp_us_(log_timestamp)
        , has_crc32_(has_crc32)
        , crc32_(crc32)
    {
        bufs_.push_back(std::move(serialized));
    }

    // Zero-copy factory for the wrap form. Caller hands us a contiguous serialized buf (header + value);
    // we point bufs_[0] at it directly.
    static ptr<log_entry> from_serialized(ptr<buffer> serialized,
                                          uint64_t log_timestamp = 0,
                                          bool has_crc32 = false,
                                          uint32_t crc32 = 0) {
        return cs_new<log_entry>(serialized_tag{}, std::move(serialized),
                                  log_timestamp, has_crc32, crc32);
    }

    __nocopy__(log_entry);

public:
    ulong get_term() const {
        ulong t;
        std::memcpy(&t, bufs_[0]->data_begin(), sizeof(ulong));
        return t;
    }

    void set_term(ulong term) {
        std::memcpy(bufs_[0]->data_begin(), &term, sizeof(ulong));
    }

    log_val_type get_val_type() const {
        return static_cast< log_val_type >(bufs_[0]->data_begin()[sizeof(ulong)]);
    }

    bool is_buf_null() const {
        // No value bytes — either single-buf form is header-only, or multi-buf form has no value parts.
        if (bufs_.size() == 1) { return bufs_[0]->size() == kHdrSize; }
        return bufs_.size() < 2 || !bufs_[1];
    }

    buffer& get_buf() const {
        if (is_buf_null()) {
#ifndef _NO_EXCEPTION
            throw std::runtime_error("get_buf cannot be called for a log_entry with nil buffer");
#else
            assert(0);
#endif
        }
        return *get_value_view();
    }

    ptr<buffer> get_buf_ptr() const {
        if (is_buf_null()) { return ptr<buffer>(); }
        return get_value_view();
    }

    // Direct access to the chain — bufs_[0] is the header, bufs_[1..] are value parts. Used by senders that
    // ship the entry zero-copy (folly_rpc_client encode loop) and by the commit pipeline that hands the
    // chain to state_machine::commit_ext_chained.
    log_entry_chain const& bufs() const { return bufs_; }

    // Value-only view of the chain.  Composed form: returns bufs_[1..] (skips the 9-byte header at bufs_[0]).
    // from_serialized form: returns a single-element chain wrapping the value portion of bufs_[0] at offset
    // kHdrSize (zero-copy — aliases into the original blob with shared ownership).  Callers that only need
    // value bytes (e.g., handle_commit → state_machine::commit_ext_chained) use this instead of `bufs()`.
    log_entry_chain value_bufs() const {
        if (bufs_.size() == 1) {
            auto vv = get_value_view();
            log_entry_chain out;
            if (vv && vv->size() > 0) { out.push_back(vv); }
            return out;
        }
        log_entry_chain out;
        for (size_t i = 1; i < bufs_.size(); ++i) { out.push_back(bufs_[i]); }
        return out;
    }

    // Value byte count (matches upstream `buff_->size()` semantic).  Excludes the 9-byte header; wire framing
    // uses `kHdrSize + total_size()` when it needs the on-wire size.  Form-agnostic: from_serialized skips the
    // first kHdrSize bytes of bufs_[0]; composed skips bufs_[0] and sums bufs_[1..].
    size_t total_size() const {
        if (bufs_.size() == 1) {
            auto& b = bufs_[0];
            return (b && b->size() > kHdrSize) ? (b->size() - kHdrSize) : 0;
        }
        size_t total = 0;
        for (size_t i = 1; i < bufs_.size(); ++i) {
            if (bufs_[i]) { total += bufs_[i]->size(); }
        }
        return total;
    }

    // Replace the chain with a single contiguous buf whose bytes ARE the concatenation of the original chain
    // (header + value parts in order). Equivalent to the from_serialized state. Used by storage paths that
    // need to coalesce a chain exceeding a downstream scatter-gather limit — the coalesced buf is kept alive by sticking
    // it on the entry itself, which the caller's cache then keeps alive across in-flight flushes.
    //
    // The bytes ARE identical to what bufs_ contained, so get_term/get_val_type/CRC stay correct without
    // recomputation.
    void replace_with_coalesced(ptr<buffer> coalesced) {
        bufs_.clear();
        bufs_.push_back(std::move(coalesced));
        value_view_.reset();
    }

    // Replace the entire chain with a caller-supplied new chain. Caller owns bufs_[0]'s correctness — its
    // first kHdrSize bytes must encode [term | val_type] so get_term/get_val_type/serialize all still work.
    // Used by storage paths that want to install a multi-piece chain in one shot (e.g., reconstruct after a
    // blob_stream read — header buf + value buf installed atomically without the coalesce work change_buf
    // would force).
    void replace_chain(log_entry_chain new_chain) {
        bufs_ = std::move(new_chain);
        value_view_.reset();
        if (has_crc32_) { crc32_ = compute_chain_crc(); }
    }

    // Replace the value chain while preserving the header in bufs_[0]. After: bufs_ = [hdr, new_value_buf].
    // In the from_serialized state (size==1), the embedded header gets copied into a fresh 9-byte buf so the
    // new value can be installed independently.
    void change_buf(const ptr<buffer>& new_value_buf) {
        if (bufs_.size() == 1) {
            auto hdr_copy = buffer::alloc(kHdrSize);
            std::memcpy(hdr_copy->data_begin(), bufs_[0]->data_begin(), kHdrSize);
            bufs_.clear();
            bufs_.push_back(hdr_copy);
        } else {
            while (bufs_.size() > 1) { bufs_.pop_back(); }
        }
        value_view_.reset();
        if (new_value_buf) { bufs_.push_back(new_value_buf); }
        if (has_crc32_) { crc32_ = compute_chain_crc(); }
    }

    uint64_t get_timestamp() const { return timestamp_us_; }
    void set_timestamp(uint64_t t) { timestamp_us_ = t; }

    bool has_crc32() const { return has_crc32_; }
    uint32_t get_crc32() const { return crc32_; }
    void set_crc32(uint32_t crc) { crc32_ = crc; }

    // Compute the CRC over the current chain contents (hdr + all value parts).  Wire-side receivers use this
    // to verify the CRC that was sent alongside the entry (see asio_service.cxx CRC-on-payload path).
    uint32_t computed_crc32() const { return compute_chain_crc(); }

    // Optional side buffer the storage subsystem can attach to an entry. log_entry itself does NOT
    // interpret these bytes — they ride alongside as an opaque per-entry slot.
    ptr<buffer> private_buf() const { return private_buf_; }
    void set_private_buf(ptr<buffer> b) { private_buf_ = std::move(b); }

private:
    static void write_header(buffer& hdr, ulong term, log_val_type vtype) {
        auto* p = hdr.data_begin();
        std::memcpy(p, &term, sizeof(ulong));
        p[sizeof(ulong)] = static_cast< uint8_t >(vtype);
    }

    uint32_t compute_chain_crc() const {
        // CRC covers value bytes only (matches upstream nuraft's `crc32_8(buff_->data_begin(), buff_->size(), 0)`
        // and the wire-side receiver in asio_service.cxx).  Form-agnostic: from_serialized form skips the first
        // kHdrSize bytes of bufs_[0]; composed form iterates bufs_[1..].
        uint32_t c = 0;
        if (bufs_.size() == 1) {
            auto& b = bufs_[0];
            if (b && b->size() > kHdrSize) {
                c = crc32_8(b->data_begin() + kHdrSize, b->size() - kHdrSize, 0);
            }
        } else {
            for (size_t i = 1; i < bufs_.size(); ++i) {
                if (bufs_[i]) { c = crc32_8(bufs_[i]->data_begin(), bufs_[i]->size(), c); }
            }
        }
        return c;
    }

    // Lazy value-only view. For the single-buf (from_serialized) form, take_ownership wraps bufs_[0] at
    // offset kHdrSize — the deleter captures bufs_[0] to keep the source bytes alive. For the multi-buf
    // composing form, coalesces bufs_[1..] into a freshly allocated buffer.
    ptr<buffer> get_value_view() const {
        if (value_view_) { return value_view_; }
        if (bufs_.size() == 1) {
            auto src = bufs_[0];
            value_view_ = buffer::take_ownership(
                src->data_begin() + kHdrSize, src->size() - kHdrSize,
                [held = src](byte*) noexcept { (void)held; });
        } else {
            size_t value_size = 0;
            for (size_t i = 1; i < bufs_.size(); ++i) {
                if (bufs_[i]) { value_size += bufs_[i]->size(); }
            }
            value_view_ = buffer::alloc(value_size);
            for (size_t i = 1; i < bufs_.size(); ++i) {
                if (bufs_[i]) {
                    bufs_[i]->pos(0);
                    value_view_->put(*bufs_[i]);
                }
            }
            value_view_->pos(0);
        }
        return value_view_;
    }

    log_entry_chain bufs_;
    mutable ptr<buffer> value_view_;
    ptr<buffer> private_buf_;   // opaque side buffer; storage subsystem owns its contents
    uint64_t timestamp_us_{0};
    bool has_crc32_{false};
    uint32_t crc32_{0};
};

}

#endif //_LOG_ENTRY_HXX_
