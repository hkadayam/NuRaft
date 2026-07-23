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

#ifndef _STATE_MACHINE_HXX_
#define _STATE_MACHINE_HXX_

#include "async.hxx"
#include "async_compat.hxx"
#include "basic_types.hxx"
#include "buffer.hxx"
#include "log_entry.hxx"
#include "pp_util.hxx"
#include "ptr.hxx"

#include <unordered_map>
#include <vector>

namespace nuraft {

class cluster_config;
class snapshot;
class state_machine {
    __interface_body__(state_machine);

public:
    struct ext_op_params {
        ext_op_params(ulong _log_idx,
                      ptr<buffer>& _data)
            : log_idx(_log_idx)
            , data(_data)
            {}
        ulong log_idx;
        ptr<buffer>& data;
        // May add more parameters in the future.
    };

    /**
     * Commit the given Raft log. Returns a coroutine that resolves on the result buffer; the caller (commit_loop)
     * suspends the reactor while the implementation performs IO. Implementations that don't need to suspend should
     * `co_return` immediately. Memory buffer is owned by caller; clone if you need it past the commit.
     *
     * (Optional default implementation for applications that do not care about commit_ext directly.)
     *
     * @param log_idx Raft log number to commit.
     * @param data Payload of the Raft log.
     * @return Result value of state machine.
     */
    virtual AsyncTask<ptr<buffer>> commit(const ulong log_idx,
                                                  buffer& data) {
        ASYNC_RETURN(nullptr);
    }

    /**
     * Extended version of `commit`, for users that want to keep the data without any extra memory copy. Returns a
     * coroutine; default delegates to `commit`.
     */
    virtual AsyncTask<ptr<buffer>> commit_ext(const ext_op_params& params) {
        ASYNC_RETURN(ASYNC_AWAIT(commit(params.log_idx, *params.data)));
    }

    /**
     * Chain-aware variant of `commit_ext`. Delivers the log entry's payload as a list of buffers (size 1 for
     * legacy single-buffer entries; size > 1 for multi-part payloads constructed via the log_entry chain
     * ctor). State machines that want to consume the chain directly (e.g., to forward an externally-owned
     * bulk-data part to storage without coalescing) should override this method. Default impl coalesces and
     * delegates to commit_ext.
     */
    virtual AsyncTask<ptr<buffer>>
    commit_ext_chained(ulong log_idx, log_entry_chain const& bufs) {
        if (bufs.empty()) { ASYNC_RETURN(nullptr); }
        ptr<buffer> coalesced;
        if (bufs.size() == 1) {
            coalesced = bufs[0];
        } else {
            size_t total = 0;
            for (auto& b : bufs) { if (b) { total += b->size(); } }
            coalesced = buffer::alloc(total);
            for (auto& b : bufs) {
                if (b) { b->pos(0); coalesced->put(*b); }
            }
        }
        if (coalesced) { coalesced->pos(0); }
        ext_op_params p(log_idx, coalesced);
        ASYNC_RETURN(ASYNC_AWAIT(commit_ext(p)));
    }

    /**
     * (Optional)
     * Handler on the commit of a configuration change. Coroutine — awaited by commit_loop; implementations may
     * do IO (e.g. persist derived config state) or resolve immediately with `co_return`.
     *
     * @param log_idx Raft log number of the configuration change.
     * @param new_conf New cluster configuration.
     */
    virtual AsyncTask<void> commit_config(const ulong log_idx, ptr<cluster_config>& new_conf) {
        ASYNC_RETURN_VOID;
    }

    /**
     * Pre-commit the given Raft log.
     *
     * Pre-commit is called after appending Raft log, before getting acks from quorum nodes. Users can ignore this
     * function if not needed. Stays synchronous: it runs on the same thread that drives handle_append_entries (now
     * AsyncTask<>) or handle_cli_req (sync); user implementations must be fast and non-blocking.
     *
     * Same as `commit()`, memory buffer is owned by caller.
     *
     * @param log_idx Raft log number to commit.
     * @param data Payload of the Raft log.
     * @return Result value of state machine.
     */
    virtual AsyncTask<ptr<buffer>> pre_commit(const ulong log_idx,
                                              buffer& data) {
        ASYNC_RETURN(nullptr);
    }

    /**
     * (Optional)
     * Extended version of `pre_commit`, for users that want to keep the data without any extra memory copy.
     */
    virtual AsyncTask<ptr<buffer>> pre_commit_ext(const ext_op_params& params) {
        ASYNC_RETURN(ASYNC_AWAIT(pre_commit(params.log_idx, *params.data)));
    }

    /**
     * Rollback the state machine to given Raft log number.
     *
     * It will be called for uncommitted Raft logs only,
     * so that users can ignore this function if they don't
     * do anything on pre-commit.
     *
     * Same as `commit()`, memory buffer is owned by caller.
     *
     * @param log_idx Raft log number to commit.
     * @param data Payload of the Raft log.
     */
    virtual AsyncTask<void> rollback(const ulong log_idx,
                                     buffer& data) {
        ASYNC_RETURN_VOID;
    }

    /**
     * (Optional)
     * Handler on the rollback of a configuration change.
     * The configuration can be either committed or uncommitted one,
     * and that can be checked by the given `log_idx`, comparing it with
     * the current `cluster_config`'s log index.
     *
     * @param log_idx Raft log number of the configuration change.
     * @param conf The cluster configuration to be rolled back.
     */
    virtual AsyncTask<void> rollback_config(const ulong log_idx, ptr<cluster_config>& conf) {
        ASYNC_RETURN_VOID;
    }

    /**
     * (Optional)
     * Extended version of `rollback`, for users want to keep
     * the data without any extra memory copy.
     */
    virtual AsyncTask<void> rollback_ext(const ext_op_params& params) {
        ASYNC_AWAIT(rollback(params.log_idx, *params.data));
        ASYNC_RETURN_VOID;
    }

    /**
     * (Optional)
     * Return a hint about the preferred size (in number of bytes)
     * of the next batch of logs to be sent from the leader.
     *
     * Only applicable on followers.
     *
     * @return The preferred size of the next log batch.
     *         `0` indicates no preferred size (any size is good).
     *         `positive value` indicates at least one log can be sent,
     *         (the size of that log may be bigger than this hint size).
     *         `negative value` indicates no log should be sent since this
     *         follower is busy handling pending logs.
     */
    virtual int64 get_next_batch_size_hint_in_bytes() { return 0; }

    /**
     * (Deprecated)
     * Save the given snapshot chunk to local snapshot.
     * This API is for snapshot receiver (i.e., follower).
     *
     * Since snapshot itself may be quite big, save_snapshot_data()
     * will be invoked multiple times for the same snapshot `s`. This
     * function should decode the {offset, data} and re-construct the
     * snapshot. After all savings are done, apply_snapshot() will be
     * called at the end.
     *
     * Same as `commit()`, memory buffer is owned by caller.
     *
     * @param s Snapshot instance to save.
     * @param offset Byte offset of given chunk.
     * @param data Payload of given chunk.
     */
    virtual AsyncTask<void> save_snapshot_data(const ptr<snapshot>& s,
                                               const ulong offset,
                                               const ptr<buffer>& data) {
        ASYNC_RETURN_VOID;
    }

    /**
     * Save the given snapshot object to local snapshot.
     * This API is for snapshot receiver (i.e., follower).
     *
     * This is an optional API for users who want to use logical
     * snapshot. Instead of splitting a snapshot into multiple
     * physical chunks, this API uses logical objects corresponding
     * to a unique object ID. Users are responsible for defining
     * what object is: it can be a key-value pair, a set of
     * key-value pairs, or whatever.
     *
     * Same as `commit()`, memory buffer is owned by caller.
     *
     * @param s Snapshot instance to save.
     * @param obj_id[in,out]
     *     Object ID.
     *     As a result of this API call, the next object ID
     *     that reciever wants to get should be set to
     *     this parameter.
     * @param data Payload of given object.
     * @param is_first_obj `true` if this is the first object.
     * @param is_last_obj `true` if this is the last object.
     */
    virtual AsyncTask<void> save_logical_snp_obj(const ptr<snapshot>& s,
                                                          ulong& obj_id,
                                                          const ptr<buffer>& data,
                                                          bool is_first_obj,
                                                          bool is_last_obj) {
        ASYNC_RETURN_VOID;
    }

    /**
     * Apply received snapshot to state machine.
     *
     * @param s Snapshot instance to apply.
     * @returm `true` on success.
     */
    virtual AsyncTask<bool> apply_snapshot(const ptr<snapshot>& s) = 0;

    /**
     * (Deprecated)
     * Read the given snapshot chunk.
     * This API is for snapshot sender (i.e., leader).
     *
     * @param s Snapshot instance to read.
     * @param offset Byte offset of given chunk.
     * @param[out] data Buffer where the read chunk will be stored.
     * @return Amount of bytes read.
     *         0 if failed.
     */
    virtual AsyncTask<int> read_snapshot_data(const ptr<snapshot>& s,
                                              const ulong offset,
                                              buffer& data) {
        ASYNC_RETURN(0);
    }

    /**
     * Read the given snapshot object.
     * This API is for snapshot sender (i.e., leader).
     *
     * Same as above, this is an optional API for users who want to
     * use logical snapshot.
     *
     * @param s Snapshot instance to read.
     * @param[in,out] user_snp_ctx
     *     User-defined instance that needs to be passed through
     *     the entire snapshot read. It can be a pointer to
     *     state machine specific iterators, or whatever.
     *     On the first `read_logical_snp_obj` call, it will be
     *     set to `null`, and this API may return a new pointer if necessary.
     *     Returned pointer will be passed to next `read_logical_snp_obj`
     *     call.
     * @param obj_id Object ID to read.
     * @param[out] data Buffer where the read object will be stored.
     * @param[out] is_last_obj Set `true` if this is the last object.
     * @return Negative number if failed.
     */
    virtual AsyncTask<int> read_logical_snp_obj(const ptr<snapshot>& s,
                                                         void*& user_snp_ctx,
                                                         ulong obj_id,
                                                         ptr<buffer>& data_out,
                                                         bool& is_last_obj) {
        data_out = buffer::alloc(4); // A dummy buffer.
        is_last_obj = true;
        ASYNC_RETURN(0);
    }

    /**
     * Free user-defined instance that is allocated by
     * `read_logical_snp_obj`.
     * This is an optional API for users who want to use logical snapshot.
     *
     * @param user_snp_ctx User-defined instance to free.
     */
    virtual void free_user_snp_ctx(void*& user_snp_ctx) {}

    /**
     * Get the latest snapshot instance.
     *
     * This API will be invoked at the initialization of Raft server,
     * so that the last last snapshot should be durable for server restart,
     * if you want to avoid unnecessary catch-up.
     *
     * @return Pointer to the latest snapshot.
     */
    virtual ptr<snapshot> last_snapshot() = 0;

    /**
     * Get the last committed Raft log number.
     *
     * This API will be invoked at the initialization of Raft server
     * to identify what the last committed point is, so that the last
     * committed index number should be durable for server restart,
     * if you want to avoid unnecessary catch-up.
     *
     * @return Last committed Raft log number.
     */
    virtual ulong last_commit_index() = 0;

    /**
     * Create a snapshot corresponding to the given info. Coroutine — resolves to `true` on success.
     *
     * @param s Snapshot info to create.
     */
    /**
     * @param when_done Callback function that will be called after snapshot creation is done.  Coro callers wrap
     * this callback in a Baton and co_await the Baton — sync callers use it directly.
     */
    virtual void create_snapshot(const ptr<snapshot>& s,
                                 async_result<bool>::handler_type& when_done) = 0;

    /**
     * Decide to create snapshot or not.
     * Once the pre-defined condition is satisfied, Raft core will invoke
     * this function to ask if it needs to create a new snapshot.
     * If user-defined state machine does not want to create snapshot
     * at this time, this function will return `false`.
     *
     * @return `true` if wants to create snapshot.
     *         `false` if does not want to create snapshot.
     */
    virtual bool chk_create_snapshot() { return true; }

    /**
     * Decide to transfer leadership.
     * Once the other conditions are met, Raft core will invoke
     * this function to ask if it is allowed to transfer the
     * leadership to other member.
     *
     * @return `true` if wants to transfer leadership.
     *         `false` if not.
     */
    virtual bool allow_leadership_transfer() { return true; }

    /**
     * Parameters for `adjust_commit_index` API.
     */
    struct adjust_commit_index_params {
        adjust_commit_index_params()
            : current_commit_index_(0)
            , expected_commit_index_(0)
            {}

        /**
         * The current committed index.
         */
        uint64_t current_commit_index_;

        /**
         * The new target commit index determined by Raft.
         */
        uint64_t expected_commit_index_;

        /**
         * A map of <peer ID, peer's log index>, including the
         * leader and learners.
         */
        std::unordered_map<int, uint64_t> peer_index_map_;
    };

    /**
     * This function will be called when Raft succeeds in replicating logs
     * to an arbitrary follower and attempts to commit logs. Users can manually
     * adjust the commit index. The adjusted commit index should be equal to
     * or greater than the given `current_commit_index`. Otherwise, no log
     * will be committed.
     *
     * @param params Parameters.
     * @return Adjusted commit index.
     */
    virtual uint64_t adjust_commit_index(const adjust_commit_index_params& params) {
        return params.expected_commit_index_;
    }
};

}

#endif //_STATE_MACHINE_HXX_
