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

#ifndef _DURABILITY_SIGNAL_HXX_
#define _DURABILITY_SIGNAL_HXX_

#include "basic_types.hxx"

#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

namespace nuraft {

/**
 * Multi-waiter durability signal: multiple in-flight `handle_append_entries` coroutines can each await a different
 * target LSN, and a single `advance(N)` call wakes every waiter whose target is <= N. Replaces the single-waiter
 * EventAwaiter used today for `ea_follower_log_append_`.
 *
 * Threading: `advance()` is callable from any thread (typically the log_store flush completion callback).
 * `wait_until()` is co_await'd from a coroutine running on the application's executor.
 *
 * Ordering / monotonicity: `last_durable_` is expected to advance monotonically. Calls to `advance()` with a value
 * less than the current `last_durable_` are ignored.
 */
class durability_signal {
public:
    durability_signal() = default;
    durability_signal(const durability_signal&) = delete;
    durability_signal& operator=(const durability_signal&) = delete;

    /**
     * Suspend until `last_durable_ >= target_lsn`. Fast path returns without suspending if already durable.
     */
    folly::coro::Task<void> wait_until(ulong target_lsn);

    /**
     * Advance the durable LSN and wake every waiter whose target is <= new_durable_lsn. A call with a value not
     * greater than the current `last_durable_` is a no-op.
     */
    void advance(ulong new_durable_lsn);

    /**
     * For tests: current durable LSN.
     */
    ulong durable_lsn() const { return last_durable_.load(std::memory_order_acquire); }

    /**
     * For tests: number of registered (not-yet-woken) waiters.
     */
    size_t pending_waiters() const;

private:
    struct waiter {
        ulong target;
        folly::coro::Baton baton;
    };

    mutable std::mutex mtx_;
    std::vector<std::shared_ptr<waiter>> waiters_;
    std::atomic<ulong> last_durable_{0};
};

}

#endif //_DURABILITY_SIGNAL_HXX_
