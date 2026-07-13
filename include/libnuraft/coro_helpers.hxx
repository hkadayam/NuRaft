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

#ifndef _CORO_HELPERS_HXX_
#define _CORO_HELPERS_HXX_

// Coroutine-only helpers.  The whole file is elided in sync mode — every symbol here uses folly coroutine
// primitives directly and has no meaning without a coroutine runtime.
#ifdef NURAFT_CORO_MODE

#include <folly/Executor.h>
#include <folly/coro/Task.h>

#include <type_traits>
#include <utility>

namespace nuraft {

/**
 * Run a synchronous callable on the given sidecar executor and resume on the caller's executor. Used to hop sync
 * state_machine methods (commit_config, apply_snapshot, rollback_ext) off the hot reactor pool. `sync_exec` is
 * typically a small folly::CPUThreadPoolExecutor (1-2 threads) injected via raft_server::init_options::sync_executor_.
 *
 * Usage:
 *   co_await co_run_sync(sync_executor_, [&]() {
 *       state_machine_->commit_config(idx, new_conf);
 *   });
 *
 * Returns a Task<R> where R is the callable's invoke result. The Task captures the caller's executor at the first
 * resumption point, switches to sync_exec, invokes fn, then switches back. fn must NOT capture coroutine-locals by
 * dangling reference (the surrounding coroutine frame is suspended on a different thread during fn execution).
 */
template <typename Fn>
folly::coro::Task<std::invoke_result_t<Fn>>
co_run_sync(folly::Executor::KeepAlive<> sync_exec, Fn fn) {
    auto caller_exec = co_await folly::coro::co_current_executor;
    if constexpr (std::is_void_v<std::invoke_result_t<Fn>>) {
        co_await folly::coro::co_reschedule_on_current_executor.via(sync_exec);
        std::move(fn)();
        co_await folly::coro::co_reschedule_on_current_executor.via(caller_exec);
        co_return;
    } else {
        co_await folly::coro::co_reschedule_on_current_executor.via(sync_exec);
        auto result = std::move(fn)();
        co_await folly::coro::co_reschedule_on_current_executor.via(caller_exec);
        co_return result;
    }
}

}

#endif // NURAFT_CORO_MODE

#endif //_CORO_HELPERS_HXX_
