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

#include "durability_signal.hxx"

#include "test_common.h"

#ifdef NURAFT_CORO_MODE

#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include <atomic>
#include <thread>

using namespace nuraft;

namespace durability_signal_test {

// Drive a single Task<void> to completion on a folly executor; blocks the caller until the coroutine finishes.
template <typename Task>
void run_blocking(folly::Executor::KeepAlive<> exec, Task&& t) {
    folly::coro::blockingWait(std::move(t).scheduleOn(exec));
}

AsyncTask<int> fast_path_already_durable_test() {
    durability_signal sig;
    sig.advance(100);

    folly::CPUThreadPoolExecutor exec(2);
    auto t0 = std::chrono::steady_clock::now();
    run_blocking(folly::Executor::KeepAlive<>(&exec), sig.wait_until(50));
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0).count();

    // Fast-path return should be effectively instant; allow generous slack for scheduling jitter.
    CHK_SM(elapsed_ms, 100);
    CHK_EQ(0u, sig.pending_waiters());

    // CPUThreadPoolExecutor's destructor joins; calling exec.join() explicitly hangs in folly 2024.08.
    ASYNC_RETURN(0);
}

AsyncTask<int> single_waiter_wakes_on_advance_test() {
    durability_signal sig;
    folly::CPUThreadPoolExecutor exec(2);

    std::atomic<bool> woke{false};
    auto fut = folly::coro::co_invoke(
        [&]() -> folly::coro::Task<void> {
            co_await sig.wait_until(42);
            woke.store(true);
        }
    ).scheduleOn(folly::Executor::KeepAlive<>(&exec)).start();

    // Spin briefly until the waiter is registered, then advance.
    for (int i = 0; i < 100 && sig.pending_waiters() == 0; ++i) {
        TestSuite::sleep_ms(1);
    }
    CHK_EQ(1u, sig.pending_waiters());
    CHK_FALSE(woke.load());

    sig.advance(42);

    std::move(fut).get();
    CHK_TRUE(woke.load());
    CHK_EQ(0u, sig.pending_waiters());

    // CPUThreadPoolExecutor's destructor joins; calling exec.join() explicitly hangs in folly 2024.08.
    ASYNC_RETURN(0);
}

AsyncTask<int> multi_waiter_partial_wake_test() {
    durability_signal sig;
    folly::CPUThreadPoolExecutor exec(4);
    folly::Executor::KeepAlive<> ka(&exec);

    std::atomic<int> woke_at_10{0}, woke_at_20{0}, woke_at_30{0};

    auto launch = [&](ulong target, std::atomic<int>& counter) {
        return folly::coro::co_invoke(
            [&sig, &counter, target]() -> folly::coro::Task<void> {
                co_await sig.wait_until(target);
                counter.fetch_add(1);
            }
        ).scheduleOn(ka).start();
    };

    auto f10a = launch(10, woke_at_10);
    auto f10b = launch(10, woke_at_10);
    auto f20  = launch(20, woke_at_20);
    auto f30  = launch(30, woke_at_30);

    for (int i = 0; i < 200 && sig.pending_waiters() < 4; ++i) {
        TestSuite::sleep_ms(1);
    }
    CHK_EQ(4u, sig.pending_waiters());

    sig.advance(20);

    // Three waiters (two at 10, one at 20) should wake; the LSN=30 waiter must not.
    std::move(f10a).get();
    std::move(f10b).get();
    std::move(f20).get();
    CHK_EQ(2, woke_at_10.load());
    CHK_EQ(1, woke_at_20.load());
    CHK_EQ(0, woke_at_30.load());
    CHK_EQ(1u, sig.pending_waiters());

    sig.advance(30);
    std::move(f30).get();
    CHK_EQ(1, woke_at_30.load());
    CHK_EQ(0u, sig.pending_waiters());

    // CPUThreadPoolExecutor's destructor joins; calling exec.join() explicitly currently hangs.
    ASYNC_RETURN(0);
}

AsyncTask<int> monotonic_advance_ignores_stale_test() {
    durability_signal sig;
    sig.advance(50);
    CHK_EQ(50u, sig.durable_lsn());

    sig.advance(30);   // stale; should be ignored
    CHK_EQ(50u, sig.durable_lsn());

    sig.advance(50);   // duplicate; no-op
    CHK_EQ(50u, sig.durable_lsn());

    sig.advance(75);
    CHK_EQ(75u, sig.durable_lsn());
    ASYNC_RETURN(0);
}

AsyncTask<int> race_advance_and_wait_test() {
    // Hammer wait_until and advance from multiple threads to exercise the post/self-remove interleavings.
    durability_signal sig;
    folly::CPUThreadPoolExecutor exec(4);
    folly::Executor::KeepAlive<> ka(&exec);

    constexpr int N = 200;
    std::atomic<int> woke{0};
    std::vector<folly::SemiFuture<folly::Unit>> futs;
    futs.reserve(N);
    for (int i = 1; i <= N; ++i) {
        futs.push_back(
            folly::coro::co_invoke(
                [&, target = static_cast<ulong>(i)]() -> folly::coro::Task<void> {
                    co_await sig.wait_until(target);
                    woke.fetch_add(1);
                }
            ).scheduleOn(ka).start()
        );
    }

    // Advance in a few steps from another thread.
    std::thread advancer([&]() {
        for (ulong v = 1; v <= N; v += 7) {
            sig.advance(v);
            std::this_thread::yield();
        }
        sig.advance(N);   // ensure everyone wakes
    });
    advancer.join();

    for (auto& f : futs) {
        std::move(f).get();
    }
    CHK_EQ(N, woke.load());
    CHK_EQ(0u, sig.pending_waiters());

    // CPUThreadPoolExecutor's destructor joins; calling exec.join() explicitly hangs in folly 2024.08.
    ASYNC_RETURN(0);
}

}

using namespace durability_signal_test;

int main(int argc, char** argv) {
    TestSuite ts(argc, argv);

    ts.options.printTestMessage = false;

    ts.doTest( "fast-path already-durable", fast_path_already_durable_test );
    ts.doTest( "single waiter wakes on advance", single_waiter_wakes_on_advance_test );
    ts.doTest( "multi waiter partial wake", multi_waiter_partial_wake_test );
    ts.doTest( "monotonic advance ignores stale", monotonic_advance_ignores_stale_test );
    ts.doTest( "race advance and wait", race_advance_and_wait_test );

    return 0;
}

#else // NURAFT_CORO_MODE

// durability_signal is a coroutine-only primitive; this test suite has no meaning in sync builds.
int main(int, char**) { return 0; }

#endif
