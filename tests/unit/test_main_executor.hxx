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

#pragma once

#include <atomic>
#include <future>
#include <thread>

#include "libnuraft/async_compat.hxx"

// Shared executor for NuRaft test fixtures.  Async build (NURAFT_CORO_MODE): a single CPUThreadPoolExecutor
// that raft_server's init_options.main_executor_ is set to; joined at process exit via atexit so its threads
// stop BEFORE folly's SingletonThreadLocal callbacks are destroyed (leaking it would leave the executor's
// threads to exit during process teardown, where their TLS cleanup would call into an already-destroyed folly
// singleton and SIGSEGV).  Sync build: main_executor_ is unused so we hand back an empty ExecutorHandle
// (opaque stub, always truthy).
inline nuraft::ExecutorHandle test_main_executor() {
#ifdef NURAFT_CORO_MODE
    struct ExecutorHolder {
        std::unique_ptr< folly::CPUThreadPoolExecutor > pool;
        ExecutorHolder() : pool(std::make_unique< folly::CPUThreadPoolExecutor >(4)) {
            // Pre-warm all worker threads on the main thread.  folly grows the pool lazily and its internal TLS
            // thread-registry vector is not safely serialized against concurrent thread starts; forcing every
            // worker to spin up here (via one no-op add per slot, main thread blocks on the promises) makes
            // the registration serial and avoids the vector-realloc race that later corrupts ThreadLocal deleters.
            constexpr int kThreads = 4;
            std::promise< void > ready[kThreads];
            std::atomic< int > pending{kThreads};
            std::atomic< int > left_to_release{kThreads};
            for (int i = 0; i < kThreads; ++i) {
                pool->add([&, i]() {
                    ready[i].set_value();
                    // Hold this worker until all siblings have started, so folly hands each task to a different
                    // thread and every worker registers its TLS entry before returning.
                    pending.fetch_sub(1, std::memory_order_acq_rel);
                    while (pending.load(std::memory_order_acquire) > 0) {
                        std::this_thread::yield();
                    }
                    left_to_release.fetch_sub(1, std::memory_order_acq_rel);
                });
            }
            for (auto& r : ready) {
                r.get_future().wait();
            }
            while (left_to_release.load(std::memory_order_acquire) > 0) {
                std::this_thread::yield();
            }
        }
        ~ExecutorHolder() { if (pool) pool->join(); }
    };
    static ExecutorHolder holder;
    return folly::Executor::KeepAlive<>(holder.pool.get());
#else
    return nuraft::ExecutorHandle{};
#endif
}
