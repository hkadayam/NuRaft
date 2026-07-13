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

#include "libnuraft/async_compat.hxx"

// Shared executor for NuRaft test fixtures.  Async build (NURAFT_CORO_MODE): one leaked folly CPUThreadPoolExecutor
// that raft_server's init_options.main_executor_ is set to.  Sync build: main_executor_ is unused so we hand back
// an empty ExecutorHandle (opaque stub, always truthy).
inline nuraft::ExecutorHandle test_main_executor() {
#ifdef NURAFT_CORO_MODE
    static folly::CPUThreadPoolExecutor* pool =
        new folly::CPUThreadPoolExecutor(4);
    return folly::Executor::KeepAlive<>(pool);
#else
    return nuraft::ExecutorHandle{};
#endif
}
