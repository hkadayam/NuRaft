/************************************************************************
Modifications Copyright 2017-2019 eBay Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    https://www.apache.org/licenses/LICENSE-2.0
**************************************************************************/

#pragma once

// Async / sync build-mode compat layer.
//
// Every nuraft signature that may perform IO is written against `AsyncTask<T>`, and every call site that consumes such a
// value uses `ASYNC_AWAIT(...)`.  Function bodies use `ASYNC_RETURN(x)` / `ASYNC_RETURN_VOID` in place of the raw
// coroutine keywords.  Waiting on a signal handle uses `Baton` — a nuraft-owned wrapper that adapts the underlying
// primitive to a common `.wait()` / `.post()` / `.reset()` shape.
//
// Under `NURAFT_CORO_MODE`, these expand to folly coroutine primitives (folly::coro::Task, folly::coro::Baton)
// and libnuraft compiles as a coroutine library.  Without the define, everything collapses to plain synchronous
// forms and Baton wraps nuraft's own EventAwaiter — libnuraft compiles as a classic sync library with no folly
// dependency, source-compatible with pre-coro consumers.

#ifdef NURAFT_CORO_MODE

#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Invoke.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Timeout.h>
#include <folly/coro/Mutex.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <folly/futures/Future.h>
#include <folly/small_vector.h>

#include <atomic>
#include <chrono>
#include <optional>
#include <thread>

namespace nuraft {

template < typename T >
using AsyncTask = folly::coro::Task< T >;

class Baton {
public:
    AsyncTask< void > wait() { co_await inner_; }
    // Wait up to `ms`, or until posted, whichever comes first.  Swallows the FutureTimeout — callers don't need
    // to distinguish "posted" vs "timed out"; both just mean "resume the loop and re-check state".
    AsyncTask< void > wait_for(std::chrono::milliseconds ms) {
        try {
            co_await folly::coro::timeout(wait(), ms);
        } catch (folly::FutureTimeout const&) {
        } catch (folly::FutureNoTimekeeper const&) {
            // Timekeeper singleton gone (process-exit static destruction). Same handling as a timeout: return so
            // the caller re-checks its stop flag and unwinds its loop.
        }
    }
    void post() { inner_.post(); }
    void reset() { inner_.reset(); }

private:
    folly::coro::Baton inner_;
};

// Opaque handle to an executor.  Async: folly::Executor::KeepAlive<> — an RAII grip on a folly executor, passed
// into ASYNC_INVOKE / ASYNC_SPAWN as the exec argument, and boolean-testable for "was the embedder-supplied
// executor actually set?".  Sync mode: an opaque struct — the value is never dereferenced (ASYNC_INVOKE /
// ASYNC_SPAWN ignore the exec arg in sync), and it's always truthy so the "did embedder set it?" check passes.
using ExecutorHandle = folly::Executor::KeepAlive<>;

// Small-vector alias with N inline slots.  Async: folly::small_vector (folly is already required).  Falls
// through to the sync-mode variant when NURAFT_CORO_MODE is off — see below.
template < typename T, size_t N >
using SmallVec = folly::small_vector< T, N >;

// Owns a dedicated single-thread executor that hosts one long-running worker coroutine (async mode) or holds
// nothing (sync mode — the worker uses a raw std::thread via ASYNC_SPAWN).  `get()` returns the folly::Executor*
// to feed ASYNC_SPAWN in async mode, and nullptr in sync mode (ASYNC_SPAWN ignores the exec arg there).
// `join()` drains the executor on shutdown; no-op in sync mode.
class DedicatedExecutor {
public:
    explicit DedicatedExecutor(std::string thread_name)
        : exec_(std::make_unique< folly::CPUThreadPoolExecutor >(
              1, std::make_shared< folly::NamedThreadFactory >(std::move(thread_name)))) {}
    DedicatedExecutor(DedicatedExecutor const&) = delete;
    DedicatedExecutor& operator=(DedicatedExecutor const&) = delete;

    folly::Executor* get() { return exec_.get(); }
    void join() { if (exec_) { exec_->join(); exec_.reset(); } }

private:
    std::unique_ptr< folly::CPUThreadPoolExecutor > exec_;
};

// Set the current thread's name.  Async mode no-op — the dedicated executor's NamedThreadFactory already named
// the worker thread at spawn time.  Sync mode uses pthread_setname_np on the current std::thread.
inline void set_current_thread_name(char const*) { /* no-op; NamedThreadFactory handles it */ }

// Joinable handle for a long-running background worker.  In async mode wraps the SemiFuture returned by
// scheduleOn(...).start(); in sync mode wraps a std::thread.  `.join()` blocks until the worker exits.
class JoinHandle {
public:
    JoinHandle() : future_(folly::SemiFuture< folly::Unit >::makeEmpty()) {}
    explicit JoinHandle(folly::SemiFuture< folly::Unit > f) : future_(std::move(f)) {}
    JoinHandle(JoinHandle&&) = default;
    JoinHandle& operator=(JoinHandle&&) = default;
    JoinHandle(JoinHandle const&) = delete;
    JoinHandle& operator=(JoinHandle const&) = delete;

    // Awaits the worker's exit by suspending the awaiting coroutine (no thread block), so it is safe when the
    // awaiter shares an executor with the worker. The worker's stop signal must be posted before awaiting.
    AsyncTask< void > join() {
        if (future_.valid()) { co_await std::move(future_); }
    }
    bool joinable() const { return future_.valid(); }

private:
    folly::SemiFuture< folly::Unit > future_;
};

// Coroutine-safe recursive mutex.  Wraps folly::coro::Mutex and tracks owner-thread + depth so a nested acquire
// on the same thread's coroutine chain is a cheap atomic-compare + increment (no suspension).  Assumes
// executor stickiness — a coroutine holding the lock resumes on the same thread it suspended from.  Explicit
// hops off-executor while holding the lock are unsupported (will assert in debug builds).
class RecursiveCoroMutex {
public:
    class Guard {
    public:
        explicit Guard(RecursiveCoroMutex& m) : m_(&m), locked_(true) {}
        Guard(Guard&& o) noexcept : m_(o.m_), locked_(o.locked_) { o.m_ = nullptr; o.locked_ = false; }
        Guard(Guard const&) = delete;
        Guard& operator=(Guard const&) = delete;
        Guard& operator=(Guard&&) = delete;
        ~Guard() { if (m_ && locked_) { m_->unlock(); } }

        // For nuraft's handle_snapshot_sync_req pattern: temporarily release the lock, do work, re-acquire.
        void unlock() { if (m_ && locked_) { m_->unlock(); locked_ = false; } }
        AsyncTask< void > co_lock() {
            if (m_ && !locked_) {
                co_await m_->co_lock_internal();
                locked_ = true;
            }
        }
    private:
        RecursiveCoroMutex* m_;
        bool locked_;
    };

    AsyncTask< Guard > co_scoped_lock() {
        co_await co_lock_internal();
        co_return Guard{*this};
    }

    // Public unlock — used by Guard's dtor and unlock().  Called only from the owner thread.
    void unlock() {
        if (--depth_ == 0) {
            owner_.store(std::thread::id{}, std::memory_order_release);
            inner_.unlock();
        }
    }

private:
    AsyncTask< void > co_lock_internal() {
        auto me = std::this_thread::get_id();
        if (owner_.load(std::memory_order_acquire) == me) {
            ++depth_;
            co_return;
        }
        co_await inner_.co_lock();
        owner_.store(me, std::memory_order_release);
        depth_ = 1;
    }

    folly::coro::Mutex inner_;
    std::atomic< std::thread::id > owner_{};
    size_t depth_{0};
};

} // namespace nuraft

#define ASYNC_AWAIT(expr)  (co_await (expr))
#define ASYNC_RETURN(expr) co_return (expr)
#define ASYNC_RETURN_VOID  co_return

// Take a sync fast-path `std::optional<T>` when populated, otherwise `co_await` the slow-path AsyncTask.
// Routed through a helper Task to avoid a GCC 11 ICE on statement-expressions with `co_await` inside a
// ternary (gimplify_var_or_parm_decl).  The lambda defers evaluation of `await_expr` — it only runs when the
// fast-path optional was empty, preserving the zero-cost hit path.
namespace nuraft { namespace detail {

template < typename T, typename AwaitFn >
folly::coro::Task< T > try_or_await(std::optional< T > opt, AwaitFn fn) {
    if (opt) { co_return std::move(*opt); }
    co_return co_await fn();
}

} } // namespace nuraft::detail

#define ASYNC_TRY_OR_AWAIT(try_expr, await_expr) \
    (co_await ::nuraft::detail::try_or_await((try_expr), [&]() { return (await_expr); }))

// Fire-and-forget: run `body_lambda` (returning AsyncTask<void>) on `exec`, discard the future.  Sync mode:
// invoke inline on the caller thread.  Variadic so preprocessor doesn't misparse commas inside lambda captures
// like `[this, self, req]`.
#define ASYNC_INVOKE(exec, ...) \
    folly::coro::co_invoke(__VA_ARGS__).scheduleOn(exec).start()

// Spawn a long-running worker and return a JoinHandle to await its exit.  Async: coroutine on `exec`.
// Sync: std::thread running the body lambda.  Variadic — see ASYNC_INVOKE above.
#define ASYNC_SPAWN(exec, ...) \
    ::nuraft::JoinHandle(folly::coro::co_invoke(__VA_ARGS__).scheduleOn(exec).start())

// Drive an AsyncTask<T> to completion from a non-coroutine (e.g., a googletest TEST body).  Async: blockingWait
// on the folly coroutine — do not call from a reactor thread.  Sync: identity, since AsyncTask<T> already
// resolves to T with no scheduling needed.
#define SYNC_BRIDGE(expr) folly::coro::blockingWait(expr)

namespace nuraft {

// Mode-agnostic sleep — must be co_awaited via ASYNC_AWAIT.  Async: folly::coro::sleep suspends the coroutine.
// Sync: std::this_thread::sleep_for blocks the calling thread.
template < typename Rep, typename Period >
inline AsyncTask< void > co_sleep_for(std::chrono::duration< Rep, Period > d) {
    co_await folly::coro::sleep(std::chrono::duration_cast< std::chrono::milliseconds >(d));
}

} // namespace nuraft

#else // sync mode

#include "event_awaiter.hxx"

#include <chrono>
#include <mutex>
#include <thread>
#include <vector>

#ifdef USE_BOOST_ASIO
#include <boost/container/small_vector.hpp>
#endif

#if defined(__linux__) || defined(__APPLE__)
#include <pthread.h>
#endif

namespace nuraft {

// Mode-agnostic sleep — see async-mode variant above for the coroutine version.  Sync mode blocks the caller.
template < typename Rep, typename Period >
inline void co_sleep_for(std::chrono::duration< Rep, Period > d) {
    std::this_thread::sleep_for(d);
}

template < typename T >
using AsyncTask = T;

// Small-vector alias.  Sync + boost-asio: boost::container::small_vector with N inline slots (already in the
// dep graph via boost).  Sync + standalone asio: std::vector<T> — API-compatible, no extra dep, loses the
// inline-storage optimization.  See the async-mode variant above.
#ifdef USE_BOOST_ASIO
template < typename T, size_t N >
using SmallVec = boost::container::small_vector< T, N >;
#else
template < typename T, size_t /*N*/ >
using SmallVec = std::vector< T >;
#endif

class Baton {
public:
    void wait() { inner_.wait(); }
    // Wait up to `ms`, or until posted, whichever comes first.  Matches the async-mode variant's signature.
    void wait_for(std::chrono::milliseconds ms) { inner_.wait_ms(static_cast<size_t>(ms.count())); }
    void post() { inner_.invoke(); }
    void reset() { inner_.reset(); }

private:
    EventAwaiter inner_;
};

class JoinHandle {
public:
    JoinHandle() = default;
    explicit JoinHandle(std::thread t) : thread_(std::move(t)) {}
    JoinHandle(JoinHandle&&) = default;
    JoinHandle& operator=(JoinHandle&&) = default;
    JoinHandle(JoinHandle const&) = delete;
    JoinHandle& operator=(JoinHandle const&) = delete;

    // Blocking thread join. AsyncTask<void> == void in sync mode, so ASYNC_AWAIT(fut.join()) reduces to this.
    AsyncTask< void > join() {
        if (thread_.joinable()) { thread_.join(); }
    }
    bool joinable() const { return thread_.joinable(); }

private:
    std::thread thread_;
};

// Sync-mode opaque handle — never dereferenced.  Always truthy so `if (!main_executor_)` guards pass.  See the
// async-mode variant for the full contract.
struct ExecutorHandle {
    explicit operator bool() const noexcept { return true; }
};

// Sync mode: the dedicated worker runs on a std::thread spawned by ASYNC_SPAWN.  The DedicatedExecutor here is
// a bookkeeping stub — it just remembers the worker name so the loop body can pass it to set_current_thread_name.
class DedicatedExecutor {
public:
    explicit DedicatedExecutor(std::string) {}
    DedicatedExecutor(DedicatedExecutor const&) = delete;
    DedicatedExecutor& operator=(DedicatedExecutor const&) = delete;

    void* get() { return nullptr; } // ASYNC_SPAWN ignores exec in sync mode.
    void join() {}
};

// Set the current thread's name.  Sync mode uses pthread_setname_np on the current std::thread; async mode's
// variant is a no-op (the NamedThreadFactory already named the executor's thread).
inline void set_current_thread_name(char const* name) {
#ifdef __linux__
    pthread_setname_np(pthread_self(), name);
#elif __APPLE__
    pthread_setname_np(name);
#else
    (void)name;
#endif
}

class RecursiveCoroMutex {
public:
    class Guard {
    public:
        explicit Guard(RecursiveCoroMutex& m) : m_(&m), locked_(true) {}
        Guard(Guard&& o) noexcept : m_(o.m_), locked_(o.locked_) { o.m_ = nullptr; o.locked_ = false; }
        Guard(Guard const&) = delete;
        Guard& operator=(Guard const&) = delete;
        Guard& operator=(Guard&&) = delete;
        ~Guard() { if (m_ && locked_) { m_->inner_.unlock(); } }

        void unlock() { if (m_ && locked_) { m_->inner_.unlock(); locked_ = false; } }
        void co_lock() { if (m_ && !locked_) { m_->inner_.lock(); locked_ = true; } }
    private:
        RecursiveCoroMutex* m_;
        bool locked_;
    };

    Guard co_scoped_lock() {
        inner_.lock();
        return Guard{*this};
    }

private:
    std::recursive_mutex inner_;
    friend class Guard;
};

} // namespace nuraft

#define ASYNC_AWAIT(expr)  (expr)
#define ASYNC_RETURN(expr) return (expr)
#define ASYNC_RETURN_VOID  return

#define ASYNC_TRY_OR_AWAIT(try_expr, await_expr) \
    ({ auto _opt = (try_expr); _opt ? std::move(*_opt) : ASYNC_AWAIT(await_expr); })

// Variadic so preprocessor doesn't misparse commas inside lambda captures like `[this, self, req]`.
#define ASYNC_INVOKE(exec, ...) ((void)(__VA_ARGS__)())

#define ASYNC_SPAWN(exec, ...) \
    ::nuraft::JoinHandle(std::thread(__VA_ARGS__))

// AsyncTask<T> is already T in sync mode — no bridging needed.
#define SYNC_BRIDGE(expr) (expr)

#endif
