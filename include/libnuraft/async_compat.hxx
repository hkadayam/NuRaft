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
// Under `NURAFT_ASYNC_MODE`, these expand to folly coroutine primitives (folly::coro::Task, folly::coro::Baton)
// and libnuraft compiles as a coroutine library.  Without the define, everything collapses to plain synchronous
// forms and Baton wraps nuraft's own EventAwaiter — libnuraft compiles as a classic sync library with no folly
// dependency, source-compatible with pre-coro consumers.

#ifdef NURAFT_ASYNC_MODE

#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>

namespace nuraft {

template < typename T >
using AsyncTask = folly::coro::Task< T >;

class Baton {
public:
    AsyncTask< void > wait() { co_await inner_; }
    void post() { inner_.post(); }
    void reset() { inner_.reset(); }

private:
    folly::coro::Baton inner_;
};

} // namespace nuraft

#define ASYNC_AWAIT(expr)  co_await (expr)
#define ASYNC_RETURN(expr) co_return (expr)
#define ASYNC_RETURN_VOID  co_return

#else // sync mode

#include "event_awaiter.hxx"

namespace nuraft {

template < typename T >
using AsyncTask = T;

class Baton {
public:
    void wait() { inner_.wait(); }
    void post() { inner_.invoke(); }
    void reset() { inner_.reset(); }

private:
    EventAwaiter inner_;
};

} // namespace nuraft

#define ASYNC_AWAIT(expr)  (expr)
#define ASYNC_RETURN(expr) return (expr)
#define ASYNC_RETURN_VOID  return

#endif
