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

namespace nuraft {

AsyncTask<void> durability_signal::wait_until(ulong target_lsn) {
    // Fast path: durability already past target, no suspension.
    if (last_durable_.load(std::memory_order_acquire) >= target_lsn) {
        ASYNC_RETURN_VOID;
    }

    auto w = std::make_shared<waiter>();
    w->target = target_lsn;

    {
        std::lock_guard<std::mutex> lk(mtx_);
        // Re-check inside the lock: advance() under mtx_ would have already posted any matching baton, but we'd
        // miss the post if we registered after that traversal. Re-checking last_durable_ after taking the lock
        // closes the gap: any advance() that observed our waiter would have already finished its post; any
        // advance() that ran before we acquired the lock has updated last_durable_ to a value we now see.
        if (last_durable_.load(std::memory_order_acquire) >= target_lsn) {
            ASYNC_RETURN_VOID;
        }
        waiters_.push_back(w);
    }

    ASYNC_AWAIT(w->baton.wait());

    // Remove our waiter from the list. We hold a shared_ptr, so the slot is just a stale entry until removed.
    {
        std::lock_guard<std::mutex> lk(mtx_);
        for (auto it = waiters_.begin(); it != waiters_.end(); ++it) {
            if (it->get() == w.get()) {
                waiters_.erase(it);
                break;
            }
        }
    }
    ASYNC_RETURN_VOID;
}

void durability_signal::advance(ulong new_durable_lsn) {
    // Monotonic guard: ignore stale or duplicate advances.
    ulong prev = last_durable_.load(std::memory_order_acquire);
    while (prev < new_durable_lsn) {
        if (last_durable_.compare_exchange_weak(prev, new_durable_lsn,
                                                std::memory_order_acq_rel)) {
            break;
        }
    }
    if (last_durable_.load(std::memory_order_acquire) < new_durable_lsn) {
        // Lost CAS race to another advance() that already advanced past us; that thread will post the batons.
        return;
    }

    // Post batons for every waiter whose target is now satisfied. Collect under the lock (waiters_ mutation must be
    // serialized) then post outside it — posting inside could deadlock if a baton resumes its waiter inline on this
    // thread (the resumed coroutine would try to grab the same mutex for self-removal).
    std::vector<std::shared_ptr<waiter>> to_wake;
    {
        std::lock_guard<std::mutex> lk(mtx_);
        to_wake.reserve(waiters_.size());
        for (const auto& w : waiters_) {
            if (w->target <= new_durable_lsn) {
                to_wake.push_back(w);
            }
        }
    }
    for (auto& w : to_wake) {
        w->baton.post();
    }
}

size_t durability_signal::pending_waiters() const {
    std::lock_guard<std::mutex> lk(mtx_);
    return waiters_.size();
}

}
