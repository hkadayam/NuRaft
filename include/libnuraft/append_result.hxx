/************************************************************************
Modifications Copyright 2017-2019 eBay Inc.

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

#ifndef _APPEND_RESULT_HXX_
#define _APPEND_RESULT_HXX_

#include "async.hxx"
#include "buffer.hxx"
#include "ptr.hxx"

#include <exception>

namespace nuraft {

/**
 * Outcome of the coroutine `raft_server::append_entries` / `append_entries_async` proposer entries.
 *
 *   accepted   — leader accepted the proposal (log appended, replication started). For `append_entries_async`
 *                this is the only meaningful flag; for `append_entries` it is true on entry into the commit wait.
 *   committed  — proposal reached majority commit AND state_machine commit_ext returned. Always false from
 *                `append_entries_async`.
 *   value      — bytes returned by state_machine commit_ext (only on the commit-wait variant).
 *   code       — final cmd_result_code (NOT_LEADER, TERM_MISMATCH, OK, etc.).
 *   err        — exception propagated from commit_ext (only on the commit-wait variant), or null.
 */
struct append_result {
    bool accepted{false};
    bool committed{false};
    ptr<buffer> value;
    cmd_result_code code{cmd_result_code::FAILED};
    ptr<std::exception> err;
};

/**
 * Build a rejection result with the given code.  Used by the proposer wrappers when the leader-side accept gate
 * (cmd_result::get_accepted()) trips, before any replication starts.
 */
inline append_result rejected_append_result(
        cmd_result_code code = cmd_result_code::FAILED) {
    append_result r;
    r.accepted = false;
    r.committed = false;
    r.code = code;
    return r;
}

}

#endif //_APPEND_RESULT_HXX_