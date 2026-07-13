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

#ifndef _RPC_CLI_HXX_
#define _RPC_CLI_HXX_

#include "async.hxx"
#include "async_compat.hxx"
#include "basic_types.hxx"
#include "req_msg.hxx"
#include "resp_msg.hxx"
#include "rpc_exception.hxx"

#include <cstdint>
#include <functional>

namespace nuraft {

class resp_msg;

using rpc_result = async_result<ptr<resp_msg>, ptr<rpc_exception>>;

// rpc_handler is a plain void-returning callback.  It is invoked from the transport thread (asio io_context)
// when an outbound RPC completes.  Any coroutine work started in response (e.g., raft_server::handle_peer_resp)
// is fire-and-forget dispatched by the handler body itself onto the raft_server's main_executor_ — the transport
// side never sees a Task and never has to schedule one.
using rpc_handler = std::function< void(ptr< resp_msg >&, ptr< rpc_exception >&) >;

class rpc_client {
    __interface_body__(rpc_client);

public:
    /**
     * Send a raft request. `group_id` identifies which raft group the request belongs to and rides the wire so
     * a multi-group embedder can demux on the receiving side to the correct raft_server. Implementations that
     * don't multiplex groups (the legacy asio client, single-group apps) may ignore it.
     */
    virtual void send(ptr<req_msg>& req,
                      group_id_t const& group_id,
                      rpc_handler& when_done,
                      uint64_t send_timeout_ms = 0) = 0;

    virtual uint64_t get_id() const = 0;

    virtual bool is_abandoned() const = 0;
};

}

#endif //_RPC_CLI_HXX_
