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

#ifndef _BASIC_TYPES_HXX_
#define _BASIC_TYPES_HXX_

#include <array>
#include <cstdint>

namespace nuraft {

typedef uint64_t ulong;
typedef int64_t int64;
typedef void* any_ptr;
typedef unsigned char byte;
typedef uint16_t ushort;
typedef uint32_t uint;
typedef int32_t int32;

// Multi-group identifier carried across RPC boundaries. Embedders that run more than one raft group per node use
// this to route inbound frames to the right raft_server. 16 bytes — fits a v4 UUID with no allocation. Defaults to
// all-zeros for single-group use cases that can ignore it.
using group_id_t = std::array<uint8_t, 16>;

}

#endif // _BASIC_TYPES_HXX_
