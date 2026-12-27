#pragma once

#include "rpc.hpp"

namespace platform {

void read_events(const RpcClient& client, std::uint64_t task, std::uint64_t after, bool follow);
void chat(const RpcClient& client, std::uint64_t task, const std::string& author);

}  // namespace platform
