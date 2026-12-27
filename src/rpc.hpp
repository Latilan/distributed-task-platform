#pragma once

#include "platform.pb.h"
#include "unique_fd.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace platform {

constexpr std::size_t max_frame_size = 256 * 1024;

using Socket = UniqueFd;

std::string frame(const google::protobuf::MessageLite& message);
std::size_t frame_size(std::string_view header);
std::uint16_t parse_port(std::string_view value);
std::uint64_t parse_id(std::string_view value);
bool succeeded(const taskplatform::Reply& reply);
void require_success(const taskplatform::Reply& reply);

class RpcClient {
public:
    RpcClient(std::string address, std::uint16_t port,
              std::chrono::milliseconds timeout = std::chrono::milliseconds{2500});
    taskplatform::Reply call(const taskplatform::Request& request) const;

private:
    friend class RpcSession;
    taskplatform::Reply exchange(Socket& socket, const taskplatform::Request& request) const;
    std::string address_;
    std::uint16_t port_;
    std::chrono::milliseconds timeout_;
};

// One caller owns a session. No implicit retries after an ambiguous failure.
class RpcSession {
public:
    explicit RpcSession(RpcClient client) : client_(std::move(client)) {}
    taskplatform::Reply call(const taskplatform::Request& request);

private:
    RpcClient client_;
    Socket socket_;
};

class RpcServer {
public:
    using Handler = std::function<taskplatform::Reply(const taskplatform::Request&)>;
    using DeferredHandler =
        std::function<std::optional<taskplatform::Reply>(const taskplatform::Request&, bool)>;
    RpcServer(const std::string& bind_address, std::uint16_t port, Handler handler);
    RpcServer(const std::string& bind_address, std::uint16_t port, DeferredHandler handler);
    std::uint16_t port() const;
    // In-memory handlers default to one consumer. Parallel handlers must be thread-safe.
    // Stateless ECHO runs on the connection's I/O thread.
    void run(const std::atomic<bool>& stop, std::size_t io_threads = 2, Handler echo = {},
             std::size_t consumers = 1);

private:
    Socket listener_;
    DeferredHandler handler_;
};

}  // namespace platform
