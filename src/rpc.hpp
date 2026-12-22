#pragma once

#include "platform.pb.h"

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

class Socket {
public:
    explicit Socket(int fd = -1) noexcept : fd_(fd) {}
    ~Socket();
    Socket(Socket&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Socket& operator=(Socket&& other) noexcept;
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    int get() const noexcept { return fd_; }

private:
    int fd_;
};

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
    std::string address_;
    std::uint16_t port_;
    std::chrono::milliseconds timeout_;
};

class RpcServer {
public:
    using Handler = std::function<taskplatform::Reply(const taskplatform::Request&)>;
    using DeferredHandler =
        std::function<std::optional<taskplatform::Reply>(const taskplatform::Request&, bool)>;
    RpcServer(const std::string& bind_address, std::uint16_t port, Handler handler);
    RpcServer(const std::string& bind_address, std::uint16_t port, DeferredHandler handler);
    std::uint16_t port() const;
    void run(const std::atomic<bool>& stop);

private:
    Socket listener_;
    DeferredHandler handler_;
};

}  // namespace platform
