#include "rpc.hpp"
#include "network_buffer.hpp"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <system_error>
#include <unordered_map>

namespace p = taskplatform;
namespace platform {
namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
constexpr std::size_t header_size = sizeof(std::uint32_t);
constexpr std::size_t max_connections = 128;
constexpr auto connection_timeout = 4s;
constexpr auto deferred_timeout = 1200ms;
constexpr auto deferred_interval = 180ms;

[[noreturn]] void socket_error(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}

sockaddr_in make_address(const std::string& ip, std::uint16_t port) {
    sockaddr_in value{};
    value.sin_family = AF_INET;
    value.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &value.sin_addr) != 1) {
        throw std::invalid_argument("expected an IPv4 address");
    }
    return value;
}

Socket make_socket() {
    Socket socket(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    if (socket.get() < 0) socket_error("socket");
    return socket;
}

void wait_ready(int fd, short events, Clock::time_point deadline) {
    for (;;) {
        auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
        if (remaining.count() <= 0) throw std::runtime_error("RPC timed out");
        auto timeout = static_cast<int>(std::min(remaining, 10000ms).count());
        pollfd interest{fd, events, 0};
        const int result = poll(&interest, 1, timeout);
        if (result > 0) return;
        if (result < 0 && errno != EINTR) socket_error("poll");
    }
}

void send_all(int fd, std::string_view bytes, Clock::time_point deadline) {
    while (!bytes.empty()) {
        wait_ready(fd, POLLOUT, deadline);
        const auto written = send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
        if (written < 0 && (errno == EINTR || errno == EAGAIN)) continue;
        if (written <= 0) socket_error("send");
        bytes.remove_prefix(static_cast<std::size_t>(written));
    }
}

void recv_exact(int fd, char* bytes, std::size_t size, Clock::time_point deadline) {
    while (size > 0) {
        wait_ready(fd, POLLIN, deadline);
        const auto count = recv(fd, bytes, size, 0);
        if (count < 0 && (errno == EINTR || errno == EAGAIN)) continue;
        if (count < 0) socket_error("recv");
        if (count == 0) throw std::runtime_error("RPC peer closed before the frame was complete");
        bytes += count;
        size -= static_cast<std::size_t>(count);
    }
}

void watch_fd(int epoll, int operation, int fd, std::uint32_t events, std::uint64_t key) {
    epoll_event event{};
    event.events = events;
    event.data.u64 = key;
    if (epoll_ctl(epoll, operation, fd, &event) < 0) socket_error("epoll_ctl");
}

struct Connection {
    Connection(Socket connected_socket, Clock::time_point expires)
        : socket(std::move(connected_socket)), deadline(expires) {}

    Socket socket;
    Clock::time_point deadline;
    NetworkBuffer input{header_size + max_frame_size + 1};
    std::string output;
    std::size_t sent = 0;
    std::optional<p::Request> pending;
    Clock::time_point next_check{};
};

p::Reply error_reply(p::Outcome outcome, const std::string& detail) {
    p::Reply reply;
    reply.set_outcome(outcome);
    reply.set_message(detail);
    return reply;
}

void prepare_response(Connection& connection, p::Reply reply) {
    try {
        connection.output = frame(reply);
    } catch (const std::length_error&) {
        connection.output = frame(error_reply(p::INTERNAL, "response exceeds the frame limit"));
    }
    connection.pending.reset();
    connection.deadline = Clock::now() + connection_timeout;
}

void dispatch(Connection& connection, const p::Request& request,
              const RpcServer::DeferredHandler& handler, bool allow_wait, bool time_elapsed) {
    try {
        if (auto reply = handler(request, time_elapsed)) {
            prepare_response(connection, std::move(*reply));
            return;
        }
        if (allow_wait) {
            const auto now = Clock::now();
            if (!connection.pending) {
                connection.deadline = now + deferred_timeout;
                connection.pending = request;
            }
            connection.next_check = now + deferred_interval;
            return;
        }
        prepare_response(connection, error_reply(p::INTERNAL, "deferred handler did not return a response"));
    } catch (const std::exception& exception) {
        std::cerr << "Request failed: " << exception.what() << '\n';
        prepare_response(connection, error_reply(p::INTERNAL, "server could not complete the request"));
    }
}

bool read_request(Connection& connection, const RpcServer::DeferredHandler& handler) {
    for (;;) {
        const auto count = connection.input.read_from(connection.socket.get());
        if (count < 0 && errno == EINTR) continue;
        if (count < 0 && errno == EAGAIN) return true;
        if (count <= 0) return false;
        const auto bytes = connection.input.readable();
        if (bytes.size() < header_size) continue;

        std::size_t size;
        try {
            size = frame_size(bytes);
        } catch (const std::exception&) {
            return false;
        }
        if (bytes.size() < header_size + size) continue;
        if (bytes.size() != header_size + size) return false;

        p::Request request;
        if (!request.ParseFromArray(bytes.data() + header_size, static_cast<int>(size))) {
            prepare_response(connection, error_reply(p::INVALID, "invalid request"));
        } else {
            dispatch(connection, request, handler, true, false);
        }
        return true;
    }
}

bool flush_response(Connection& connection) {
    while (connection.sent < connection.output.size()) {
        const auto written = send(connection.socket.get(), connection.output.data() + connection.sent,
                                  connection.output.size() - connection.sent, MSG_NOSIGNAL);
        if (written < 0 && errno == EINTR) continue;
        if (written < 0 && errno == EAGAIN) return true;
        if (written <= 0) return false;
        connection.sent += static_cast<std::size_t>(written);
    }
    return false;
}

}  // namespace

Socket::~Socket() {
    if (fd_ >= 0) close(fd_);
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        if (fd_ >= 0) close(fd_);
        fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
}

std::string frame(const google::protobuf::MessageLite& message) {
    const auto size = message.ByteSizeLong();
    if (size > max_frame_size) throw std::length_error("RPC frame too large");
    auto length = htonl(static_cast<std::uint32_t>(size));
    std::string bytes(header_size + size, '\0');
    std::memcpy(bytes.data(), &length, header_size);
    if (!message.SerializeToArray(bytes.data() + header_size, static_cast<int>(size))) {
        throw std::runtime_error("could not encode RPC frame");
    }
    return bytes;
}

std::size_t frame_size(std::string_view header) {
    if (header.size() < header_size) throw std::invalid_argument("incomplete frame header");
    std::uint32_t size = 0;
    std::memcpy(&size, header.data(), header_size);
    size = ntohl(size);
    if (size > max_frame_size) throw std::length_error("RPC frame too large");
    return size;
}

std::uint64_t parse_id(std::string_view value) {
    if (value.empty()) throw std::invalid_argument("expected a positive integer");
    std::uint64_t number = 0;
    const auto result = std::from_chars(value.data(), value.data() + value.size(), number);
    if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || number == 0) {
        throw std::invalid_argument("expected a positive integer");
    }
    return number;
}

std::uint16_t parse_port(std::string_view value) {
    const auto number = parse_id(value);
    if (number > 65535) throw std::out_of_range("port must be 1–65535");
    return static_cast<std::uint16_t>(number);
}

bool succeeded(const p::Reply& reply) {
    return reply.outcome() == p::OK;
}

void require_success(const p::Reply& reply) {
    if (!succeeded(reply)) throw std::runtime_error(p::Outcome_Name(reply.outcome()) + ": " + reply.message());
}

RpcClient::RpcClient(std::string address, std::uint16_t port, std::chrono::milliseconds timeout)
    : address_(std::move(address)), port_(port), timeout_(timeout) {}

p::Reply RpcClient::call(const p::Request& request) const {
    const auto deadline = Clock::now() + timeout_;
    auto socket = make_socket();
    const auto address = make_address(address_, port_);
    const int fd = socket.get();
    if (connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
        if (errno != EINPROGRESS && errno != EINTR) socket_error("connect");
        wait_ready(fd, POLLOUT, deadline);
        int status = 0;
        socklen_t length = sizeof(status);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &status, &length) != 0) socket_error("getsockopt");
        if (status != 0) throw std::system_error(status, std::generic_category(), "connect");
    }
    send_all(fd, frame(request), deadline);
    std::array<char, header_size> header{};
    recv_exact(fd, header.data(), header.size(), deadline);
    std::string body(frame_size(std::string_view{header.data(), header.size()}), '\0');
    recv_exact(fd, body.data(), body.size(), deadline);
    p::Reply reply;
    if (!reply.ParseFromString(body)) throw std::runtime_error("invalid response");
    return reply;
}

RpcServer::RpcServer(const std::string& bind_address, std::uint16_t port, Handler handler)
    : RpcServer(bind_address, port, [handler = std::move(handler)](const p::Request& request, bool) {
          return handler(request);
      }) {}

RpcServer::RpcServer(const std::string& bind_address, std::uint16_t port, DeferredHandler handler)
    : listener_(make_socket()), handler_(std::move(handler)) {
    const int fd = listener_.get();
    const int enable = 1;
    const auto address = make_address(bind_address, port);
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable)) < 0) socket_error("setsockopt");
    if (bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) < 0) socket_error("bind");
    if (listen(fd, static_cast<int>(max_connections)) < 0) socket_error("listen");
}

std::uint16_t RpcServer::port() const {
    sockaddr_in address{};
    socklen_t size = sizeof(address);
    if (getsockname(listener_.get(), reinterpret_cast<sockaddr*>(&address), &size) < 0) {
        socket_error("getsockname");
    }
    return ntohs(address.sin_port);
}

void RpcServer::run(const std::atomic<bool>& stop) {
    Socket epoll(epoll_create1(EPOLL_CLOEXEC));
    if (epoll.get() < 0) socket_error("epoll_create1");
    watch_fd(epoll.get(), EPOLL_CTL_ADD, listener_.get(), EPOLLIN, 0);
    std::unordered_map<std::uint64_t, Connection> connections;
    std::uint64_t next_key = 1;
    std::array<epoll_event, 32> events{};

    while (!stop.load(std::memory_order_relaxed)) {
        const int ready = epoll_wait(epoll.get(), events.data(), static_cast<int>(events.size()), 100);
        if (ready < 0 && errno == EINTR) continue;
        if (ready < 0) socket_error("epoll_wait");
        const auto now = Clock::now();

        for (int index = 0; index < ready; ++index) {
            const auto& event = events[index];
            const auto key = event.data.u64;
            if (key == 0) {
                for (std::size_t accepted = 0; accepted < max_connections; ++accepted) {
                    Socket socket(accept4(listener_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
                    if (socket.get() < 0) break;
                    if (connections.size() >= max_connections) continue;
                    watch_fd(epoll.get(), EPOLL_CTL_ADD, socket.get(), EPOLLIN | EPOLLRDHUP, next_key);
                    connections.emplace(next_key++, Connection(std::move(socket), now + connection_timeout));
                }
                continue;
            }
            auto iterator = connections.find(key);
            if (iterator == connections.end()) continue;
            auto& connection = iterator->second;
            bool keep = (event.events & EPOLLERR) == 0 && connection.deadline > now;
            if (keep && connection.pending) {
                // A deferred client may half-close; stop watching it once the request is read.
                keep = (event.events & EPOLLHUP) == 0;
            } else if (keep && connection.output.empty()) {
                keep = read_request(connection, handler_);
                if (keep && !connection.output.empty()) {
                    watch_fd(epoll.get(), EPOLL_CTL_MOD, connection.socket.get(), EPOLLOUT, key);
                } else if (keep && connection.pending) {
                    watch_fd(epoll.get(), EPOLL_CTL_MOD, connection.socket.get(), 0, key);
                }
            }
            if (keep && !connection.output.empty()) keep = flush_response(connection);
            if (!keep) connections.erase(iterator);
        }
        for (auto iterator = connections.begin(); iterator != connections.end();) {
            auto& connection = iterator->second;
            if (connection.pending && (connection.next_check <= now || connection.deadline <= now)) {
                const bool expired = connection.deadline <= now;
                dispatch(connection, *connection.pending, handler_, !expired, expired);
                if (!connection.output.empty()) {
                    watch_fd(epoll.get(), EPOLL_CTL_MOD, connection.socket.get(), EPOLLOUT, iterator->first);
                }
            }
            if (connection.deadline <= now) iterator = connections.erase(iterator);
            else ++iterator;
        }
    }
}

}  // namespace platform
