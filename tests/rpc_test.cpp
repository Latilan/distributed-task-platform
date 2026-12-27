#include "rpc.hpp"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace p = taskplatform;
using namespace std::chrono_literals;

namespace {

void check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

void read_all(int fd, char* data, std::size_t length) {
    while (length > 0) {
        const auto count = recv(fd, data, length, 0);
        check(count > 0, "unexpected end of response");
        data += count;
        length -= static_cast<std::size_t>(count);
    }
}

void send_fragments(std::uint16_t port, const p::Request& request) {
    platform::Socket socket(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    const timeval timeout{2, 0};
    check(setsockopt(socket.get(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0,
          "could not set test timeout");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    check(connect(socket.get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0,
          "could not connect to test server");
    const auto bytes = platform::frame(request);
    check(send(socket.get(), bytes.data(), 2, MSG_NOSIGNAL) == 2, "first fragment");
    std::this_thread::sleep_for(25ms);
    check(send(socket.get(), bytes.data() + 2, 5, MSG_NOSIGNAL) == 5, "second fragment");
    std::this_thread::sleep_for(25ms);
    for (std::size_t offset = 7; offset < bytes.size();) {
        const auto count = send(socket.get(), bytes.data() + offset, bytes.size() - offset, MSG_NOSIGNAL);
        check(count > 0, "last fragment");
        offset += static_cast<std::size_t>(count);
    }
    check(shutdown(socket.get(), SHUT_WR) == 0, "half-close failed");
    std::array<char, 4> header{};
    read_all(socket.get(), header.data(), header.size());
    std::string payload(platform::frame_size({header.data(), header.size()}), '\0');
    read_all(socket.get(), payload.data(), payload.size());
    p::Reply reply;
    check(reply.ParseFromString(payload) && reply.data() == request.data(), "fragmented request round trip");
}

}  // namespace

int main() {
    platform::RpcServer server("127.0.0.1", 0, [](const p::Request& request) {
        if (request.op() == p::UNSPECIFIED) std::this_thread::sleep_for(180ms);
        p::Reply reply;
        reply.set_data(request.data());
        return reply;
    });
    std::atomic<bool> stop{false};
    std::thread event_loop([&] { server.run(stop); });
    int result = 0;
    try {
        p::Request request;
        request.set_op(p::ECHO);
        request.set_data(std::string(48 * 1024, '\0'));
        const platform::RpcClient client("127.0.0.1", server.port());
        check(client.call(request).data() == request.data(), "large response round trip");
        send_fragments(server.port(), request);
        platform::RpcSession limited(platform::RpcClient("127.0.0.1", server.port(), 40ms));
        bool timed_out = false;
        try {
            limited.call(p::Request{});
        } catch (const std::runtime_error& error) {
            timed_out = std::string(error.what()) == "RPC timed out";
        }
        check(timed_out, "missing RPC timeout");
        check(client.call(request).data() == request.data(), "server unusable after timed-out call");
        // A late reply on the old socket must never be used as the next response.
        check(limited.call(request).data() == request.data(), "session did not recover after timeout");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        result = 1;
    }
    stop.store(true);
    event_loop.join();
    return result;
}
