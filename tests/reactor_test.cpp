#include "rpc.hpp"

#include <arpa/inet.h>
#include <sys/socket.h>

#include <array>
#include <future>
#include <iostream>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

namespace p = taskplatform;
using namespace std::chrono_literals;

namespace {

void check(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}

platform::Socket connect_to(std::uint16_t port, int receive_window = 0) {
    platform::Socket socket(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    const timeval timeout{4, 0};
    check(setsockopt(socket.get(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0, "timeout");
    if (receive_window)
        check(setsockopt(socket.get(), SOL_SOCKET, SO_RCVBUF, &receive_window, sizeof(receive_window)) == 0, "window");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    check(connect(socket.get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0, "connect");
    return socket;
}

void send_all(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        auto n = send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
        check(n > 0, "send");
        bytes.remove_prefix(n);
    }
}

std::string receive(int fd, std::size_t length) {
    std::string bytes(length, '\0');
    std::size_t offset = 0;
    while (offset < length) {
        auto n = recv(fd, bytes.data() + offset, length - offset, 0);
        check(n > 0, "early EOF or timeout");
        offset += n;
    }
    return bytes;
}

p::Reply read_reply(int fd) {
    p::Reply reply;
    check(reply.ParseFromString(receive(fd, platform::frame_size(receive(fd, 4)))), "bad reply");
    return reply;
}

p::Request message(std::string data, p::Operation op = p::ECHO) {
    p::Request request;
    request.set_op(op);
    request.set_data(std::move(data));
    return request;
}

void pipeline(std::uint16_t port) {
    auto socket = connect_to(port);
    const int fd = socket.get();
    std::string batch = platform::frame(message("deferred", p::WATCH));
    for (int i = 0; i < 40; ++i) batch += platform::frame(message(std::to_string(i)));
    const auto tail = platform::frame(message(std::string(128 * 1024, 'x')));
    send_all(fd, batch + tail.substr(0, 2));
    check(read_reply(fd).data() == "deferred", "deferred request overtaken");
    for (int i = 0; i < 40; ++i) check(read_reply(fd).data() == std::to_string(i), "FIFO order");
    send_all(fd, std::string_view(tail).substr(2));
    check(shutdown(fd, SHUT_WR) == 0, "half close");
    check(read_reply(fd).data() == std::string(128 * 1024, 'x'), "lost partial frame after pipeline");
    char byte;
    check(recv(fd, &byte, 1, 0) == 0, "missing EOF");
}

void slow_reader(std::uint16_t port) {
    auto socket = connect_to(port, 16384);
    std::string batch;
    for (int i = 0; i < 48; ++i) batch += platform::frame(message("large-" + std::to_string(i)));
    send_all(socket.get(), batch);
    std::this_thread::sleep_for(100ms);
    // Other connections, including one assigned to the same loop, must make progress.
    platform::RpcClient client("127.0.0.1", port, 800ms);
    for (int i = 0; i < 4; ++i) check(client.call(message("ok")).data() == "ok", "slow reader blocked others");
    for (int i = 0; i < 48; ++i) {
        const auto data = "large-" + std::to_string(i) + std::string(128 * 1024, 'z');
        check(read_reply(socket.get()).data() == data, "partial write lost bytes");
    }
}

}  // namespace

int main() {
    std::promise<void> blocked, release;
    auto gate = release.get_future().share();
    std::set<std::thread::id> owners;
    std::mutex mutex;
    platform::RpcServer server("127.0.0.1", 0, [&](const p::Request& request, bool expired)
        -> std::optional<p::Reply> {
        if (request.op() == p::WATCH && !expired) return std::nullopt;
        if (request.op() == p::LIST) {
            blocked.set_value();
            gate.wait_for(3s);
        }
        p::Reply reply;
        reply.set_data(request.data());
        return reply;
    });
    const auto port = server.port();
    std::atomic<bool> stop{false};
    std::thread loop([&] {
        server.run(stop, 2, [&](const p::Request& request) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                owners.insert(std::this_thread::get_id());
            }
            p::Reply reply;
            reply.set_data(request.data());
            if (request.data().find("large-") == 0) reply.mutable_data()->append(128 * 1024, 'z');
            return reply;
        });
    });
    int result = 0;
    try {
        auto client = platform::RpcClient("127.0.0.1", port, 800ms);
        auto slow = connect_to(port);
        send_all(slow.get(), platform::frame(message("blocked", p::LIST)));
        check(blocked.get_future().wait_for(1s) == std::future_status::ready, "handler not started");
        slow = platform::Socket{};
        for (int i = 0; i < 4; ++i)
            check(client.call(message("fast")).data() == "fast", "blocked handler stalled I/O");
        release.set_value();
        {
            std::lock_guard<std::mutex> lock(mutex);
            check(owners.size() == 2, "connections not distributed to both loops");
        }
        pipeline(port);
        slow_reader(port);
        auto bad = connect_to(port);
        send_all(bad.get(), std::string(4, '\xff'));
        char byte;
        check(recv(bad.get(), &byte, 1, 0) == 0, "oversized frame accepted");
        std::vector<std::future<void>> runs;
        for (int i = 0; i < 24; ++i) {
            runs.push_back(std::async(std::launch::async, [&, i] {
                platform::RpcSession session(client);
                for (int n = 0; n < 40; ++n) {
                    const auto data = std::to_string(i) + "/" + std::to_string(n);
                    check(session.call(message(data)).data() == data, "mixed concurrent responses");
                }
            }));
        }
        for (auto& run : runs) run.get();
        std::cout << "PASS two I/O loops, blocked handler, pipeline, slow reader and 960 session calls\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        result = 1;
    }
    stop = true;
    loop.join();
    return result;
}
