#include "rpc.hpp"
#include "task_service.hpp"

#include <algorithm>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;
namespace p = taskplatform;

void measure(std::uint16_t port, int clients, int calls, bool reuse) {
    std::vector<std::future<std::vector<double>>> runs;
    runs.reserve(clients);
    // On thread creation failure, release the gate before joining existing clients.
    std::promise<void> start;
    auto gate = start.get_future().share();
    for (int i = 0; i < clients; ++i) {
        runs.push_back(std::async(std::launch::async, [=] {
            platform::RpcClient client("127.0.0.1", port);
            platform::RpcSession session(client);
            p::Request request;
            request.set_op(p::ECHO);
            request.set_data(std::string(256, static_cast<char>(i)));
            std::vector<double> samples;
            samples.reserve(calls);
            gate.get();
            for (int n = 0; n < calls; ++n) {
                (*request.mutable_data())[0] = static_cast<char>(n);
                const auto before = Clock::now();
                auto reply = reuse ? session.call(request) : client.call(request);
                const auto elapsed = Clock::now() - before;
                if (!platform::succeeded(reply) || reply.data() != request.data())
                    throw std::runtime_error("reply mismatch");
                samples.push_back(std::chrono::duration<double, std::micro>(elapsed).count());
            }
            return samples;
        }));
    }
    std::vector<double> times;
    times.reserve(clients * calls);
    const auto begin = Clock::now();
    start.set_value();
    for (auto& run : runs) {
        const auto samples = run.get();
        times.insert(times.end(), samples.begin(), samples.end());
    }
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    std::sort(times.begin(), times.end());
    std::cout << (reuse ? "session" : "short") << " clients=" << clients << " replies=" << times.size()
              << " rpc/s=" << static_cast<long>(times.size() / seconds) << " p50_us=" << times[times.size()/2]
              << " p99_us=" << times[times.size()*99/100] << std::endl;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const auto clients = argc > 1 ? platform::parse_id(argv[1]) : 16;
        const auto calls = argc > 2 ? platform::parse_id(argv[2]) : 500;
        const auto threads = argc > 3 ? platform::parse_id(argv[3]) : 2;
        if (argc > 4 || clients > 64 || calls > 10000 || threads > 16)
            throw std::invalid_argument("usage: rpc_bench [clients 1-64] [calls 1-10000] [io-threads 1-16]");
        platform::RpcServer server("127.0.0.1", 0, platform::echo_reply);
        std::atomic<bool> stop{false};
        std::thread loop([&] { server.run(stop, threads, platform::echo_reply); });
        try {
            std::cout << "loopback ECHO bytes=256 io_threads=" << threads << std::endl;
            measure(server.port(), clients, calls, false);
            measure(server.port(), clients, calls, true);
        } catch (...) {
            stop = true;
            loop.join();
            throw;
        }
        stop = true;
        loop.join();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
