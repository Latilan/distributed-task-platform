#include "rpc.hpp"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <vector>

namespace {

void check_payloads(platform::RpcSession& client) {
    const std::vector<std::size_t> sizes{0, 1, 1024, 1025, 8193, 65536};
    for (const auto size : sizes) {
        taskplatform::Request request;
        request.set_op(taskplatform::ECHO);
        std::string expected(size, '\0');
        for (std::size_t index = 0; index < size; ++index) {
            expected[index] = static_cast<char>(index % 256);
        }
        request.set_data(expected);
        auto reply = client.call(request);
        platform::require_success(reply);
        if (reply.data() != expected) throw std::runtime_error("echo payload differs");
        std::cout << "PASS echo payload " << size << " bytes" << std::endl;
    }
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const bool soak = argc == 4 && std::string_view(argv[3]) == "--soak";
        if (argc != 3 && !soak) throw std::invalid_argument("usage: platform_regression <IPv4> <port> [--soak]");
        platform::RpcSession client(platform::RpcClient(argv[1], platform::parse_port(argv[2])));
        const int rounds = soak ? 9 : 1;
        for (int round = 1; round <= rounds; ++round) {
            if (round > 1) std::this_thread::sleep_for(std::chrono::seconds(1));
            if (soak) std::cout << "Round " << round << "/" << rounds << std::endl;
            check_payloads(client);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL " << error.what() << '\n';
        return 1;
    }
}
