#include "rpc.hpp"

#include <iostream>
#include <stdexcept>
#include <vector>

int main(int argc, char** argv) {
    try {
        if (argc != 3) throw std::invalid_argument("usage: platform_regression <IPv4> <port>");
        const platform::RpcClient client(argv[1], platform::parse_port(argv[2]));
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
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "FAIL " << error.what() << '\n';
        return 1;
    }
}
