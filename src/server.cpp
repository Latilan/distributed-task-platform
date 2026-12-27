#include "platform_store.hpp"
#include "task_service.hpp"

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace {

std::atomic<bool> stop{false};
static_assert(std::atomic<bool>::is_always_lock_free);

void request_stop(int) { stop.store(true, std::memory_order_relaxed); }

std::string environment(const char* key, const char* fallback) {
    if (const char* value = std::getenv(key)) return value;
    return fallback;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc < 2 || argc > 7) {
            throw std::invalid_argument("usage: platformd <mysql-socket> [rpc-port=7400] [lease-seconds=10] [bind=127.0.0.1] [io-threads=2] [db-pool=4]");
        }
        const auto pool = argc >= 7 ? platform::parse_id(argv[6]) : 4;
        if (pool > 32) throw std::out_of_range("database pool size must be 1–32");
        const auto threads = argc >= 6 ? platform::parse_id(argv[5]) : 2;
        if (threads > 16) throw std::out_of_range("io threads must be 1–16");
        const auto lease = argc >= 4 ? platform::parse_id(argv[3]) : 10;
        if (lease < 5 || lease > 120) throw std::out_of_range("lease seconds must be 5–120");
        platform::DatabaseConfig database{"localhost", 0, environment("PLATFORM_DB_USER", "root"),
                                          environment("PLATFORM_DB_PASSWORD", ""),
                                          environment("PLATFORM_DB_NAME", "taskplatform"), argv[1]};
        platform::PlatformStore store(database, static_cast<unsigned int>(lease), pool);
        const std::string_view port_arg = argc >= 3 ? argv[2] : "7400";
        const auto port = port_arg == "0" ? std::uint16_t{0} : platform::parse_port(port_arg);
        const auto bind_address = argc >= 5 ? argv[4] : "127.0.0.1";
        platform::RpcServer server(bind_address, port, platform::with_watch(
            [&store](const taskplatform::Request& request) { return store.handle(request); }));
        std::signal(SIGINT, request_stop);
        std::signal(SIGTERM, request_stop);
        std::cout << "platformd " << bind_address << ':' << server.port() << " lease=" << lease
                  << "s io_threads=" << threads << " db_pool=" << pool << std::endl;
        server.run(stop, threads, platform::echo_reply, pool);
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
