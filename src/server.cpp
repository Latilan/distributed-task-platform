#include "platform_store.hpp"
#include "rpc.hpp"

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>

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
        if (argc < 2 || argc > 5) {
            throw std::invalid_argument("usage: platformd <mysql-socket> [rpc-port=7400] [lease-seconds=10] [bind=127.0.0.1]");
        }
        const auto lease = argc >= 4 ? platform::parse_id(argv[3]) : 10;
        if (lease < 5 || lease > 120) throw std::out_of_range("lease seconds must be 5–120");
        platform::DatabaseConfig database{"localhost", 0, environment("PLATFORM_DB_USER", "root"),
                                          environment("PLATFORM_DB_PASSWORD", ""),
                                          environment("PLATFORM_DB_NAME", "taskplatform"), argv[1]};
        platform::PlatformStore store(std::move(database), static_cast<unsigned int>(lease));
        const auto port = argc >= 3 ? platform::parse_port(argv[2]) : std::uint16_t{7400};
        const auto bind_address = argc >= 5 ? argv[4] : "127.0.0.1";
        platform::RpcServer server(bind_address, port, [&store](const taskplatform::Request& request, bool timed_out)
            -> std::optional<taskplatform::Reply> {
            auto reply = store.handle(request);
            if (request.op() != taskplatform::WATCH || !platform::succeeded(reply) || timed_out) return reply;
            const auto& latest = reply.tasks(0).attempts(0);
            if (!request.has_known_state() || request.attempt_id() != latest.id() ||
                request.known_state() != latest.state() || request.offset() != latest.log_size()) return reply;
            return std::nullopt;
        });
        std::signal(SIGINT, request_stop);
        std::signal(SIGTERM, request_stop);
        std::cout << "platformd " << bind_address << ':' << server.port() << " lease=" << lease << "s" << std::endl;
        server.run(stop);
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
