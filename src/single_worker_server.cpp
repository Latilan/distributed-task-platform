#include "single_worker_store.hpp"
#include "task_service.hpp"

#include <atomic>
#include <csignal>
#include <iostream>
#include <stdexcept>

namespace p = taskplatform;

namespace {

std::atomic<bool> stop{false};
static_assert(std::atomic<bool>::is_always_lock_free);
void request_stop(int) { stop.store(true, std::memory_order_relaxed); }

// Keep the execution trace readable by omitting idle polls and read-only queries.
void trace(const p::Request& request, const p::Reply& reply) {
    if (request.op() == p::CLAIM && !reply.attempt_id()) return;
    if (request.op() < p::ECHO || request.op() > p::FINISH) return;
    std::cout << p::Operation_Name(request.op());
    if (reply.task_id()) std::cout << " task=" << reply.task_id();
    if (!request.worker().empty() && platform::valid_name(request.worker())) std::cout << " worker=" << request.worker();
    if (request.attempt_id()) std::cout << " attempt=" << request.attempt_id();
    if (request.op() == p::APPEND_LOG || request.op() == p::ECHO) std::cout << " bytes=" << request.data().size();
    if (request.op() == p::FINISH) std::cout << " exit=" << request.exit_code();
    std::cout << " " << p::Outcome_Name(reply.outcome()) << std::endl;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc > 2) throw std::invalid_argument("usage: single_worker_server [port=7403]");
        const std::string_view port = argc == 2 ? argv[1] : "7403";
        platform::SingleWorkerStore store;
        platform::RpcServer server("127.0.0.1", port == "0" ? 0 : platform::parse_port(port),
            platform::with_watch([&store](const p::Request& request) {
                auto reply = store.handle(request);
                trace(request, reply);
                return reply;
            }));
        std::signal(SIGINT, request_stop);
        std::signal(SIGTERM, request_stop);
        std::cout << "single_worker_server 127.0.0.1:" << server.port() << " memory-only" << std::endl;
        server.run(stop);
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
