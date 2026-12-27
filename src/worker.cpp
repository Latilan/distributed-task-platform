#include "child_process.hpp"
#include "task_service.hpp"

#include <unistd.h>

#include <algorithm>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <vector>

namespace p = taskplatform;
using namespace std::chrono_literals;

namespace {

using Clock = std::chrono::steady_clock;
constexpr std::string_view truncated = "\n[worker: log limit reached; further output discarded]\n";
volatile std::sig_atomic_t stopped = 0;
void stop(int) { stopped = 1; }

std::string new_session() {
    std::random_device random;
    std::ostringstream out;
    out << getpid() << '-' << std::hex << random() << '-' << random();
    return out.str();
}

class Worker {
public:
    Worker(std::string ip, std::string port, std::string name, std::string environment)
        : ip_(std::move(ip)), port_(std::move(port)), name_(std::move(name)),
          environment_(std::move(environment)), session_(new_session()),
          executable_(std::filesystem::read_symlink("/proc/self/exe").parent_path() / "platform_regression"),
          client_(platform::RpcClient(ip_, platform::parse_port(port_), 900ms)) {}

    void run() {
        std::uint64_t last_started = 0;
        while (!stopped) {
            auto reply = send(request(p::CLAIM));
            if (!reply) {
                std::this_thread::sleep_for(400ms);
                continue;
            }
            if (reply->outcome() == p::CONFLICT) {
                std::cerr << reply->message() << '\n';
                std::this_thread::sleep_for(1s);
                continue;
            }
            platform::require_success(*reply);
            if (reply->attempt_id() == 0) {
                std::this_thread::sleep_for(250ms);
                continue;
            }
            if (reply->attempt_id() == last_started)
                throw std::runtime_error("refusing to restart an unconfirmed attempt");
            // A delayed CLAIM response can arrive after the lease expired. Confirm it before forking.
            const auto lease = send(request(p::HEARTBEAT, reply->attempt_id()));
            if (!lease || lease->outcome() == p::CONFLICT) {
                std::this_thread::sleep_for(250ms);
                continue;
            }
            platform::require_success(*lease);
            if (stopped) break;
            last_started = reply->attempt_id();
            std::cout << "claimed task=" << reply->task_id() << " attempt=" << reply->attempt_id() << std::endl;
            if (!execute(*reply)) throw std::runtime_error("could not confirm the attempt result");
        }
    }

private:
    const std::string ip_;
    const std::string port_;
    const std::string name_;
    const std::string environment_;
    const std::string session_;
    const std::string executable_;
    platform::RpcSession client_;

    p::Request request(p::Operation operation, std::uint64_t attempt = 0) const {
        p::Request request;
        request.set_op(operation);
        request.set_attempt_id(attempt);
        request.set_worker(name_);
        request.set_session(session_);
        request.set_environment(environment_);
        return request;
    }

    std::optional<p::Reply> send(const p::Request& request) {
        try {
            auto reply = client_.call(request);
            // Worker requests carry a session, attempt or byte offset for safe retries.
            // A temporary database outage must not terminate an idle worker.
            if (reply.outcome() == p::INTERNAL) platform::require_success(reply);
            if (reply.outcome() == p::CONFLICT && request.attempt_id()) {
                std::cerr << "rejected " << p::Operation_Name(request.op()) << " attempt=" << request.attempt_id()
                          << ": " << reply.message() << '\n';
            }
            return reply;
        } catch (const std::exception& error) {
            std::cerr << p::Operation_Name(request.op()) << ": " << error.what() << '\n';
            return std::nullopt;
        }
    }

    bool execute(const p::Reply& job) {
        std::vector<std::string> command{executable_, ip_, port_};
        if (job.template_name() == "rpc-soak") {
            command.emplace_back("--soak");
        } else if (job.template_name() != "rpc-regression") {
            throw std::runtime_error("coordinator returned a task template this worker cannot execute");
        }
        const auto attempt = job.attempt_id();
        platform::ChildProcess child(std::move(command), platform::ChildProcess::Mode::NonBlocking);
        const auto timeout = Clock::now() + 40s;
        const auto abandon = timeout + 5s;
        auto next_heartbeat = Clock::now() + 750ms;
        std::string pending;
        std::size_t offset = 0;
        bool did_truncate = false;
        while (!stopped && Clock::now() < abandon) {
            if (Clock::now() >= timeout) child.terminate();
            if (Clock::now() >= next_heartbeat) {
                const auto heartbeat = send(request(p::HEARTBEAT, attempt));
                next_heartbeat = Clock::now() + 750ms;
                if (heartbeat && heartbeat->outcome() == p::CONFLICT) return true;
                if (heartbeat) platform::require_success(*heartbeat);
            }
            if (pending.empty() && !child.eof()) {
                pending = child.read_chunk();
                const auto available = platform::max_log - truncated.size();
                if (did_truncate) pending.clear();
                else if (offset + pending.size() > available) {
                    pending.resize(available - offset);
                    pending += truncated;
                    did_truncate = true;
                }
            }
            if (!pending.empty()) {
                auto append = request(p::APPEND_LOG, attempt);
                const auto count = std::min(platform::max_chunk, pending.size());
                append.set_offset(offset);
                append.set_data(pending.data(), count);
                if (const auto reply = send(append)) {
                    if (reply->outcome() == p::CONFLICT) return true;
                    platform::require_success(*reply);
                    if (reply->offset() != offset + count) throw std::runtime_error("wrong log acknowledgement");
                    offset += count;
                    pending.erase(0, count);
                }
            }
            const auto exit_code = child.exit_code();
            if (child.eof() && pending.empty() && exit_code) {
                auto finish = request(p::FINISH, attempt);
                finish.set_exit_code(*exit_code);
                if (const auto reply = send(finish)) {
                    if (reply->outcome() == p::CONFLICT) return true;
                    platform::require_success(*reply);
                    std::cout << "finished attempt=" << attempt << " exit=" << *exit_code << std::endl;
                    return true;
                }
            }
            std::this_thread::sleep_for(35ms);
        }
        // Never claim a second time after an unacknowledged execution.
        return stopped != 0;
    }
};

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 5) throw std::invalid_argument("usage: platform_worker <IPv4> <port> <name> <environment>");
        std::signal(SIGINT, stop);
        std::signal(SIGTERM, stop);
        Worker worker(argv[1], argv[2], argv[3], argv[4]);
        worker.run();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
