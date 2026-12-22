#include "rpc.hpp"

#include <fcntl.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <thread>

namespace p = taskplatform;
using namespace std::chrono_literals;

namespace {

using Clock = std::chrono::steady_clock;
constexpr std::size_t log_limit = 1024 * 1024;
constexpr std::string_view truncated = "\n[worker: log limit reached; further output discarded]\n";
volatile std::sig_atomic_t stopped = 0;
void stop(int) { stopped = 1; }

class Child {
public:
    Child(const std::string& executable, const std::string& ip, const std::string& port) {
        int descriptors[2]{};
        if (pipe2(descriptors, O_CLOEXEC) < 0) fail("pipe2");
        read_ = platform::Socket(descriptors[0]);
        platform::Socket write(descriptors[1]);
        if (fcntl(read_.get(), F_SETFL, O_NONBLOCK) < 0) fail("fcntl");
        const auto parent = getpid();
        pid_ = fork();
        if (pid_ < 0) fail("fork");
        if (pid_ == 0) {
            if (prctl(PR_SET_PDEATHSIG, SIGKILL) != 0 || getppid() != parent) _exit(127);
            if (dup2(write.get(), STDOUT_FILENO) < 0 || dup2(write.get(), STDERR_FILENO) < 0) _exit(127);
            execl(executable.c_str(), executable.c_str(), ip.c_str(), port.c_str(), static_cast<char*>(nullptr));
            _exit(127);
        }
    }

    ~Child() { terminate(); }
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;

    std::string read_chunk() {
        std::array<char, 16 * 1024> bytes{};
        for (;;) {
            const auto count = read(read_.get(), bytes.data(), bytes.size());
            if (count > 0) return {bytes.data(), static_cast<std::size_t>(count)};
            if (count == 0) {
                eof_ = true;
                return {};
            }
            if (errno == EINTR) continue;
            if (errno == EAGAIN) return {};
            fail("read task logs");
        }
    }

    std::optional<int> exit_code() {
        if (pid_ <= 0) return exit_code_;
        int status = 0;
        const auto waited = waitpid(pid_, &status, WNOHANG);
        if (waited < 0 && errno != EINTR) fail("waitpid");
        if (waited > 0) {
            pid_ = -1;
            exit_code_ = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
        }
        return exit_code_;
    }

    bool eof() const noexcept { return eof_; }

    void terminate() noexcept {
        if (pid_ > 0) {
            kill(pid_, SIGKILL);
            while (waitpid(pid_, nullptr, 0) < 0 && errno == EINTR) {}
            pid_ = -1;
            exit_code_ = 124;
        }
    }

private:
    [[noreturn]] static void fail(const char* message) {
        throw std::system_error(errno, std::generic_category(), message);
    }
    platform::Socket read_;
    pid_t pid_ = -1;
    bool eof_ = false;
    std::optional<int> exit_code_;
};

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
          client_(ip_, platform::parse_port(port_), 900ms) {}

    void run() {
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
    const platform::RpcClient client_;

    p::Request request(p::Operation operation, std::uint64_t attempt = 0) const {
        p::Request request;
        request.set_op(operation);
        request.set_attempt_id(attempt);
        request.set_worker(name_);
        request.set_session(session_);
        request.set_environment(environment_);
        return request;
    }

    std::optional<p::Reply> send(const p::Request& request) const {
        try {
            return client_.call(request);
        } catch (const std::exception& error) {
            std::cerr << p::Operation_Name(request.op()) << ": " << error.what() << '\n';
            return std::nullopt;
        }
    }

    bool execute(const p::Reply& job) {
        if (job.template_name() != "rpc-regression") {
            throw std::runtime_error("coordinator returned a task template this worker cannot execute");
        }
        const auto attempt = job.attempt_id();
        Child child(executable_, ip_, port_);
        const auto timeout = Clock::now() + 40s;
        const auto abandon = timeout + 5s;
        auto next_heartbeat = Clock::now();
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
                const auto available = log_limit - truncated.size();
                if (did_truncate) pending.clear();
                else if (offset + pending.size() > available) {
                    pending.resize(available - offset);
                    pending += truncated;
                    did_truncate = true;
                }
            }
            if (!pending.empty()) {
                auto append = request(p::APPEND_LOG, attempt);
                const auto count = std::min<std::size_t>(16 * 1024, pending.size());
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
