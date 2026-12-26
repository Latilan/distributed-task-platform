#include "child_process.hpp"

#include <fcntl.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <stdexcept>
#include <system_error>

namespace platform {
namespace {

[[noreturn]] void fail(const char* message) {
    throw std::system_error(errno, std::generic_category(), message);
}

}  // namespace

ChildProcess::ChildProcess(std::vector<std::string> command, Mode mode) : mode_(mode) {
    if (command.empty() || command.front().empty()) throw std::invalid_argument("missing executable");
    std::vector<char*> args;
    for (auto& arg : command) args.push_back(arg.data());
    args.push_back(nullptr);

    // 父进程读日志，子进程把标准输出和标准错误都写进同一条管道。
    int descriptors[2]{};
    if (pipe2(descriptors, O_CLOEXEC) < 0) fail("pipe2");
    read_ = UniqueFd(descriptors[0]);
    UniqueFd writer(descriptors[1]);
    if (mode_ == Mode::NonBlocking && fcntl(read_.get(), F_SETFL, O_NONBLOCK) < 0) fail("fcntl");

    const auto parent = getpid();
    pid_ = fork();
    if (pid_ < 0) fail("fork");
    if (pid_ == 0) {
        if (prctl(PR_SET_PDEATHSIG, SIGKILL) != 0 || getppid() != parent) _exit(125);
        if (dup2(writer.get(), STDOUT_FILENO) < 0 || dup2(STDOUT_FILENO, STDERR_FILENO) < 0) _exit(125);
        execv(args[0], args.data());
        // 只有启动失败才会执行到这里。
        const int code = errno == ENOENT ? 127 : 126;
        std::perror(args[0]);
        _exit(code);
    }
    // 父进程在构造结束时关闭 writer，否则任务结束后仍然读不到 EOF。
}

ChildProcess::~ChildProcess() { terminate(); }

std::string ChildProcess::read_chunk() {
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

std::optional<int> ChildProcess::exit_code() {
    if (pid_ <= 0) return exit_code_;
    int status = 0;
    const int options = mode_ == Mode::NonBlocking ? WNOHANG : 0;
    pid_t waited;
    do {
        waited = waitpid(pid_, &status, options);
    } while (waited < 0 && errno == EINTR);
    if (waited < 0) fail("waitpid");
    if (waited > 0) {
        pid_ = -1;
        exit_code_ = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
    }
    return exit_code_;
}

void ChildProcess::terminate() noexcept {
    if (pid_ > 0) {
        kill(pid_, SIGKILL);
        while (waitpid(pid_, nullptr, 0) < 0 && errno == EINTR) {}
        pid_ = -1;
        exit_code_ = 124;
    }
}

}  // namespace platform
