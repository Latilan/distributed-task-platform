#pragma once

#include "unique_fd.hpp"

#include <optional>
#include <string>
#include <vector>

namespace platform {

class ChildProcess {
public:
    enum class Mode { Blocking, NonBlocking };

    explicit ChildProcess(std::vector<std::string> command, Mode mode = Mode::Blocking);
    ~ChildProcess();
    ChildProcess(const ChildProcess&) = delete;
    ChildProcess& operator=(const ChildProcess&) = delete;

    // In nonblocking mode an empty chunk can also mean no data yet.
    std::string read_chunk();
    bool eof() const noexcept { return eof_; }
    std::optional<int> exit_code();
    void terminate() noexcept;

private:
    Mode mode_;
    UniqueFd read_;
    pid_t pid_ = -1;
    bool eof_ = false;
    std::optional<int> exit_code_;
};

}  // namespace platform
