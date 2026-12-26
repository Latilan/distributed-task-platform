#pragma once

#include "platform.pb.h"

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace platform {

// One event-loop thread calls handle(). Each task has exactly one attempt.
class SingleWorkerStore {
public:
    using Clock = std::chrono::steady_clock;
    taskplatform::Reply handle(const taskplatform::Request& request, Clock::time_point now = Clock::now());

private:
    struct Record {
        taskplatform::Task task;
        std::string session;
        std::string log;
        taskplatform::Attempt& attempt() { return *task.mutable_attempts(0); }
    };

    std::vector<Record> records_;
    taskplatform::Worker worker_;
    std::string session_;
    Clock::time_point expires_{};

    void expire(Clock::time_point now);
    taskplatform::Reply submit(const taskplatform::Request& request);
    taskplatform::Reply claim(const taskplatform::Request& request, Clock::time_point now);
    taskplatform::Reply report(const taskplatform::Request& request, Record& record, Clock::time_point now);
};

}  // namespace platform
