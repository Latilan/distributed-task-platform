#pragma once

#include "rpc.hpp"

#include <algorithm>

namespace platform {

constexpr std::size_t max_chunk = 16 * 1024;
constexpr std::size_t max_log = 1024 * 1024;

inline bool valid_name(std::string_view name, std::size_t max_length = 48) {
    return !name.empty() && name.size() <= max_length &&
           std::all_of(name.begin(), name.end(), [](unsigned char ch) {
               return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                      (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.';
           });
}

inline taskplatform::Reply response(taskplatform::Outcome outcome, const char* description) {
    taskplatform::Reply reply;
    reply.set_outcome(outcome);
    reply.set_message(description);
    return reply;
}

inline taskplatform::Reply attempt_reply(std::uint64_t task, std::uint64_t attempt) {
    taskplatform::Reply reply;
    reply.set_task_id(task);
    reply.set_attempt_id(attempt);
    return reply;
}

inline taskplatform::Reply echo_reply(const taskplatform::Request& request) {
    if (request.data().size() > 128 * 1024) return response(taskplatform::INVALID, "echo limit is 128 KiB");
    taskplatform::Reply reply;
    reply.set_data(request.data());
    return reply;
}

// Both coordinators defer WATCH until state, attempt or log length changes.
inline RpcServer::DeferredHandler with_watch(RpcServer::Handler handle) {
    return [handle = std::move(handle)](const taskplatform::Request& request, bool timed_out)
        -> std::optional<taskplatform::Reply> {
        auto reply = handle(request);
        if (!succeeded(reply) || timed_out) return reply;
        if (request.op() == taskplatform::EVENTS && request.wait_for_events() && !reply.events_size())
            return std::nullopt;
        if (request.op() != taskplatform::WATCH) return reply;
        const auto& latest = reply.tasks(0).attempts(0);
        if (!request.has_known_state() || request.attempt_id() != latest.id() ||
            request.known_state() != latest.state() || request.offset() != latest.log_size()) return reply;
        return std::nullopt;
    };
}

}  // namespace platform
