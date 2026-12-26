#include "single_worker_store.hpp"
#include "task_service.hpp"

#include <ctime>

namespace p = taskplatform;
namespace platform {
namespace {

constexpr auto lease = std::chrono::seconds(5);
constexpr std::size_t capacity = 64;

std::string utc_now() {
    const auto now = std::time(nullptr);
    std::tm utc{};
    gmtime_r(&now, &utc);
    char text[32]{};
    std::strftime(text, sizeof(text), "%Y-%m-%dT%H:%M:%SZ", &utc);
    return text;
}

}  // namespace

p::Reply SingleWorkerStore::handle(const p::Request& request, Clock::time_point now) {
    if (request.op() == p::ECHO) return echo_reply(request);
    expire(now);
    p::Reply reply;
    switch (request.op()) {
    case p::SUBMIT: return submit(request);
    case p::CLAIM: return claim(request, now);
    case p::WORKERS:
        if (!worker_.name().empty()) *reply.add_workers() = worker_;
        return reply;
    case p::LIST:
        for (auto it = records_.rbegin(); it != records_.rend(); ++it) *reply.add_tasks() = it->task;
        return reply;
    case p::STATUS:
    case p::WATCH:
        if (!request.task_id() || request.task_id() > records_.size())
            return response(p::NOT_FOUND, "task does not exist");
        *reply.add_tasks() = records_[request.task_id() - 1].task;
        return reply;
    case p::LOGS:
    case p::HEARTBEAT:
    case p::APPEND_LOG:
    case p::FINISH: {
        if (!request.attempt_id() || request.attempt_id() > records_.size())
            return response(p::NOT_FOUND, "attempt does not exist");
        auto& record = records_[request.attempt_id() - 1];
        if (request.op() != p::LOGS) return report(request, record, now);
        if (request.offset() > record.log.size()) return response(p::INVALID, "offset past end of log");
        reply.set_data(record.log.substr(request.offset(), max_chunk));
        reply.set_offset(request.offset() + reply.data().size());
        return reply;
    }
    default: return response(p::INVALID, "operation not supported in single-worker mode");
    }
}

p::Reply SingleWorkerStore::submit(const p::Request& request) {
    if (request.template_name() != "rpc-regression" || !valid_name(request.environment()))
        return response(p::INVALID, "choose rpc-regression and a valid environment label");
    if (records_.size() >= capacity)
        return response(p::CONFLICT, "64-task memory limit reached; restart to clear history");

    // 步骤 3 不支持重跑，任务 ID 和执行 ID 都从 1 开始，记录按提交顺序保存。
    const auto id = records_.size() + 1;
    Record record;
    record.task.set_id(id);
    record.task.set_template_name(request.template_name());
    record.task.set_environment(request.environment());
    auto* attempt = record.task.add_attempts();
    attempt->set_id(id);
    attempt->set_task_id(id);
    attempt->set_state(p::QUEUED);
    attempt->set_queued_at_utc(utc_now());
    records_.push_back(std::move(record));
    return attempt_reply(id, id);
}

void SingleWorkerStore::expire(Clock::time_point now) {
    if (!worker_.online() || now < expires_) return;
    if (worker_.attempt_id()) {
        auto& attempt = records_[worker_.attempt_id() - 1].attempt();
        attempt.set_state(p::UNKNOWN);
        attempt.set_end_reason(p::LEASE_EXPIRED);
        attempt.set_finished_at_utc(utc_now());
        worker_.clear_attempt_id();
    }
    worker_.set_online(false);
}

p::Reply SingleWorkerStore::claim(const p::Request& request, Clock::time_point now) {
    if (!valid_name(request.worker()) || !valid_name(request.session(), 64) || !valid_name(request.environment()))
        return response(p::INVALID, "invalid worker name, session, or environment");
    if (worker_.online() && (worker_.name() != request.worker() || session_ != request.session() ||
                             worker_.environment() != request.environment()))
        return response(p::CONFLICT, "single-worker slot is already occupied");

    session_ = request.session();
    worker_.set_name(request.worker());
    worker_.set_environment(request.environment());
    worker_.set_online(true);
    expires_ = now + lease;

    // 领取响应丢失时，原会话重发 CLAIM 仍拿到同一项任务。
    for (auto& record : records_) {
        auto& attempt = record.attempt();
        if (worker_.attempt_id()) {
            if (attempt.id() != worker_.attempt_id()) continue;
        } else {
            if (attempt.state() != p::QUEUED || record.task.environment() != request.environment()) continue;
            attempt.set_state(p::RUNNING);
            attempt.set_started_at_utc(utc_now());
            attempt.set_worker(worker_.name());
            record.session = session_;
            worker_.set_attempt_id(attempt.id());
        }
        auto reply = attempt_reply(record.task.id(), attempt.id());
        reply.set_template_name(record.task.template_name());
        return reply;
    }
    return {};
}

p::Reply SingleWorkerStore::report(const p::Request& request, Record& record, Clock::time_point now) {
    auto& attempt = record.attempt();
    if (record.session.empty() || request.session() != record.session || request.worker() != attempt.worker() ||
        request.environment() != record.task.environment())
        return response(p::CONFLICT, "attempt belongs to another worker session");
    if (attempt.state() != p::RUNNING) {
        if (request.op() == p::FINISH && attempt.has_exit_code() && attempt.exit_code() == request.exit_code())
            return {};
        return response(p::CONFLICT, "attempt is no longer running");
    }
    if (request.op() == p::HEARTBEAT) {
        expires_ = now + lease;
        return {};
    }
    if (request.op() == p::APPEND_LOG) {
        const auto& data = request.data();
        if (data.empty() || data.size() > max_chunk || request.offset() > max_log - data.size())
            return response(p::INVALID, "invalid log chunk or maximum log size reached");
        if (request.offset() == record.log.size()) {
            record.log.append(data);
            attempt.set_log_size(record.log.size());
        } else if (request.offset() > record.log.size() ||
                   record.log.compare(request.offset(), data.size(), data) != 0) {
            return response(p::CONFLICT, "log bytes or offset differ");
        }
        p::Reply reply;
        reply.set_offset(request.offset() + data.size());
        return reply;
    }
    if (request.exit_code() < 0 || request.exit_code() > 255)
        return response(p::INVALID, "exit code must be in 0–255");
    attempt.set_exit_code(request.exit_code());
    attempt.set_state(request.exit_code() == 0 ? p::SUCCEEDED : p::FAILED);
    attempt.set_end_reason(p::PROCESS_EXITED);
    attempt.set_finished_at_utc(utc_now());
    worker_.clear_attempt_id();
    return {};
}

}  // namespace platform
