#include "rpc.hpp"
#include "task_feed.hpp"

#include <iostream>
#include <stdexcept>
#include <string_view>

namespace p = taskplatform;

namespace {

constexpr char usage[] =
    "usage: taskctl <IPv4> <port> <command> [args]\n"
    "  submit <environment> [rpc-regression|rpc-soak] | list | status <task-id> | retry <task-id>\n"
    "  workers | drain <worker> | resume <worker>\n"
    "  watch <task-id>        | logs <attempt-id>\n"
    "  events <task-id> [after-event-id] | follow <task-id> [after-event-id]\n"
    "  chat <task-id> <author>\n"
    "  comment <attempt-id> <author> \"text\" | comments <attempt-id>\n";

p::Reply invoke(const platform::RpcClient& client, const p::Request& request) {
    auto reply = client.call(request);
    platform::require_success(reply);
    return reply;
}

void print_end_reason(std::ostream& output, p::AttemptEndReason reason) {
    if (reason == p::END_REASON_UNSPECIFIED) return;
    output << " end_reason=" << p::AttemptEndReason_Name(reason);
    if (reason == p::LEASE_EXPIRED) output << " (worker heartbeat expired; result unknown)";
}

bool stream_logs(const platform::RpcClient& client, std::uint64_t attempt, std::uint64_t& offset) {
    p::Request request;
    request.set_op(p::LOGS);
    request.set_attempt_id(attempt);
    request.set_offset(offset);
    const auto reply = invoke(client, request);
    if (reply.offset() <= offset) return false;
    std::cout.write(reply.data().data(), static_cast<std::streamsize>(reply.data().size())).flush();
    offset = reply.offset();
    return true;
}

void watch(const platform::RpcClient& client, std::uint64_t task_id) {
    std::uint64_t offset = 0;
    std::uint64_t attempt_id = 0;
    p::State state = p::QUEUED;
    for (;;) {
        p::Request subscription;
        subscription.set_op(p::WATCH);
        subscription.set_task_id(task_id);
        subscription.set_attempt_id(attempt_id);
        subscription.set_offset(offset);
        if (attempt_id != 0) subscription.set_known_state(state);
        const auto reply = invoke(client, subscription);
        const auto& attempt = reply.tasks(0).attempts(0);
        if (attempt.id() != attempt_id || attempt.state() != state) {
            if (attempt.id() != attempt_id) offset = 0;
            attempt_id = attempt.id();
            state = attempt.state();
            std::cerr << "task=" << task_id << " attempt=" << attempt_id << " state=" << p::State_Name(state)
                      << " worker=" << (attempt.worker().empty() ? "-" : attempt.worker());
            print_end_reason(std::cerr, attempt.end_reason());
            std::cerr << '\n';
        }
        while (stream_logs(client, attempt_id, offset)) {}
        // The returned status precedes the log read. Terminal state guarantees no more writes.
        if (state == p::SUCCEEDED || state == p::FAILED || state == p::UNKNOWN) return;
    }
}

void print_attempt(const p::Attempt& attempt, bool show_timeline) {
    std::cout << " attempt=" << attempt.id() << " state=" << p::State_Name(attempt.state());
    if (!attempt.worker().empty()) std::cout << " worker=" << attempt.worker();
    if (attempt.has_exit_code()) std::cout << " exit=" << attempt.exit_code();
    std::cout << " log_bytes=" << attempt.log_size() << '\n';
    if (!show_timeline || attempt.queued_at_utc().empty()) return;
    std::cout << "  queued=" << attempt.queued_at_utc();
    if (attempt.has_started_at_utc()) std::cout << " started=" << attempt.started_at_utc();
    if (attempt.has_finished_at_utc()) std::cout << " finished=" << attempt.finished_at_utc();
    print_end_reason(std::cout, attempt.end_reason());
    std::cout << '\n';
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc < 4) throw std::invalid_argument(usage);
        const platform::RpcClient client(argv[1], platform::parse_port(argv[2]));
        const std::string_view command = argv[3];
        p::Request request;
        if ((command == "events" || command == "follow") && (argc == 5 || argc == 6)) {
            const auto cursor = argc == 6 && std::string_view(argv[5]) != "0" ? platform::parse_id(argv[5]) : 0;
            platform::read_events(client, platform::parse_id(argv[4]), cursor, command == "follow");
            return 0;
        }
        if (command == "chat" && argc == 6) {
            platform::chat(client, platform::parse_id(argv[4]), argv[5]);
            return 0;
        }
        if (command == "watch" && argc == 5) {
            watch(client, platform::parse_id(argv[4]));
            return 0;
        }
        if (command == "logs" && argc == 5) {
            std::uint64_t offset = 0;
            const auto attempt = platform::parse_id(argv[4]);
            while (stream_logs(client, attempt, offset)) {}
            return 0;
        }
        if (command == "submit" && (argc == 5 || argc == 6)) {
            request.set_op(p::SUBMIT);
            request.set_template_name(argc == 6 ? argv[5] : "rpc-regression");
            request.set_environment(argv[4]);
        } else if ((command == "drain" || command == "resume") && argc == 5) {
            request.set_op(command == "drain" ? p::DRAIN : p::RESUME);
            request.set_worker(argv[4]);
        } else if (command == "status" && argc == 5) {
            request.set_op(p::STATUS);
            request.set_task_id(platform::parse_id(argv[4]));
        } else if (command == "retry" && argc == 5) {
            request.set_op(p::RETRY);
            request.set_task_id(platform::parse_id(argv[4]));
        } else if (command == "comment" && argc == 7) {
            request.set_op(p::COMMENT);
            request.set_attempt_id(platform::parse_id(argv[4]));
            request.set_author(argv[5]);
            request.set_comment(argv[6]);
        } else if (command == "comments" && argc == 5) {
            request.set_op(p::COMMENTS);
            request.set_attempt_id(platform::parse_id(argv[4]));
        } else if (command == "list" && argc == 4) {
            request.set_op(p::LIST);
        } else if (command == "workers" && argc == 4) {
            request.set_op(p::WORKERS);
        } else {
            throw std::invalid_argument(usage);
        }
        auto reply = invoke(client, request);
        if (request.op() == p::DRAIN || request.op() == p::RESUME) {
            std::cout << request.worker() << (request.op() == p::DRAIN ? " draining" : " resumed") << '\n';
        }
        if (reply.task_id() > 0) {
            std::cout << "task=" << reply.task_id() << " attempt=" << reply.attempt_id() << '\n';
        }
        for (const auto& task : reply.tasks()) {
            std::cout << "task=" << task.id() << " template=" << task.template_name() << " environment="
                      << task.environment() << '\n';
            for (const auto& attempt : task.attempts()) print_attempt(attempt, request.op() == p::STATUS);
        }
        if (request.op() == p::COMMENT) std::cout << "comment=" << reply.offset() << '\n';
        while (request.op() == p::COMMENTS) {
            for (const auto& comment : reply.comments()) {
                std::cout << comment.created_at() << " UTC " << comment.author() << ": " << comment.body() << '\n';
            }
            if (reply.comments_size() < 50) break;
            request.set_offset(reply.offset());
            reply = invoke(client, request);
        }
        for (const auto& worker : reply.workers()) {
            std::cout << worker.name() << " environment=" << worker.environment()
                      << (worker.online() ? " online" : " offline");
            if (worker.attempt_id()) std::cout << " attempt=" << worker.attempt_id();
            if (worker.draining()) std::cout << " draining";
            std::cout << '\n';
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
