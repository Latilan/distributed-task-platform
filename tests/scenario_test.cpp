#include "rpc.hpp"

#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace p = taskplatform;
using namespace std::chrono_literals;

namespace {

void check(bool condition, const char* explanation) {
    if (!condition) throw std::runtime_error(explanation);
}

p::Request worker_request(p::Operation operation, const p::Request& identity, std::uint64_t attempt = 0) {
    auto request = identity;
    request.set_op(operation);
    request.set_attempt_id(attempt);
    return request;
}

p::Reply successful(const platform::RpcClient& client, const p::Request& request) {
    auto reply = client.call(request);
    platform::require_success(reply);
    return reply;
}

p::Reply status(const platform::RpcClient& client, std::uint64_t task) {
    p::Request request;
    request.set_op(p::STATUS);
    request.set_task_id(task);
    return successful(client, request);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc != 2) throw std::invalid_argument("usage: scenario_test <port>");
        const platform::RpcClient client("127.0.0.1", platform::parse_port(argv[1]));
        p::Request submit;
        submit.set_op(p::SUBMIT);
        submit.set_template_name("rpc-regression");
        submit.set_environment("fault-test");
        const auto job = successful(client, submit);
        const auto queued_reply = status(client, job.task_id());
        const auto& queued = queued_reply.tasks(0).attempts(0);
        check(!queued.queued_at_utc().empty() && queued.queued_at_utc().back() == 'Z' &&
              !queued.has_started_at_utc() && !queued.has_finished_at_utc() &&
              queued.end_reason() == p::END_REASON_UNSPECIFIED, "queued attempt timeline is incorrect");

        p::Request subscribe;
        subscribe.set_op(p::WATCH);
        subscribe.set_task_id(job.task_id());
        subscribe.set_attempt_id(job.attempt_id());
        subscribe.set_known_state(p::QUEUED);
        auto update = std::async(std::launch::async, [&] { return successful(client, subscribe); });
        check(update.wait_for(110ms) == std::future_status::timeout, "subscription returned before a change");

        p::Request alpha;
        alpha.set_op(p::CLAIM);
        alpha.set_worker("probe-a");
        alpha.set_session("session-a");
        alpha.set_environment("fault-test");
        auto bravo = alpha;
        bravo.set_worker("probe-b");
        bravo.set_session("session-b");
        // Release both clients together, each with its own TCP connection.
        std::promise<void> start;
        const auto go = start.get_future().share();
        auto race_left = std::async(std::launch::async, [&] { go.wait(); return successful(client, alpha); });
        auto race_right = std::async(std::launch::async, [&] { go.wait(); return successful(client, bravo); });
        start.set_value();
        const auto left = race_left.get();
        const auto right = race_right.get();
        check(left.attempt_id() || right.attempt_id(), "both clients skipped the only eligible attempt");
        check(!(left.attempt_id() && right.attempt_id()), "both clients received an assignment");
        check((left.attempt_id() ? left : right).attempt_id() == job.attempt_id(), "wrong assignment");
        const auto& winner = left.attempt_id() ? alpha : bravo;
        const auto& other = left.attempt_id() ? bravo : alpha;
        const auto update_reply = update.get();
        const auto& running = update_reply.tasks(0).attempts(0);
        check(running.state() == p::RUNNING && running.has_started_at_utc() &&
              running.started_at_utc() >= queued.queued_at_utc() && !running.has_finished_at_utc() &&
              running.end_reason() == p::END_REASON_UNSPECIFIED, "running attempt timeline is incorrect");
        check(successful(client, winner).attempt_id() == job.attempt_id(), "lost claim reply changed assignment");
        auto duplicate_name = winner;
        duplicate_name.set_session("replacement");
        check(client.call(duplicate_name).outcome() == p::CONFLICT, "active worker name taken over");
        p::Request maintenance;
        maintenance.set_worker(winner.worker());
        maintenance.set_op(p::DRAIN);
        successful(client, maintenance);
        successful(client, maintenance);
        check(successful(client, winner).attempt_id() == job.attempt_id(), "drain lost existing assignment");
        maintenance.set_op(p::RESUME);
        successful(client, maintenance);
        std::cout << "PASS two contenders, one assignment, replayed claim and live status notification\n";

        auto wrong = worker_request(p::HEARTBEAT, other, job.attempt_id());
        check(client.call(wrong).outcome() == p::CONFLICT, "unowned heartbeat accepted");
        successful(client, worker_request(p::HEARTBEAT, winner, job.attempt_id()));
        auto append = worker_request(p::APPEND_LOG, winner, job.attempt_id());
        append.set_data("before disconnect\n");
        const auto log_end = successful(client, append).offset();
        check(successful(client, append).offset() == log_end, "duplicate append changed offset");
        append.set_data("different data");
        check(client.call(append).outcome() == p::CONFLICT, "conflicting log data was accepted");

        const auto deadline = std::chrono::steady_clock::now() + 9s;
        while (status(client, job.task_id()).tasks(0).attempts(0).state() == p::RUNNING &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(100ms);
        }
        check(status(client, job.task_id()).tasks(0).attempts(0).state() == p::UNKNOWN, "lease did not expire safely");

        p::Request retry;
        retry.set_op(p::RETRY);
        retry.set_task_id(job.task_id());
        const auto new_run = successful(client, retry);
        check(new_run.attempt_id() != job.attempt_id(), "retry did not get a new execution ID");
        check(client.call(retry).outcome() == p::CONFLICT, "second retry created a duplicate attempt");
        check(successful(client, other).attempt_id() == new_run.attempt_id(), "retry was not assignable");

        auto late = worker_request(p::FINISH, winner, job.attempt_id());
        late.set_exit_code(0);
        check(client.call(late).outcome() == p::CONFLICT, "expired worker completed an old attempt");
        check(client.call(append).outcome() == p::CONFLICT, "expired worker appended a late log");
        auto stale = worker_request(p::HEARTBEAT, winner, job.attempt_id());
        check(client.call(stale).outcome() == p::CONFLICT, "expired worker renewed a stale lease");
        auto finish = worker_request(p::FINISH, other, new_run.attempt_id());
        finish.set_exit_code(17);
        successful(client, finish);
        successful(client, finish);
        finish.set_exit_code(0);
        check(client.call(finish).outcome() == p::CONFLICT, "terminal result was overwritten");

        const auto result = status(client, job.task_id());
        const auto& task = result.tasks(0);
        check(task.attempts_size() == 2 && task.attempts(0).state() == p::FAILED &&
              task.attempts(0).exit_code() == 17 && task.attempts(1).state() == p::UNKNOWN,
              "unexpected attempt history");
        const auto& failed = task.attempts(0);
        const auto& expired = task.attempts(1);
        check(failed.end_reason() == p::PROCESS_EXITED && failed.has_finished_at_utc() &&
              failed.finished_at_utc() >= failed.started_at_utc() &&
              expired.end_reason() == p::LEASE_EXPIRED && expired.has_finished_at_utc() &&
              expired.finished_at_utc() >= expired.started_at_utc() &&
              failed.queued_at_utc() >= expired.finished_at_utc() && !expired.has_exit_code(),
              "retry or expired attempt timeline is incorrect");
        p::Request logs;
        logs.set_op(p::LOGS);
        logs.set_attempt_id(job.attempt_id());
        check(successful(client, logs).data() == "before disconnect\n", "lost or duplicated log bytes");
        p::Request timeline;
        timeline.set_op(p::EVENTS);
        timeline.set_task_id(job.task_id());
        const auto feed = successful(client, timeline);
        check(feed.events_size() == 7 && !feed.more_events(), "a replay or heartbeat created an event");
        check(feed.events(0).has_state() && feed.events(0).state() == p::QUEUED &&
              feed.events(1).state() == p::RUNNING &&
              feed.events(2).log_chunk() == "before disconnect\n" &&
              feed.events(3).state() == p::UNKNOWN && feed.events(3).attempt_id() == job.attempt_id() &&
              feed.events(4).attempt_id() == new_run.attempt_id() && feed.events(4).state() == p::QUEUED &&
              feed.events(5).state() == p::RUNNING && !feed.events(5).has_exit_code() &&
              feed.events(6).state() == p::FAILED && feed.events(6).exit_code() == 17,
              "event history did not preserve state transitions across retry");
        std::cout << "PASS lost heartbeat => UNKNOWN; retained logs, isolated retry and rejected late result\n";

        // Keep unrelated workers polling while two clients race for a single row.
        for (int i = 0; i < 50; ++i) {
            const auto candidate = successful(client, submit);
            auto racer = std::async(std::launch::async, [&] { return successful(client, alpha); });
            const auto b = successful(client, bravo);
            const auto a = racer.get();
            check(a.attempt_id() || b.attempt_id(), "both contenders skipped the eligible attempt");
            check(!(a.attempt_id() && b.attempt_id()), "both contenders received an assignment");
            const auto& assigned = a.attempt_id() ? a : b;
            check(assigned.attempt_id() == candidate.attempt_id(), "unexpected attempt in race");
            const auto& owner = a.attempt_id() ? alpha : bravo;
            successful(client, worker_request(p::FINISH, owner, assigned.attempt_id()));
        }
        std::cout << "PASS 50 additional claim races, one winner each\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
