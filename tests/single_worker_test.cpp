#include "single_worker_store.hpp"
#include "task_service.hpp"

#include <iostream>
#include <stdexcept>

namespace p = taskplatform;
using namespace std::chrono_literals;

namespace {

void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

}  // namespace

int main() {
    try {
        platform::SingleWorkerStore store;
        auto now = platform::SingleWorkerStore::Clock::now();
        auto call = [&](const p::Request& request, p::Outcome expected = p::OK) {
            auto reply = store.handle(request, now);
            if (reply.outcome() != expected)
                throw std::runtime_error(p::Operation_Name(request.op()) + " returned " +
                                         p::Outcome_Name(reply.outcome()) + " " + reply.message());
            return reply;
        };
        p::Request submit;
        submit.set_op(p::SUBMIT);
        submit.set_environment("linux");
        submit.set_template_name("unsupported");
        call(submit, p::INVALID);
        submit.set_template_name("rpc-regression");
        submit.set_environment("other");
        const auto skipped = call(submit);
        submit.set_environment("linux");
        const auto first = call(submit);
        const auto second = call(submit);

        p::Request claim;
        claim.set_op(p::CLAIM);
        claim.set_environment("linux");
        claim.set_worker("node");
        claim.set_session("session-1");
        check(call(claim).attempt_id() == first.attempt_id(), "wrong environment or queue order");
        check(call(claim).attempt_id() == first.attempt_id(), "lost claim reply changed assignment");
        auto rival = claim;
        rival.set_session("session-2");
        call(rival, p::CONFLICT);
        rival.set_worker("node-b");
        call(rival, p::CONFLICT);

        auto report = claim;
        report.set_attempt_id(first.attempt_id());
        report.set_op(p::APPEND_LOG);
        report.set_data("a\0b", 3);
        check(call(report).offset() == 3 && call(report).offset() == 3, "log replay failed");
        report.set_data("xyz");
        call(report, p::CONFLICT);
        report.set_offset(4);
        call(report, p::CONFLICT);
        report.set_offset(3);
        report.set_session("session-2");
        call(report, p::CONFLICT);
        report.set_session("session-1");
        call(report);
        auto logs = report;
        logs.set_op(p::LOGS);
        logs.set_offset(0);
        check(call(logs).data() == std::string("a\0bxyz", 6), "binary log mismatch");
        logs.set_offset(7);
        call(logs, p::INVALID);

        report.set_op(p::FINISH);
        report.set_exit_code(17);
        call(report);
        call(report);
        report.set_exit_code(0);
        call(report, p::CONFLICT);
        p::Request status;
        status.set_op(p::STATUS);
        status.set_task_id(first.task_id());
        const auto failed = call(status);
        const auto& attempt = failed.tasks(0).attempts(0);
        check(attempt.state() == p::FAILED && attempt.exit_code() == 17 && attempt.log_size() == 6,
              "failed task result overwritten");
        call(rival, p::CONFLICT);
        check(call(claim).attempt_id() == second.attempt_id(), "worker did not pick next task");

        // Advance logical time instead of sleeping to test renewal and expiry precisely.
        now += 4s;
        report.set_attempt_id(second.attempt_id());
        report.set_op(p::HEARTBEAT);
        call(report);
        now += 4s;
        status.set_task_id(second.task_id());
        check(call(status).tasks(0).attempts(0).state() == p::RUNNING, "heartbeat did not renew lease");
        now += 1s;
        report.set_op(p::FINISH);
        call(report, p::CONFLICT);
        const auto expired = call(status);
        const auto& lost = expired.tasks(0).attempts(0);
        check(lost.state() == p::UNKNOWN && lost.end_reason() == p::LEASE_EXPIRED && !lost.has_exit_code(),
              "lost heartbeat misreported as completion");
        rival.set_environment("other");
        check(call(rival).attempt_id() == skipped.attempt_id(), "expired worker blocked replacement");
        logs.set_offset(3);
        check(call(logs).data() == "xyz", "previous task log was lost after replacement");

        for (int count = 3; count < 64; ++count) call(submit);
        call(submit, p::CONFLICT);
        std::cout << "PASS single-worker ownership, queue, log replay, failure, expiry and capacity\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
