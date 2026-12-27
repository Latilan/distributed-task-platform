#include "task_feed.hpp"
#include "task_service.hpp"

#include <algorithm>
#include <atomic>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace p = taskplatform;
namespace platform {
namespace {

// Keep one event per line. The existing logs command still returns the raw bytes.
std::string escape_log(std::string_view bytes) {
    constexpr char hex[] = "0123456789abcdef";
    std::string result;
    for (unsigned char c : bytes) {
        if (c == '\n') result += "\\n";
        else if (c == '\\') result += "\\\\";
        else if (c < 32 || c >= 127) {
            result += "\\x";
            result += hex[c >> 4];
            result += hex[c & 15];
        } else result += static_cast<char>(c);
    }
    return result;
}

void display(std::uint64_t task, const p::TaskEvent& event) {
    std::ostringstream line;
    line << "event=" << event.id() << " task=" << task << " attempt=" << event.attempt_id()
         << " " << event.created_at_utc();
    if (event.has_state()) {
        line << " state=" << p::State_Name(event.state());
        if (!event.worker().empty()) line << " worker=" << event.worker();
        if (event.has_exit_code()) line << " exit=" << event.exit_code();
        if (event.state() == p::UNKNOWN) line << " reason=LEASE_EXPIRED";
    } else if (event.has_log_chunk()) {
        line << " log=" << escape_log(event.log_chunk());
    } else if (event.has_comment()) {
        line << " comment=" << event.comment().id() << " [" << event.comment().author() << "] "
             << event.comment().body();
    } else {
        throw std::runtime_error("unknown task event");
    }
    std::cout << line.str() << std::endl;
    if (!std::cout) throw std::runtime_error("cannot write task event");
}

class Feed {
public:
    Feed(const RpcClient& client, std::uint64_t task, std::uint64_t after)
        : client_(client), task_(task), cursor_(after) {}

    // Fetch history before enabling input. Only the reader advances the cursor.
    void history() {
        while (receive(false)) {}
    }

    void follow() {
        using namespace std::chrono_literals;
        auto delay = 250ms;
        while (!stopped) {
            if (receive(true)) {
                delay = 250ms;
            } else {
                std::this_thread::sleep_for(delay);
                delay = std::min(delay * 2, 2000ms);
            }
        }
    }

    std::atomic<bool> stopped{false};
    std::atomic<std::uint64_t> latest_attempt{0};

private:
    // Only the reader uses this connection. Messages use an independent RPC.
    RpcSession client_;
    const std::uint64_t task_;
    std::uint64_t cursor_;

    bool receive(bool wait) {
        p::Request request;
        request.set_op(p::EVENTS);
        request.set_task_id(task_);
        request.set_after_event_id(cursor_);
        request.set_wait_for_events(wait);
        p::Reply reply;
        try {
            reply = client_.call(request);
            if (reply.outcome() == p::INTERNAL) require_success(reply);
        } catch (const std::exception& error) {
            if (!wait) throw;
            std::cerr << "reconnecting after event=" << cursor_ << " (" << error.what() << ")\n";
            return false;
        }
        require_success(reply);
        for (const auto& event : reply.events()) {
            if (event.id() <= cursor_) throw std::runtime_error("non-increasing event ID");
            display(task_, event);
            cursor_ = event.id();
            // A late comment about a previous attempt must not redirect the chat.
            if (event.attempt_id() > latest_attempt.load()) latest_attempt = event.attempt_id();
        }
        return wait || reply.more_events();
    }
};

}  // namespace

void read_events(const RpcClient& client, std::uint64_t task, std::uint64_t after, bool follow) {
    Feed feed(client, task, after);
    feed.history();
    if (follow) feed.follow();
}

void chat(const RpcClient& client, std::uint64_t task, const std::string& author) {
    if (!valid_name(author)) throw std::invalid_argument("invalid author name");
    Feed feed(client, task, 0);
    feed.history();
    if (!feed.latest_attempt) throw std::runtime_error("no attempt to discuss");
    std::cerr << "Chat as " << author << ". Enter a message for the latest displayed attempt, /quit to exit.\n";
    std::thread reader([&] {
        try {
            feed.follow();
        } catch (const std::exception& error) {
            std::cerr << error.what() << " (press Enter to exit)\n";
            feed.stopped = true;
        }
    });
    std::string line;
    while (std::getline(std::cin, line) && !feed.stopped && line != "/quit") {
        if (line.empty()) continue;
        try {
            p::Request request;
            request.set_op(p::COMMENT);
            request.set_attempt_id(feed.latest_attempt.load());
            request.set_author(author);
            request.set_comment(line);
            // Print only the committed event received by the reader. Never retry a write blindly.
            require_success(client.call(request));
        } catch (const std::exception& error) {
            std::cerr << "comment not confirmed: " << error.what() << '\n';
        }
    }
    feed.stopped = true;
    reader.join();
}

}  // namespace platform
