#include "rpc.hpp"
#include "network_buffer.hpp"

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <vector>

namespace platform {
namespace {

namespace p = taskplatform;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
constexpr auto connection_timeout = 4s;
constexpr auto deferred_timeout = 1200ms;
constexpr auto deferred_interval = 180ms;
constexpr std::size_t max_connections_per_loop = 128;
constexpr std::size_t max_jobs = 128;
constexpr std::uint64_t wake_key = 0, listener_key = 1;

[[noreturn]] void fail(const char* action) {
    throw std::system_error(errno, std::generic_category(), action);
}

p::Reply error(p::Outcome code, const char* message) {
    p::Reply reply;
    reply.set_outcome(code);
    reply.set_message(message);
    return reply;
}

class IoLoop;

struct Job {
    IoLoop* owner;
    std::uint64_t key;
    std::weak_ptr<const p::Request> request;
    bool expired;
    Clock::time_point deadline;
};

// All business threads pull work from this bounded queue.
class DispatchQueue {
public:
    bool submit(Job job) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (jobs_.size() >= max_jobs) return false;
        jobs_.push_back(std::move(job));
        ready_.notify_one();
        return true;
    }

    std::optional<Job> take() {
        std::unique_lock<std::mutex> lock(mutex_);
        ready_.wait_for(lock, 50ms, [&] { return !jobs_.empty() || failure_; });
        if (failure_) std::rethrow_exception(failure_);
        if (jobs_.empty()) return std::nullopt;
        auto job = std::move(jobs_.front());
        jobs_.pop_front();
        return job;
    }

    void report_failure() {
        std::lock_guard<std::mutex> lock(mutex_);
        failure_ = std::current_exception();
        ready_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<Job> jobs_;
    std::exception_ptr failure_;
};

enum class Phase { Reading, Processing, Deferred, Writing };

struct Connection {
    explicit Connection(Socket fd) : socket(std::move(fd)) {}
    Socket socket;
    NetworkBuffer input{sizeof(std::uint32_t) + max_frame_size};
    std::shared_ptr<const p::Request> request;
    std::string output;
    std::size_t sent = 0;
    Phase phase = Phase::Reading;
    std::uint32_t interest = EPOLLIN;
    Clock::time_point deadline = Clock::now() + connection_timeout;
    Clock::time_point wait_until{};
    Clock::time_point next_check{};
};

struct Completion {
    std::uint64_t key;
    std::optional<p::Reply> reply;
};

using Loops = std::vector<std::unique_ptr<IoLoop>>;

class IoLoop {
public:
    IoLoop(DispatchQueue& jobs, const RpcServer::Handler& echo)
        : jobs_(jobs), echo_(echo), epoll_(epoll_create1(EPOLL_CLOEXEC)),
          wake_(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)) {
        if (epoll_.get() < 0 || wake_.get() < 0) fail("create reactor");
        watch(EPOLL_CTL_ADD, wake_.get(), EPOLLIN, wake_key);
    }

    void complete(std::uint64_t key, std::optional<p::Reply> reply) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            completed_.push_back({key, std::move(reply)});
        }
        wake();
    }

    void run(const std::atomic<bool>& done, int listener, const Loops& loops) {
        // Loop zero doubles as the acceptor. Every connection has just one I/O owner.
        if (listener >= 0) watch(EPOLL_CTL_ADD, listener, EPOLLIN, listener_key);
        std::array<epoll_event, 64> events{};
        while (!done.load()) {
            const int count = epoll_wait(epoll_.get(), events.data(), events.size(), 50);
            if (count < 0 && errno == EINTR) continue;
            if (count < 0) fail("epoll_wait");
            for (int i = 0; i < count; ++i) {
                const auto key = events[i].data.u64;
                if (key == listener_key) accept_batch(listener, loops);
                else if (key == wake_key) drain();
                else on_socket(key, events[i].events);
            }
            if (accept_paused_ && Clock::now() >= resume_accept_) {
                watch(EPOLL_CTL_ADD, listener, EPOLLIN, listener_key);
                accept_paused_ = false;
            }
            tick();
        }
    }

private:
    DispatchQueue& jobs_;
    const RpcServer::Handler& echo_;
    Socket epoll_, wake_;
    std::mutex mutex_;
    std::deque<Socket> incoming_;
    std::deque<Completion> completed_;
    std::atomic<std::size_t> load_{0};
    std::size_t next_loop_ = 0;
    bool accept_paused_ = false;
    Clock::time_point resume_accept_{};
    std::uint64_t next_key_ = 2;
    std::unordered_map<std::uint64_t, Connection> connections_;

    void watch(int op, int fd, std::uint32_t events, std::uint64_t key) {
        epoll_event event{};
        event.events = events;
        event.data.u64 = key;
        if (epoll_ctl(epoll_.get(), op, fd, &event) < 0) fail("epoll_ctl");
    }

    void wake() {
        const std::uint64_t one = 1;
        while (write(wake_.get(), &one, sizeof(one)) < 0) {
            if (errno == EAGAIN) return; // a wakeup is already pending
            if (errno != EINTR) fail("eventfd write");
        }
    }

    void accept_batch(int listener, const Loops& loops) {
        for (int n = 0; n < 64; ++n) {
            Socket fd(accept4(listener, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
            if (fd.get() < 0) {
                if (errno == EINTR || errno == ECONNABORTED) continue;
                if (errno == EAGAIN) return;
                if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
                    // Pause the level-triggered listener without stalling active sockets.
                    watch(EPOLL_CTL_DEL, listener, 0, listener_key);
                    accept_paused_ = true;
                    resume_accept_ = Clock::now() + 100ms;
                    return;
                }
                fail("accept4");
            }
            // The only producer is the acceptor. A full cluster closes excess sockets.
            for (std::size_t i = 0; i < loops.size(); ++i) {
                auto& owner = *loops[next_loop_++ % loops.size()];
                if (owner.load_ >= max_connections_per_loop) continue;
                ++owner.load_;
                if (&owner == this) {
                    attach(std::move(fd));
                } else {
                    {
                        std::lock_guard<std::mutex> lock(owner.mutex_);
                        owner.incoming_.push_back(std::move(fd));
                    }
                    owner.wake();
                }
                break;
            }
        }
    }

    void attach(Socket fd) {
        const auto key = next_key_++;
        watch(EPOLL_CTL_ADD, fd.get(), EPOLLIN, key);
        connections_.try_emplace(key, std::move(fd));
    }

    void drain() {
        std::uint64_t count;
        while (read(wake_.get(), &count, sizeof(count)) < 0) {
            if (errno == EAGAIN) break;
            if (errno != EINTR) fail("eventfd read");
        }
        std::deque<Socket> incoming;
        std::deque<Completion> completed;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            incoming.swap(incoming_);
            completed.swap(completed_);
        }
        for (auto& fd : incoming) attach(std::move(fd));
        for (auto& result : completed) {
            // Keys never follow a reused fd. Ignore late replies for closed connections.
            auto it = connections_.find(result.key);
            if (it == connections_.end()) continue;
            auto& c = it->second;
            if (Clock::now() >= c.deadline) {
                remove(it);
            } else if (result.reply) {
                prepare(c, *result.reply);
                on_socket(result.key, EPOLLOUT);
            } else {
                c.phase = Phase::Deferred;
                c.next_check = Clock::now() + deferred_interval;
            }
        }
    }

    void remove(decltype(connections_)::iterator it) {
        connections_.erase(it);
        --load_;
    }

    void prepare(Connection& c, const p::Reply& reply) {
        try {
            c.output = frame(reply);
        } catch (const std::length_error&) {
            c.output = frame(error(p::INTERNAL, "response exceeds the frame limit"));
        }
        c.request.reset();
        c.deadline = Clock::now() + connection_timeout;
        c.phase = Phase::Writing;
        c.sent = 0;
    }

    void enqueue(std::uint64_t key, Connection& c) {
        c.phase = Phase::Processing;
        if (!jobs_.submit({this, key, c.request, Clock::now() >= c.wait_until, c.deadline}))
            prepare(c, error(p::INTERNAL, "server busy"));
    }

    bool receive(std::uint64_t key, Connection& c, bool allow_read) {
        constexpr auto header = sizeof(std::uint32_t);
        for (;;) {
            const auto bytes = c.input.readable();
            if (bytes.size() >= header) {
                std::size_t size;
                try {
                    size = frame_size(bytes);
                } catch (const std::length_error&) {
                    return false;
                }
                if (bytes.size() >= header + size) {
                    auto request = std::make_shared<p::Request>();
                    const bool valid = request->ParseFromArray(bytes.data() + header, static_cast<int>(size));
                    c.input.consume(header + size);
                    if (!valid) {
                        prepare(c, error(p::INVALID, "invalid request"));
                    } else if (echo_ && request->op() == p::ECHO) {
                        try {
                            prepare(c, echo_(*request));
                        } catch (const std::exception&) {
                            prepare(c, error(p::INTERNAL, "echo failed"));
                        }
                    } else {
                        c.request = std::move(request);
                        c.wait_until = Clock::now() + deferred_timeout;
                        c.deadline = Clock::now() + connection_timeout;
                        enqueue(key, c);
                    }
                    return true;
                }
            }
            if (!allow_read) return true;
            const auto count = c.input.read_from(c.socket.get());
            if (count < 0 && errno == EINTR) continue;
            if (count < 0 && errno == EAGAIN) return true;
            if (count <= 0) return false;
        }
    }

    void update(std::uint64_t key, Connection& c) {
        std::uint32_t mask = 0;
        if (c.phase == Phase::Reading) mask = EPOLLIN;
        if (c.phase == Phase::Writing) mask = EPOLLOUT;
        if (mask == c.interest) return;
        watch(EPOLL_CTL_MOD, c.socket.get(), mask, key);
        c.interest = mask;
    }

    void on_socket(std::uint64_t key, std::uint32_t events) {
        auto it = connections_.find(key);
        if (it == connections_.end()) return;
        auto& c = it->second;
        if ((events & (EPOLLERR | EPOLLHUP)) || Clock::now() >= c.deadline) return remove(it);
        if (c.phase == Phase::Reading && !receive(key, c, true)) return remove(it);
        // One outstanding reply per connection provides backpressure and FIFO order.
        // Process at most eight buffered frames before giving another socket a turn.
        for (int budget = 8; budget && c.phase == Phase::Writing; --budget) {
            const auto n = send(c.socket.get(), c.output.data() + c.sent, c.output.size() - c.sent, MSG_NOSIGNAL);
            if (n < 0 && (errno == EAGAIN || errno == EINTR)) break;
            if (n <= 0) return remove(it);
            c.sent += static_cast<std::size_t>(n);
            if (c.sent != c.output.size()) break;
            c.output.clear();
            c.phase = Phase::Reading;
            c.deadline = Clock::now() + connection_timeout;
            if (!receive(key, c, false)) return remove(it);
        }
        update(key, c);
    }

    void tick() {
        const auto now = Clock::now();
        for (auto it = connections_.begin(); it != connections_.end();) {
            auto& c = it->second;
            if (now >= c.deadline) {
                remove(it++);
                continue;
            }
            if (c.phase == Phase::Deferred && (now >= c.next_check || now >= c.wait_until)) {
                enqueue(it->first, c);
                update(it->first, c);
            }
            ++it;
        }
    }
};

}  // namespace

void RpcServer::run(const std::atomic<bool>& stop, std::size_t io_threads, Handler echo, std::size_t consumers) {
    if (!io_threads || io_threads > 16) throw std::invalid_argument("io threads must be 1–16");
    if (!consumers || consumers > 32) throw std::invalid_argument("consumers must be 1–32");
    DispatchQueue jobs;
    Loops loops;
    for (std::size_t i = 0; i < io_threads; ++i) loops.push_back(std::make_unique<IoLoop>(jobs, echo));
    std::atomic<bool> done{false};
    std::vector<std::thread> threads;
    auto shutdown = [&] {
        done = true;
        for (auto& thread : threads) thread.join();
    };
    auto consume = [&] {
        while (!done && !stop.load()) {
            auto job = jobs.take();
            if (!job || Clock::now() >= job->deadline) continue;
            auto request = job->request.lock();
            if (!request) continue;
            std::optional<p::Reply> reply;
            try {
                reply = handler_(*request, job->expired);
                if (!reply && job->expired) reply = error(p::INTERNAL, "deferred request timed out");
            } catch (const std::exception& ex) {
                std::cerr << "Request failed: " << ex.what() << '\n';
                reply = error(p::INTERNAL, "server could not complete the request");
            }
            job->owner->complete(job->key, std::move(reply));
        }
    };
    auto launch = [&](auto fn) {
        threads.emplace_back([&, fn] {
            try {
                fn();
            } catch (...) {
                jobs.report_failure();
            }
        });
    };
    try {
        for (std::size_t i = 0; i < io_threads; ++i)
            launch([&, i] { loops[i]->run(done, i == 0 ? listener_.get() : -1, loops); });
        for (std::size_t i = 1; i < consumers; ++i) launch(consume);
        consume();
    } catch (...) {
        shutdown();
        throw;
    }
    shutdown();
}

}  // namespace platform
