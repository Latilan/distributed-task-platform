#include "platform_store.hpp"
#include "task_service.hpp"

#include <mysql.h>
#include <errmsg.h>

#include <algorithm>
#include <cctype>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace p = taskplatform;
namespace platform {
namespace {

const std::string state_with_lease =
    "CASE WHEN state=1 AND lease_until<=UTC_TIMESTAMP(6) THEN 4 ELSE state END";
constexpr char attempt_columns[] =
    "a.id,a.task_id,a.state,a.worker,a.exit_code,OCTET_LENGTH(a.log_bytes),"
    "DATE_FORMAT(a.created_at,'%Y-%m-%dT%H:%i:%s.%fZ'),"
    "DATE_FORMAT(a.started_at,'%Y-%m-%dT%H:%i:%s.%fZ'),"
    "DATE_FORMAT(a.finished_at,'%Y-%m-%dT%H:%i:%s.%fZ')";

using Field = std::optional<std::string>;
using Row = std::vector<Field>;
using Rows = std::vector<Row>;

const std::string& value(const Row& row, std::size_t index) {
    return row.at(index).value();
}

std::uint64_t number(const Row& row, std::size_t index) {
    return std::stoull(value(row, index));
}

std::string decimal(std::uint64_t value) {
    return std::to_string(value);
}

std::string hex_literal(std::string_view bytes) {
    constexpr std::string_view digits = "0123456789abcdef";
    std::string literal = "X'";
    literal.reserve(bytes.size() * 2 + 3);
    for (const unsigned char byte : bytes) {
        literal += digits[byte >> 4];
        literal += digits[byte & 15];
    }
    literal += '\'';
    return literal;
}

std::string sql_text(std::string_view value) {
    return "CONVERT(" + hex_literal(value) + " USING utf8mb4)";
}

class Database {
public:
    explicit Database(const DatabaseConfig& config) : connection_(mysql_init(nullptr), &mysql_close) {
        if (!connection_) throw std::runtime_error("mysql_init failed");
        const unsigned int timeout = 2;
        mysql_options(connection_.get(), MYSQL_OPT_CONNECT_TIMEOUT, &timeout);
        mysql_options(connection_.get(), MYSQL_OPT_READ_TIMEOUT, &timeout);
        mysql_options(connection_.get(), MYSQL_OPT_WRITE_TIMEOUT, &timeout);
        mysql_options(connection_.get(), MYSQL_SET_CHARSET_NAME, "utf8mb4");
        if (!mysql_real_connect(connection_.get(), config.host.c_str(), config.user.c_str(), config.password.c_str(),
                                config.database.c_str(), config.port,
                                config.socket_path.empty() ? nullptr : config.socket_path.c_str(), 0)) {
            fail("connect to MySQL");
        }
        execute("SET time_zone = '+00:00'");
        execute("SET SESSION innodb_lock_wait_timeout = 2");
        execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED");
    }

    void execute(const std::string& sql) {
        if (mysql_real_query(connection_.get(), sql.data(), sql.size()) != 0) fail("MySQL query");
    }

    Rows query(const std::string& sql) {
        execute(sql);
        const std::unique_ptr<MYSQL_RES, decltype(&mysql_free_result)> result(
            mysql_store_result(connection_.get()), &mysql_free_result);
        if (!result) fail("read MySQL result");
        Rows rows;
        while (MYSQL_ROW fields = mysql_fetch_row(result.get())) {
            const auto* lengths = mysql_fetch_lengths(result.get());
            Row row;
            const auto width = mysql_num_fields(result.get());
            row.reserve(width);
            for (unsigned int index = 0; index < width; ++index) {
                if (fields[index]) row.emplace_back(std::string(fields[index], lengths[index]));
                else row.emplace_back(std::nullopt);
            }
            rows.push_back(std::move(row));
        }
        return rows;
    }

    std::uint64_t insert_id() const { return mysql_insert_id(connection_.get()); }
    bool healthy() { return !disconnected_ && mysql_ping(connection_.get()) == 0; }
    void discard() noexcept { disconnected_ = true; }

private:
    [[noreturn]] void fail(const char* action) {
        const auto code = mysql_errno(connection_.get());
        if (code == CR_SERVER_GONE_ERROR || code == CR_SERVER_LOST || code == CR_SERVER_LOST_EXTENDED) {
            disconnected_ = true;
        }
        throw std::runtime_error(std::string(action) + ": " + mysql_error(connection_.get()));
    }
    std::unique_ptr<MYSQL, decltype(&mysql_close)> connection_;
    bool disconnected_ = false;
};

class Transaction {
public:
    explicit Transaction(Database& db) : db_(db) { db_.execute("START TRANSACTION"); }
    ~Transaction() {
        if (active_) {
            try { db_.execute("ROLLBACK"); } catch (...) { db_.discard(); }
        }
    }
    void commit() {
        db_.execute("COMMIT");
        active_ = false;
    }
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;

private:
    Database& db_;
    bool active_ = true;
};

void describe_attempt(p::Attempt& attempt, const Row& row, std::size_t from = 0) {
    attempt.set_id(number(row, from));
    attempt.set_task_id(number(row, from + 1));
    attempt.set_state(static_cast<p::State>(number(row, from + 2)));
    if (row.at(from + 3)) attempt.set_worker(value(row, from + 3));
    if (row.at(from + 4)) attempt.set_exit_code(std::stoi(value(row, from + 4)));
    attempt.set_log_size(number(row, from + 5));
    attempt.set_queued_at_utc(value(row, from + 6));
    if (row.at(from + 7)) attempt.set_started_at_utc(value(row, from + 7));
    if (row.at(from + 8)) attempt.set_finished_at_utc(value(row, from + 8));
    if (attempt.state() == p::UNKNOWN) attempt.set_end_reason(p::LEASE_EXPIRED);
    else if (attempt.has_exit_code()) attempt.set_end_reason(p::PROCESS_EXITED);
}

class StoreSession {
public:
    StoreSession(const DatabaseConfig& configuration, unsigned int lease_seconds)
        : configuration_(configuration), db_(configuration_),
          lease_until_("DATE_ADD(UTC_TIMESTAMP(6), INTERVAL " + decimal(lease_seconds) + " SECOND)"),
          active_after_("DATE_SUB(UTC_TIMESTAMP(6), INTERVAL " + decimal(lease_seconds) + " SECOND)") {}

    p::Reply handle(const p::Request& request) {
        if (request.op() == p::ECHO) return echo_reply(request);
        // 只在下一次请求开始前重连。事务中途断线时不能在新会话继续执行或重放提交。
        if (!db_.healthy()) db_ = Database(configuration_);
        expire_attempts();
        switch (request.op()) {
        case p::SUBMIT: return submit(request);
        case p::CLAIM: return claim(request);
        case p::HEARTBEAT: return heartbeat(request);
        case p::APPEND_LOG: return append_log(request);
        case p::FINISH: return finish(request);
        case p::STATUS: return status(request.task_id());
        case p::WATCH: return status(request.task_id());
        case p::LOGS: return logs(request);
        case p::RETRY: return retry(request.task_id());
        case p::COMMENT: return comment(request);
        case p::COMMENTS: return comments(request);
        case p::EVENTS: return events(request);
        case p::LIST: return list();
        case p::WORKERS: return workers();
        case p::DRAIN: return set_draining(request.worker(), true);
        case p::RESUME: return set_draining(request.worker(), false);
        default: return response(p::INVALID, "unknown operation");
        }
    }

private:
    const DatabaseConfig configuration_;
    Database db_;
    const std::string lease_until_;
    const std::string active_after_;

    void expire_attempts() {
        // Scanning the expiry index FOR UPDATE takes secondary locks before the
        // primary record, opposite to FINISH. Discover without locks, then use
        // the primary key first and recheck the lease in the same UPDATE.
        const auto expired = db_.query("SELECT id FROM attempts "
                                       "WHERE state=1 AND lease_until<=UTC_TIMESTAMP(6)");
        for (const auto& row : expired) {
            db_.execute("UPDATE attempts FORCE INDEX (PRIMARY) SET state=4,"
                        "finished_at=UTC_TIMESTAMP(6),lease_until=NULL WHERE id=" + decimal(number(row, 0)) +
                        " AND state=1 AND lease_until<=UTC_TIMESTAMP(6)");
        }
    }

    std::uint64_t insert_attempt(std::uint64_t task) {
        db_.execute("INSERT INTO attempts(task_id,log_bytes) VALUES(" + decimal(task) + ",X'')");
        return db_.insert_id();
    }

    p::Reply submit(const p::Request& request) {
        if ((request.template_name() != "rpc-regression" && request.template_name() != "rpc-soak") ||
            !valid_name(request.environment())) {
            return response(p::INVALID, "choose rpc-regression or rpc-soak and a valid environment label");
        }
        Transaction transaction(db_);
        db_.execute("INSERT INTO tasks(template_name,environment) VALUES(" +
                    sql_text(request.template_name()) + "," + sql_text(request.environment()) + ")");
        const auto task_id = db_.insert_id();
        const auto attempt_id = insert_attempt(task_id);
        transaction.commit();
        return attempt_reply(task_id, attempt_id);
    }

    p::Reply retry(std::uint64_t task_id) {
        Transaction transaction(db_);
        const auto task = db_.query("SELECT id FROM tasks WHERE id=" + decimal(task_id) + " FOR UPDATE");
        if (task.empty()) return response(p::NOT_FOUND, "task does not exist");
        const auto rows = db_.query("SELECT state FROM attempts WHERE task_id=" + decimal(task_id) +
                                    " ORDER BY id DESC LIMIT 1 FOR UPDATE");
        const auto state = number(rows.at(0), 0);
        if (state != p::FAILED && state != p::UNKNOWN) {
            return response(p::CONFLICT, "retry requires a failed or unknown latest attempt");
        }
        const auto id = insert_attempt(task_id);
        transaction.commit();
        return attempt_reply(task_id, id);
    }

    static bool valid_worker(const p::Request& request) {
        return valid_name(request.worker()) && valid_name(request.session(), 64);
    }

    static std::string worker_filter(const p::Request& request) {
        return "worker=" + sql_text(request.worker()) + " AND worker_session=" + sql_text(request.session());
    }

    p::Reply set_draining(const std::string& worker, bool draining) {
        if (!valid_name(worker)) return response(p::INVALID, "invalid worker name");
        const auto name = sql_text(worker);
        Transaction transaction(db_);
        // 与 claim 先锁定同一条 Worker 记录，暂停和分配有明确的先后顺序。
        if (db_.query("SELECT name FROM workers WHERE name=" + name + " FOR UPDATE").empty())
            return response(p::NOT_FOUND, "worker has not registered");
        if (draining) {
            db_.execute("INSERT INTO worker_drains(name) VALUES(" + name +
                        ") ON DUPLICATE KEY UPDATE name=worker_drains.name");
        } else {
            db_.execute("DELETE FROM worker_drains WHERE name=" + name);
        }
        transaction.commit();
        return {};
    }

    Rows next_job(const std::string& environment) {
        // A locking JOIN may visit another environment's queue rows before
        // checking the label. Only lock eligible primary keys, in FIFO order.
        std::uint64_t cursor = 0;
        constexpr std::size_t page = 16;
        for (;;) {
            auto candidates = db_.query(
                "SELECT a.id,a.task_id,t.template_name FROM attempts a JOIN tasks t ON t.id=a.task_id "
                "WHERE a.state=0 AND t.environment=" + environment + " AND a.id>" + decimal(cursor) +
                " ORDER BY a.id LIMIT " + decimal(page));
            for (const auto& row : candidates) {
                cursor = number(row, 0);
                auto locked = db_.query("SELECT id FROM attempts WHERE id=" + decimal(cursor) +
                                        " AND state=0 FOR UPDATE SKIP LOCKED");
                if (!locked.empty()) return {row};
            }
            if (candidates.size() < page) return {};
        }
    }

    p::Reply claim(const p::Request& request) {
        if (!valid_worker(request) || !valid_name(request.environment())) {
            return response(p::INVALID, "invalid worker name, session, or environment");
        }
        const auto name = sql_text(request.worker());
        const auto session = sql_text(request.session());
        const auto environment = sql_text(request.environment());
        Transaction transaction(db_);
        db_.execute("INSERT INTO workers(name,session_id,environment,last_seen) VALUES(" + name + "," +
                    session + "," + environment + ",UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE name=workers.name");
        const auto workers = db_.query("SELECT session_id,last_seen>" + active_after_ +
                                       ",environment,EXISTS(SELECT 1 FROM worker_drains WHERE name=" + name +
                                       ") FROM workers WHERE name=" + name + " FOR UPDATE");
        const auto& current = workers.at(0);
        if (value(current, 0) != request.session() && number(current, 1) != 0) {
            return response(p::CONFLICT, "worker name is already in use");
        }
        if (value(current, 0) == request.session() && value(current, 2) != request.environment()) {
            return response(p::CONFLICT, "worker session environment changed");
        }
        db_.execute("UPDATE workers SET session_id=" + session + ",environment=" + environment +
                    ",last_seen=UTC_TIMESTAMP(6) WHERE name=" + name);

        // A claim retried after its reply was lost returns the worker's existing assignment.
        auto rows = db_.query("SELECT a.id,a.task_id,t.template_name FROM attempts a "
                              "JOIN tasks t ON t.id=a.task_id WHERE a.state=1 AND " +
                              worker_filter(request) + " AND a.lease_until>UTC_TIMESTAMP(6)"
                              " ORDER BY a.id LIMIT 1 FOR UPDATE OF a");
        // 暂停只拦截新分配。领取响应丢失后，同一会话仍能拿回已经分配的任务。
        const bool draining = number(current, 3) != 0;
        if (rows.empty() && !draining) rows = next_job(environment);
        if (rows.empty()) {
            transaction.commit();
            return {};
        }
        const auto& row = rows.front();
        db_.execute("UPDATE attempts SET state=1,worker=" + name + ",worker_session=" + session +
                    ",started_at=COALESCE(started_at,UTC_TIMESTAMP(6)),lease_until=" + lease_until_ +
                    " WHERE id=" + decimal(number(row, 0)));
        transaction.commit();
        p::Reply reply = attempt_reply(number(row, 1), number(row, 0));
        reply.set_template_name(value(row, 2));
        return reply;
    }

    Rows owned_attempt(const p::Request& request, const std::string& fields) {
        if (!valid_worker(request) || request.attempt_id() == 0) return {};
        return db_.query("SELECT " + fields + " FROM attempts WHERE id=" + decimal(request.attempt_id()) +
                         " AND " + worker_filter(request) + " FOR UPDATE");
    }

    p::Reply heartbeat(const p::Request& request) {
        if (!valid_worker(request)) return response(p::CONFLICT, "invalid worker identity");
        Transaction transaction(db_);
        // Same lock order as CLAIM. Do not let a superseded session renew.
        if (db_.query("SELECT name FROM workers WHERE name=" + sql_text(request.worker()) +
                      " AND session_id=" + sql_text(request.session()) + " FOR UPDATE").empty())
            return response(p::CONFLICT, "worker session changed");
        const auto rows = owned_attempt(request, state_with_lease);
        if (rows.empty() || number(rows.front(), 0) != p::RUNNING) {
            return response(p::CONFLICT, "attempt is no longer owned and running");
        }
        db_.execute("UPDATE attempts SET lease_until=" + lease_until_ + " WHERE id=" + decimal(request.attempt_id()));
        db_.execute("UPDATE workers SET last_seen=UTC_TIMESTAMP(6) WHERE name=" + sql_text(request.worker()) +
                    " AND session_id=" + sql_text(request.session()));
        transaction.commit();
        return {};
    }

    p::Reply append_log(const p::Request& request) {
        if (request.data().empty() || request.data().size() > max_chunk ||
            request.offset() > max_log - request.data().size()) {
            return response(p::INVALID, "invalid log chunk or maximum log size reached");
        }
        Transaction transaction(db_);
        const auto rows = owned_attempt(request, state_with_lease + ",OCTET_LENGTH(log_bytes)");
        if (rows.empty() || number(rows.front(), 0) != p::RUNNING) {
            return response(p::CONFLICT, "attempt is no longer owned and running");
        }
        const auto current_size = number(rows.front(), 1);
        const auto end = request.offset() + request.data().size();
        const auto attempt_id = decimal(request.attempt_id());
        if (request.offset() == current_size) {
            db_.execute("UPDATE attempts SET log_bytes=CONCAT(log_bytes," + hex_literal(request.data()) +
                        ") WHERE id=" + attempt_id);
        } else if (end <= current_size) {
            const auto prior = db_.query("SELECT SUBSTRING(log_bytes," + decimal(request.offset() + 1) + "," +
                                         decimal(request.data().size()) + ") FROM attempts WHERE id=" + attempt_id);
            if (value(prior.front(), 0) != request.data()) {
                return response(p::CONFLICT, "replayed log bytes differ");
            }
        } else {
            return response(p::CONFLICT, "unexpected log offset");
        }
        transaction.commit();
        p::Reply reply;
        reply.set_offset(end);
        return reply;
    }

    p::Reply finish(const p::Request& request) {
        if (request.exit_code() < 0 || request.exit_code() > 255) {
            return response(p::INVALID, "exit code must be in 0–255");
        }
        Transaction transaction(db_);
        const auto rows = owned_attempt(request, state_with_lease + ",exit_code");
        if (rows.empty()) return response(p::CONFLICT, "attempt is no longer owned");
        const auto& row = rows.front();
        const auto state = number(row, 0);
        if (state == p::RUNNING) {
            const auto result = request.exit_code() == 0 ? p::SUCCEEDED : p::FAILED;
            db_.execute("UPDATE attempts SET state=" + decimal(result) +
                        ",exit_code=" + decimal(static_cast<unsigned int>(request.exit_code())) +
                        ",finished_at=UTC_TIMESTAMP(6),lease_until=NULL WHERE id=" + decimal(request.attempt_id()));
        } else if ((state != p::SUCCEEDED && state != p::FAILED) ||
                   number(row, 1) != static_cast<unsigned int>(request.exit_code())) {
            return response(p::CONFLICT, "late or conflicting result");
        }
        transaction.commit();
        return {};
    }

    p::Reply status(std::uint64_t task_id) {
        const auto tasks = db_.query("SELECT template_name,environment FROM tasks WHERE id=" + decimal(task_id));
        if (tasks.empty()) return response(p::NOT_FOUND, "task does not exist");
        p::Reply reply;
        auto& task = *reply.add_tasks();
        task.set_id(task_id);
        task.set_template_name(value(tasks.front(), 0));
        task.set_environment(value(tasks.front(), 1));
        const auto attempts = db_.query(std::string("SELECT ") + attempt_columns +
                                        " FROM attempts a WHERE a.task_id=" + decimal(task_id) +
                                        " ORDER BY a.id DESC LIMIT 100");
        for (const auto& row : attempts) describe_attempt(*task.add_attempts(), row);
        return reply;
    }

    p::Reply logs(const p::Request& request) {
        if (request.offset() > max_log) return response(p::INVALID, "invalid log offset");
        const auto rows = db_.query("SELECT OCTET_LENGTH(log_bytes),SUBSTRING(log_bytes," +
                                    decimal(request.offset() + 1) + "," + decimal(max_chunk) +
                                    ") FROM attempts WHERE id=" + decimal(request.attempt_id()));
        if (rows.empty()) return response(p::NOT_FOUND, "attempt does not exist");
        if (request.offset() > number(rows.front(), 0)) return response(p::INVALID, "offset past end of log");
        p::Reply reply;
        reply.set_data(value(rows.front(), 1));
        reply.set_offset(request.offset() + reply.data().size());
        return reply;
    }

    p::Reply comment(const p::Request& request) {
        const auto& body = request.comment();
        if (!valid_name(request.author()) || body.empty() || body.size() > 1000 ||
            std::any_of(body.begin(), body.end(), [](unsigned char ch) { return ch < 32 || ch == 127; })) {
            return response(p::INVALID, "comment requires a valid author and 1–1000 bytes of plain text");
        }
        const auto rows = db_.query("SELECT task_id FROM attempts WHERE id=" + decimal(request.attempt_id()));
        if (rows.empty()) {
            return response(p::NOT_FOUND, "attempt does not exist");
        }
        // Serialize event IDs for one task before INSERT, even for a comment on
        // an old attempt. RETRY locks the task first; log/state changes lock the
        // latest attempt. Otherwise an earlier event ID could commit after a cursor.
        Transaction transaction(db_);
        const auto task = decimal(number(rows.front(), 0));
        db_.query("SELECT id FROM tasks WHERE id=" + task + " FOR SHARE");
        db_.query("SELECT id FROM attempts WHERE task_id=" + task + " ORDER BY id DESC LIMIT 1 FOR UPDATE");
        db_.execute("INSERT INTO comments(attempt_id,author,body) VALUES(" + decimal(request.attempt_id()) + "," +
                    sql_text(request.author()) + "," + sql_text(body) + ")");
        p::Reply reply;
        reply.set_offset(db_.insert_id());
        transaction.commit();
        return reply;
    }

    p::Reply comments(const p::Request& request) {
        if (db_.query("SELECT id FROM attempts WHERE id=" + decimal(request.attempt_id())).empty()) {
            return response(p::NOT_FOUND, "attempt does not exist");
        }
        const auto rows = db_.query("SELECT id,author,body,created_at FROM comments WHERE attempt_id=" +
                                    decimal(request.attempt_id()) + " AND id>" + decimal(request.offset()) +
                                    " ORDER BY id LIMIT 50");
        p::Reply reply;
        reply.set_offset(request.offset());
        for (const auto& row : rows) {
            auto& item = *reply.add_comments();
            item.set_id(number(row, 0));
            item.set_attempt_id(request.attempt_id());
            item.set_author(value(row, 1));
            item.set_body(value(row, 2));
            item.set_created_at(value(row, 3));
            reply.set_offset(item.id());
        }
        return reply;
    }

    p::Reply events(const p::Request& request) {
        const auto task = decimal(request.task_id());
        const auto cursor = decimal(request.after_event_id());
        if (request.after_event_id() == 0) {
            if (db_.query("SELECT id FROM tasks WHERE id=" + task).empty())
                return response(p::NOT_FOUND, "task does not exist");
        } else if (db_.query("SELECT id FROM task_events WHERE task_id=" + task + " AND id=" + cursor).empty()) {
            return response(p::INVALID, "event cursor does not belong to this task");
        }

        // Each log append is at most 16 KiB. Leave space for framing and metadata,
        // and read one extra row to detect pagination without a second count query.
        constexpr std::size_t page = 8;
        const auto rows = db_.query(
            "SELECT e.id,e.attempt_id,DATE_FORMAT(e.created_at,'%Y-%m-%dT%H:%i:%s.%fZ'),"
            "e.state,a.worker,a.exit_code,SUBSTRING(a.log_bytes,e.log_start+1,e.log_length),"
            "c.id,c.author,c.body,c.created_at FROM task_events e "
            "JOIN attempts a ON a.id=e.attempt_id LEFT JOIN comments c ON c.id=e.comment_id "
            "WHERE e.task_id=" + task + " AND e.id>" + cursor +
            " ORDER BY e.id LIMIT " + decimal(page + 1));
        p::Reply reply;
        reply.set_more_events(rows.size() > page);
        for (std::size_t i = 0; i < std::min(rows.size(), page); ++i) {
            const auto& row = rows[i];
            auto& event = *reply.add_events();
            event.set_id(number(row, 0));
            event.set_attempt_id(number(row, 1));
            event.set_created_at_utc(value(row, 2));
            if (row[3]) {
                event.set_state(static_cast<p::State>(number(row, 3)));
                if (event.state() != p::QUEUED && row[4]) event.set_worker(value(row, 4));
                if (event.state() == p::SUCCEEDED || event.state() == p::FAILED)
                    event.set_exit_code(std::stoi(value(row, 5)));
            } else if (row[6]) {
                event.set_log_chunk(value(row, 6));
            } else {
                auto& comment = *event.mutable_comment();
                comment.set_id(number(row, 7));
                comment.set_attempt_id(event.attempt_id());
                comment.set_author(value(row, 8));
                comment.set_body(value(row, 9));
                comment.set_created_at(value(row, 10));
            }
        }
        return reply;
    }

    p::Reply list() {
        const auto rows = db_.query(std::string("SELECT t.id,t.template_name,t.environment,") + attempt_columns +
                                    " FROM tasks t JOIN attempts a ON "
                                    "a.id=(SELECT MAX(last.id) FROM attempts last WHERE last.task_id=t.id) "
                                    "ORDER BY t.id DESC LIMIT 50");
        p::Reply reply;
        for (const auto& row : rows) {
            auto& task = *reply.add_tasks();
            task.set_id(number(row, 0));
            task.set_template_name(value(row, 1));
            task.set_environment(value(row, 2));
            describe_attempt(*task.add_attempts(), row, 3);
        }
        return reply;
    }

    p::Reply workers() {
        const auto rows = db_.query("SELECT w.name,w.environment,w.last_seen>" + active_after_ +
                                    ",COALESCE((SELECT MAX(a.id) FROM attempts a WHERE a.worker=w.name AND "
                                    "a.state=1 AND a.worker_session=w.session_id),0),d.name IS NOT NULL "
                                    "FROM workers w LEFT JOIN worker_drains d ON d.name=w.name ORDER BY w.name LIMIT 100");
        p::Reply reply;
        for (const auto& row : rows) {
            auto& worker = *reply.add_workers();
            worker.set_name(value(row, 0));
            worker.set_environment(value(row, 1));
            worker.set_online(number(row, 2) != 0);
            worker.set_attempt_id(number(row, 3));
            worker.set_draining(number(row, 4) != 0);
        }
        return reply;
    }
};

struct MysqlThread {
    MysqlThread() {
        if (mysql_thread_init()) throw std::runtime_error("mysql_thread_init failed");
    }
    ~MysqlThread() { mysql_thread_end(); }
};

}  // namespace

// Each consumer borrows at most one session. No pool mutex is held during SQL.
class PlatformStore::Pool {
public:
    Pool(const DatabaseConfig& config, unsigned int lease, std::size_t size) {
        sessions_.reserve(size);
        for (std::size_t i = 0; i < size; ++i)
            sessions_.push_back(std::make_unique<StoreSession>(config, lease));
    }

    p::Reply handle(const p::Request& request) {
        thread_local MysqlThread mysql_thread;
        std::unique_ptr<StoreSession> session;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (sessions_.empty()) return response(p::INTERNAL, "database pool busy");
            session = std::move(sessions_.back());
            sessions_.pop_back();
        }
        struct ReturnSession {
            Pool& pool;
            std::unique_ptr<StoreSession> session;
            ~ReturnSession() {
                std::lock_guard<std::mutex> lock(pool.mutex_);
                pool.sessions_.push_back(std::move(session));
            }
        } loan{*this, std::move(session)};
        return loan.session->handle(request);
    }

private:
    std::mutex mutex_;
    std::vector<std::unique_ptr<StoreSession>> sessions_;
};

PlatformStore::PlatformStore(const DatabaseConfig& configuration, unsigned int lease_seconds, std::size_t pool_size)
    : pool_(std::make_unique<Pool>(configuration, lease_seconds, pool_size)) {}
PlatformStore::~PlatformStore() = default;

p::Reply PlatformStore::handle(const p::Request& request) {
    return pool_->handle(request);
}

}  // namespace platform
