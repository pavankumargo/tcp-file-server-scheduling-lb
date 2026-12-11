#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common.hpp"

// ---------------------------------------------------------------------------
// CLI args
// ---------------------------------------------------------------------------
enum class Policy { FCFS, SJF, RR, DRR };

struct Args {
    Policy sched;
    bool has_quantum = false;
    uint64_t quantum = 0;
    std::string file_dir;
    int p = 1;
    std::string config_path = "config.json";
    std::string metrics_out = "metrics.csv";
};

static void usage_die(const std::string& msg) {
    std::fprintf(stderr, "error: %s\n", msg.c_str());
    std::fprintf(stderr,
        "usage: server --sched <fcfs|sjf|rr|drr> [--quantum <bytes>] "
        "--file <dir> [--p <N>] [--config <path>] [--metrics-out <path>]\n");
    std::exit(1);
}

static Args parse_args(int argc, char** argv) {
    Args a;
    bool have_sched = false, have_file = false;
    std::string sched_str;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&](const char* name) -> std::string {
            if (i + 1 >= argc) usage_die(std::string("missing value for ") + name);
            return argv[++i];
        };
        if (arg == "--sched") { sched_str = next("--sched"); have_sched = true; }
        else if (arg == "--quantum") {
            std::string v = next("--quantum");
            if (!parse_uint64(v, a.quantum) || a.quantum == 0)
                usage_die("--quantum must be a positive integer");
            a.has_quantum = true;
        } else if (arg == "--file") { a.file_dir = next("--file"); have_file = true; }
        else if (arg == "--p") {
            std::string v = next("--p");
            try { a.p = std::stoi(v); } catch (...) { usage_die("--p must be an integer"); }
            if (a.p <= 0) usage_die("--p must be positive");
        } else if (arg == "--config") { a.config_path = next("--config"); }
        else if (arg == "--metrics-out") { a.metrics_out = next("--metrics-out"); }
        else usage_die("unrecognized argument '" + arg + "'");
    }
    if (!have_sched) usage_die("missing required flag --sched");
    if (!have_file) usage_die("missing required flag --file");

    if (sched_str == "fcfs") a.sched = Policy::FCFS;
    else if (sched_str == "sjf") a.sched = Policy::SJF;
    else if (sched_str == "rr") a.sched = Policy::RR;
    else if (sched_str == "drr") a.sched = Policy::DRR;
    else usage_die("--sched must be one of fcfs, sjf, rr, drr");

    bool needs_quantum = (a.sched == Policy::RR || a.sched == Policy::DRR);
    if (needs_quantum && !a.has_quantum)
        usage_die("--quantum is required when --sched is rr or drr");
    if (!needs_quantum && a.has_quantum)
        usage_die("--quantum is rejected when --sched is fcfs or sjf");

    return a;
}

// ---------------------------------------------------------------------------
// Request state (A17: must survive preemption intact)
// ---------------------------------------------------------------------------
struct Request {
    uint64_t id;
    int fd;
    std::string op;        // "GET" or "PUT"
    std::string filename;
    uint64_t bytes;         // declared size: file size (GET) or declared count (PUT)
    uint64_t seq;            // admission sequence, used for SJF tie-break (FIFO among equals)

    // GET state: whole file preloaded into memory (files here are at most a
    // few hundred KB, so this trades a little memory for a much simpler,
    // provably-correct line-boundary scheduler -- see README).
    std::vector<std::string> lines;
    size_t line_idx = 0;

    // PUT state
    std::string leftover;    // bytes already read off the socket, unconsumed
    uint64_t put_remaining = 0;
    FILE* out_file = nullptr;
    std::string tmp_path;    // PUT writes here, then rename()s onto filename atomically

    // scheduling bookkeeping
    uint64_t deficit = 0;
    int rounds = 0;
    uint64_t forfeited_bytes = 0;
    bool started = false;
    bool header_sent = false;

    // timestamps (A18)
    uint64_t arrival_ns = 0;
    uint64_t start_ns = 0;
    uint64_t finish_ns = 0;
};

// ---------------------------------------------------------------------------
// Scheduler: owns the explicit admitted-but-unserved queue and the ordering
// policy over it (A5).
// ---------------------------------------------------------------------------
class Scheduler {
public:
    explicit Scheduler(Policy p) : policy_(p) {}

    void push(Request* r) {
        std::lock_guard<std::mutex> lk(m_);
        insert_locked(r);
        cv_.notify_one();
    }

    // Requeue after a partial (rr/drr) round -- goes to the tail, per A12.
    void requeue(Request* r) {
        std::lock_guard<std::mutex> lk(m_);
        fifo_.push_back(r);
        cv_.notify_one();
    }

    // Blocks until a request is available or the scheduler is shut down and
    // drained. Returns nullptr only once shutdown+drain is complete.
    Request* pop() {
        std::unique_lock<std::mutex> lk(m_);
        cv_.wait(lk, [&] { return !empty_locked() || shutting_down_; });
        if (empty_locked()) return nullptr; // shutdown + drained
        Request* r = remove_front_locked();
        return r;
    }

    void shutdown_when_drained() {
        std::lock_guard<std::mutex> lk(m_);
        shutting_down_ = true;
        cv_.notify_all();
    }

    size_t depth() {
        std::lock_guard<std::mutex> lk(m_);
        return fifo_.size() + sjf_.size();
    }

private:
    bool empty_locked() const { return fifo_.empty() && sjf_.empty(); }

    void insert_locked(Request* r) {
        if (policy_ == Policy::SJF) sjf_.push_back(r);
        else fifo_.push_back(r);
    }

    Request* remove_front_locked() {
        if (policy_ == Policy::SJF) {
            // Smallest declared byte count first; ties broken by arrival
            // order (A11 says nothing about ties, FIFO among equals is the
            // least surprising choice).
            auto best = sjf_.begin();
            for (auto it = sjf_.begin(); it != sjf_.end(); ++it) {
                if ((*it)->bytes < (*best)->bytes ||
                    ((*it)->bytes == (*best)->bytes && (*it)->seq < (*best)->seq))
                    best = it;
            }
            Request* r = *best;
            sjf_.erase(best);
            return r;
        }
        Request* r = fifo_.front();
        fifo_.pop_front();
        return r;
    }

    Policy policy_;
    std::mutex m_;
    std::condition_variable cv_;
    std::deque<Request*> fifo_;       // FCFS, RR, DRR
    std::vector<Request*> sjf_;       // SJF (linear scan; queues here are small)
    bool shutting_down_ = false;
};

// ---------------------------------------------------------------------------
// Globals shared across threads
// ---------------------------------------------------------------------------
static Args g_args;
static std::unique_ptr<Scheduler> g_sched;
static std::atomic<uint64_t> g_next_id{1};
static std::atomic<uint64_t> g_next_seq{1};
static std::atomic<int> g_admissions_in_flight{0};
static std::atomic<bool> g_stop{false};
static uint64_t g_a14_count = 0;
static std::mutex g_a14_mu;

static std::mutex g_metrics_mu;
static std::vector<std::string> g_metrics_rows; // pre-formatted CSV rows

static void record_a14() {
    std::lock_guard<std::mutex> lk(g_a14_mu);
    g_a14_count++;
}

static void record_metrics(const Request& r) {
    std::ostringstream row;
    row << r.id << ',' << r.op << ',' << r.filename << ',' << r.bytes << ','
        << r.rounds << ',' << r.forfeited_bytes << ',' << r.arrival_ns << ','
        << r.start_ns << ',' << r.finish_ns;
    std::lock_guard<std::mutex> lk(g_metrics_mu);
    g_metrics_rows.push_back(row.str());
}

static void write_metrics_csv() {
    std::ofstream out(g_args.metrics_out);
    out << "request_id,op,filename,bytes,rounds,forfeited_bytes,arrival_ns,start_ns,finish_ns\n";
    std::lock_guard<std::mutex> lk(g_metrics_mu);
    for (auto& row : g_metrics_rows) out << row << '\n';
}

// ---------------------------------------------------------------------------
// Filesystem helpers
// ---------------------------------------------------------------------------
static std::string full_path(const std::string& name) {
    return g_args.file_dir + "/" + name;
}

// Split file content into lines including the trailing '\n' where present
// (A6: "a final line with no terminating \n is still a line").
static bool load_lines(const std::string& path, std::vector<std::string>& lines,
                        uint64_t& total_bytes) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return false;
    std::ostringstream ss;
    ss << in.rdbuf();
    std::string content = ss.str();
    total_bytes = content.size();
    size_t start = 0;
    while (start < content.size()) {
        size_t nl = content.find('\n', start);
        if (nl == std::string::npos) {
            lines.push_back(content.substr(start));
            break;
        }
        lines.push_back(content.substr(start, nl - start + 1));
        start = nl + 1;
    }
    return true;
}

// ---------------------------------------------------------------------------
// Serving a single round of a GET (rr/drr) or the whole file (fcfs/sjf,
// signalled by unlimited=true).
// Returns true if the request is now fully served.
// ---------------------------------------------------------------------------
static bool serve_get_round(Request* r, uint64_t allowance, bool unlimited) {
    if (!r->header_sent) {
        std::string hdr = "OK " + std::to_string(r->bytes) + "\n";
        if (!send_all(r->fd, hdr)) {
            r->line_idx = r->lines.size();
            r->finish_ns = now_ns();
            return true;
        }
        r->header_sent = true;
    }

    std::string batch;
    int batch_lines = 0;
    auto flush = [&]() {
        if (!batch.empty()) {
            send_all(r->fd, batch);
            batch.clear();
            batch_lines = 0;
        }
    };

    uint64_t used_this_round = 0;
    while (r->line_idx < r->lines.size()) {
        const std::string& line = r->lines[r->line_idx];
        uint64_t L = line.size();

        if (!unlimited && L > allowance - used_this_round) {
            if (used_this_round == 0) {
                // A14 escape hatch: a single line longer than the whole
                // quantum can never fit any future round under rr either,
                // so send it whole and overrun. Under drr we don't need
                // this (A16): the deficit simply keeps growing.
                if (g_args.sched == Policy::RR) {
                    batch += line;
                    batch_lines++;
                    r->line_idx++;
                    record_a14();
                    used_this_round = allowance; // consumed (and overran)
                    flush();
                    break;
                } else {
                    // drr: fold the whole (unused) allowance into the deficit
                    r->deficit += (allowance - used_this_round);
                    flush();
                    return false; // round ends, nothing sent this round
                }
            } else {
                // Normal mid-round preemption (A13): remainder is forfeited
                // under rr, or retained under drr.
                uint64_t remainder = allowance - used_this_round;
                if (g_args.sched == Policy::RR) r->forfeited_bytes += remainder;
                else r->deficit += remainder;
                flush();
                return false;
            }
        }

        batch += line;
        batch_lines++;
        used_this_round += L;
        r->line_idx++;
        if (batch_lines >= g_args.p) flush();
    }
    flush();

    bool done = (r->line_idx >= r->lines.size());
    if (done) r->finish_ns = now_ns();
    return done;
}

// Reads exactly `n` bytes for a PUT (draining leftover first) and writes
// them to out_file. Returns false on connection error.
static bool put_consume(Request* r, uint64_t n) {
    uint64_t remaining = n;
    if (!r->leftover.empty()) {
        size_t take = std::min<size_t>(r->leftover.size(), remaining);
        std::fwrite(r->leftover.data(), 1, take, r->out_file);
        r->leftover.erase(0, take);
        remaining -= take;
    }
    while (remaining > 0) {
        char buf[65536];
        size_t want = std::min<size_t>(sizeof(buf), remaining);
        ssize_t got = recv(r->fd, buf, want, 0);
        if (got <= 0) {
            if (got < 0 && errno == EINTR) continue;
            return false;
        }
        std::fwrite(buf, 1, static_cast<size_t>(got), r->out_file);
        remaining -= static_cast<uint64_t>(got);
    }
    return true;
}

// Discards a PUT that failed partway through: closes and unlinks the temp
// file so a broken upload never becomes visible to a GET.
static void abort_put(Request* r) {
    if (r->out_file) { std::fclose(r->out_file); r->out_file = nullptr; }
    if (!r->tmp_path.empty()) std::remove(r->tmp_path.c_str());
    r->put_remaining = 0;
    r->finish_ns = now_ns();
}

// Returns true if the PUT is now fully served (successfully or aborted).
static bool serve_put_round(Request* r, uint64_t allowance, bool unlimited) {
    if (!r->header_sent) {
        if (!send_all(r->fd, "OK 0\n")) {
            abort_put(r);
            return true;
        }
        r->header_sent = true;
    }
    uint64_t take = unlimited ? r->put_remaining : std::min(allowance, r->put_remaining);
    bool ok = put_consume(r, take);
    if (!ok) { abort_put(r); return true; }
    r->put_remaining -= take;

    bool done = (r->put_remaining == 0);
    if (done) {
        r->finish_ns = now_ns();
        std::fclose(r->out_file);
        r->out_file = nullptr;
        // Publish atomically so a concurrent GET of the same name never
        // observes a truncated/partial file (rename() is atomic on the
        // same filesystem).
        std::rename(r->tmp_path.c_str(), full_path(r->filename).c_str());
        send_all(r->fd, "OK 0\n");
    }
    return done;
}

// One full round for `r`. Returns true iff the request is complete.
static bool serve_round(Request* r) {
    r->rounds++;
    bool fcfs_like = (g_args.sched == Policy::FCFS || g_args.sched == Policy::SJF);
    uint64_t allowance = 0;
    if (!fcfs_like) {
        allowance = (g_args.sched == Policy::RR) ? g_args.quantum
                                                   : (r->deficit + g_args.quantum);
        r->deficit = 0; // consumed into this round's allowance; re-accrued below on partial use
    }
    if (r->op == "GET") return serve_get_round(r, allowance, fcfs_like);
    else return serve_put_round(r, allowance, fcfs_like);
}

static void worker_loop() {
    for (;;) {
        Request* r = g_sched->pop();
        if (!r) return; // shutdown + drained
        if (!r->started) { r->start_ns = now_ns(); r->started = true; }
        bool done = serve_round(r);
        if (done) {
            close(r->fd);
            record_metrics(*r);
            delete r;
        } else {
            g_sched->requeue(r);
        }
    }
}

// ---------------------------------------------------------------------------
// Admission: parse one request header off a freshly accepted connection.
// ---------------------------------------------------------------------------
static void handle_health(int fd) {
    std::string reply = "OK " + std::to_string(g_sched->depth()) + "\n";
    send_all(fd, reply);
    close(fd);
}

static void reject(int fd, const std::string& reason) {
    send_all(fd, "ERR " + reason + "\n");
    close(fd);
}

static void admit_connection(int fd) {
    g_admissions_in_flight++;
    set_recv_timeout(fd, 5000); // A5: bound header-parse time so a silent client can't stall admission
    SocketReader reader(fd);
    std::string line;
    if (!reader.read_line(line)) {
        close(fd); // client sent nothing / timed out before a header arrived
        g_admissions_in_flight--;
        return;
    }

    std::vector<std::string> tok = split_ws(line);
    if (tok.empty()) {
        reject(fd, "empty request");
    } else if (tok[0] == "HEALTH") {
        handle_health(fd);
    } else if (tok[0] == "GET") {
        if (tok.size() != 2) {
            reject(fd, "malformed GET request");
        } else if (!filename_is_valid(tok[1])) {
            reject(fd, "invalid filename");
        } else {
            std::vector<std::string> lines;
            uint64_t total = 0;
            if (!load_lines(full_path(tok[1]), lines, total)) {
                reject(fd, "no such file");
            } else {
                Request* r = new Request();
                r->id = g_next_id++;
                r->seq = g_next_seq++;
                r->fd = fd;
                r->op = "GET";
                r->filename = tok[1];
                r->bytes = total;
                r->lines = std::move(lines);
                r->arrival_ns = now_ns();
                set_recv_timeout(fd, 60000); // generous timeout for the (idle, for GET) socket
                g_sched->push(r);
            }
        }
    } else if (tok[0] == "PUT") {
        uint64_t sz = 0;
        if (tok.size() != 3 || !parse_uint64(tok[2], sz)) {
            reject(fd, "malformed PUT request");
        } else if (!filename_is_valid(tok[1])) {
            reject(fd, "invalid filename");
        } else {
            uint64_t id = g_next_id++;
            std::string tmp_path = full_path(tok[1]) + ".tmp." + std::to_string(id);
            FILE* f = std::fopen(tmp_path.c_str(), "wb");
            if (!f) {
                reject(fd, "cannot open destination file");
            } else {
                Request* r = new Request();
                r->id = id;
                r->seq = g_next_seq++;
                r->fd = fd;
                r->op = "PUT";
                r->filename = tok[1];
                r->bytes = sz;
                r->put_remaining = sz;
                r->out_file = f;
                r->tmp_path = tmp_path;
                r->arrival_ns = now_ns();
                // Retain any body bytes that rode along with the header
                // read (A17 / framing note) so the worker consumes them
                // first instead of re-reading (and losing) them from the
                // socket.
                r->leftover = reader.take_leftover();
                set_recv_timeout(fd, 60000);
                g_sched->push(r);
            }
        }
    } else {
        reject(fd, "unknown request type");
    }
    g_admissions_in_flight--;
}

// ---------------------------------------------------------------------------
// Signal handling
// ---------------------------------------------------------------------------
static void on_signal(int) { g_stop.store(true); }

// ---------------------------------------------------------------------------
int main(int argc, char** argv) {
    g_args = parse_args(argc, argv);

    struct stat st;
    if (stat(g_args.file_dir.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
        die("--file directory '" + g_args.file_dir + "' does not exist");
    }

    Config cfg = load_config(g_args.config_path, /*require_lb=*/false);
    g_sched = std::make_unique<Scheduler>(g_args.sched);

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) die("socket() failed");
    int one = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(cfg.server.port);
    if (inet_pton(AF_INET, cfg.server.ip.c_str(), &addr.sin_addr) != 1)
        die("invalid server.ip '" + cfg.server.ip + "'");

    if (bind(listen_fd, (struct sockaddr*)&addr, sizeof(addr)) != 0)
        die("bind() failed on " + cfg.server.ip + ":" + std::to_string(cfg.server.port) +
            ": " + std::strerror(errno));
    if (listen(listen_fd, 256) != 0) die("listen() failed");

    static const char* kPolicyNames[] = {"fcfs", "sjf", "rr", "drr"};
    std::fprintf(stderr,
        "server: listening on %s:%d sched=%s threads=%d file=%s p=%d\n",
        cfg.server.ip.c_str(), cfg.server.port, kPolicyNames[(int)g_args.sched],
        cfg.server.server_threads, g_args.file_dir.c_str(), g_args.p);

    std::vector<std::thread> workers;
    for (int i = 0; i < cfg.server.server_threads; ++i)
        workers.emplace_back(worker_loop);

    std::vector<std::thread> admitters;
    std::mutex admitters_mu;

    // Acceptor loop: poll with a timeout so we can notice shutdown requests
    // without blocking forever inside accept().
    while (!g_stop.load()) {
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(listen_fd, &rfds);
        struct timeval tv{0, 200000}; // 200ms
        int rv = select(listen_fd + 1, &rfds, nullptr, nullptr, &tv);
        if (rv < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (rv == 0) continue; // timeout, re-check shutdown flag
        int fd = accept(listen_fd, nullptr, nullptr);
        if (fd < 0) continue;
        {
            std::lock_guard<std::mutex> lk(admitters_mu);
            admitters.emplace_back(admit_connection, fd);
        }
    }
    close(listen_fd);

    // Let any admissions already in flight (connections accepted moments
    // before the signal, per A26) finish parsing and enqueue.
    {
        std::lock_guard<std::mutex> lk(admitters_mu);
        for (auto& t : admitters) t.join();
    }
    while (g_admissions_in_flight.load() > 0) std::this_thread::sleep_for(std::chrono::milliseconds(10));

    // Drain: let workers finish everything already admitted, then stop them.
    g_sched->shutdown_when_drained();
    for (auto& t : workers) t.join();

    write_metrics_csv();

    uint64_t a14;
    { std::lock_guard<std::mutex> lk(g_a14_mu); a14 = g_a14_count; }
    std::fprintf(stderr,
        "server: shutdown complete. %zu requests served, A14 fired %llu times. metrics -> %s\n",
        g_metrics_rows.size(), (unsigned long long)a14, g_args.metrics_out.c_str());
    return 0;
}
