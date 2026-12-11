#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common.hpp"

// ---------------------------------------------------------------------------
enum class Algo { RR, PROBE, INFLIGHT };
static const char* algo_name(Algo a) {
    return a == Algo::RR ? "rr" : a == Algo::PROBE ? "probe" : "inflight";
}

struct Backend {
    std::string ip;
    int port = 0;
    std::string name;                    // "ip:port", used in logs
    std::atomic<bool> healthy{false};    // written by prober (and by --retry ejection)
    std::atomic<int> depth{0};           // last queue depth reported by HEALTH (probe cadence)
    std::atomic<int> inflight{0};        // requests currently being relayed (real time)
    std::atomic<uint64_t> forwarded{0};  // requests whose header was sent to this backend
    std::atomic<uint64_t> completed{0};  // ... that were relayed to completion
    std::atomic<uint64_t> failed{0};     // ... that failed (conn error / short response)
};

static std::vector<std::unique_ptr<Backend>> g_backends;
static Algo g_algo = Algo::RR;
static bool g_retry = false;
static int g_interval_ms = 1000;
static std::atomic<bool> g_stop{false};
static std::atomic<int> g_active{0};

static std::mutex g_sel_mu;       // makes "choose + inflight++" atomic
static size_t g_rotor = 0;        // rotating tie-break start index
static size_t g_rr_next = 0;

static std::mutex g_health_mu, g_req_mu;
static FILE* g_health_log = nullptr;
static FILE* g_req_log = nullptr;

static double wall_s() {
    return std::chrono::duration<double>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}

// ---------------------------------------------------------------------------
// connect() with a bounded wait (SO_SNDTIMEO governs blocking connect on Linux)
// ---------------------------------------------------------------------------
static int connect_timeout(const std::string& ip, int port, int ms) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    set_send_timeout(fd, ms);
    set_recv_timeout(fd, ms);
    struct sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &a.sin_addr) != 1 ||
        connect(fd, (struct sockaddr*)&a, sizeof(a)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

// ---------------------------------------------------------------------------
// Health prober (B7-B10)
// ---------------------------------------------------------------------------
static void log_probe(Backend& b, double ts, bool ok, double rtt_ms, int depth) {
    std::lock_guard<std::mutex> lk(g_health_mu);
    if (!g_health_log) return;
    std::fprintf(g_health_log, "%.3f,%s,%s,%.3f,%d\n", ts, b.name.c_str(),
                 ok ? "healthy" : "down", rtt_ms, depth);
    std::fflush(g_health_log);
}

static void probe_loop(Backend* b) {
    using clock = std::chrono::steady_clock;
    auto next = clock::now();
    while (!g_stop.load()) {
        double ts = wall_s();
        uint64_t t0 = now_ns();
        bool ok = false;
        int depth = -1;

        int fd = connect_timeout(b->ip, b->port, g_interval_ms);
        if (fd >= 0) {
            if (send_all(fd, "HEALTH\n")) {
                SocketReader r(fd);
                std::string line;
                if (r.read_line(line)) {
                    auto tok = split_ws(line);
                    uint64_t d = 0;
                    if (tok.size() == 2 && tok[0] == "OK" && parse_uint64(tok[1], d)) {
                        ok = true;
                        depth = static_cast<int>(d);
                    }
                }
            }
            close(fd);
        }
        double rtt_ms = (now_ns() - t0) / 1e6;
        if (ok && rtt_ms > g_interval_ms) { ok = false; depth = -1; } // reply too late (B7)

        b->healthy.store(ok);
        if (ok) b->depth.store(depth);
        log_probe(*b, ts, ok, rtt_ms, depth);

        next += std::chrono::milliseconds(g_interval_ms);
        while (!g_stop.load() && clock::now() < next)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        if (clock::now() > next + std::chrono::milliseconds(g_interval_ms))
            next = clock::now(); // fell far behind: resync rather than burst-probe
    }
}

// ---------------------------------------------------------------------------
// Backend selection (B11/B12)
// ---------------------------------------------------------------------------
// Returns an index with inflight already incremented, or -1 if none eligible.
static int select_backend(const bool* excluded) {
    std::lock_guard<std::mutex> lk(g_sel_mu);
    const size_t n = g_backends.size();
    int pick = -1;

    if (g_algo == Algo::RR) {
        for (size_t k = 0; k < n; ++k) {
            size_t i = (g_rr_next + k) % n;
            if (g_backends[i]->healthy.load() && !excluded[i]) { pick = (int)i; break; }
        }
        if (pick >= 0) g_rr_next = (pick + 1) % n;
    } else {
        // Collect every eligible backend tied at the minimum key, then choose
        // among the ties round-robin => each tied backend is picked equally often.
        // (An earlier version scanned from a rotating start index and took the
        // first minimum; that is NOT uniform: a tied backend that follows a
        // non-tied one in scan order wins more start positions, e.g. 3 of 4,
        // which skewed shares among identical backends.)
        int cand[16]; int nc = 0; long best = 0;
        for (size_t i = 0; i < n && i < 16; ++i) {
            if (!g_backends[i]->healthy.load() || excluded[i]) continue;
            long key = (g_algo == Algo::PROBE) ? g_backends[i]->depth.load()
                                                : g_backends[i]->inflight.load();
            if (nc == 0 || key < best) { best = key; nc = 0; cand[nc++] = (int)i; }
            else if (key == best) cand[nc++] = (int)i;
        }
        if (nc > 0) pick = cand[g_rotor++ % (size_t)nc];
    }
    if (pick >= 0) g_backends[pick]->inflight.fetch_add(1);
    return pick;
}

// ---------------------------------------------------------------------------
// Per-request log
// ---------------------------------------------------------------------------
static void log_request(const std::string& backend, const std::string& verb,
                        const char* outcome, int attempts, double dur_ms) {
    std::lock_guard<std::mutex> lk(g_req_mu);
    if (!g_req_log) return;
    std::fprintf(g_req_log, "%.3f,%s,%s,%s,%d,%.3f\n", wall_s(), backend.c_str(),
                 verb.c_str(), outcome, attempts, dur_ms);
    std::fflush(g_req_log);
}

// Relay exactly n bytes src -> dst_fd. On failure sets *src_side to say
// whether the read side (true) or the write side (false) broke.
static bool relay_bytes(SocketReader& src, int dst_fd, uint64_t n, bool* src_side) {
    std::string chunk;
    while (n > 0) {
        size_t want = static_cast<size_t>(std::min<uint64_t>(n, 65536));
        if (!src.read_exact(chunk, want)) { *src_side = true; return false; }
        if (!send_all(dst_fd, chunk)) { *src_side = false; return false; }
        n -= want;
    }
    return true;
}

// ---------------------------------------------------------------------------
// Client handler
// ---------------------------------------------------------------------------
static void reply_err(int fd, const std::string& why) { send_all(fd, "ERR " + why + "\n"); }

static void handle_client(int cfd) {
    uint64_t t_start = now_ns();
    set_recv_timeout(cfd, 5000);             // header must arrive promptly
    SocketReader cr(cfd);
    std::string line;
    if (!cr.read_line(line)) { close(cfd); return; }

    auto tok = split_ws(line);
    std::string verb = tok.empty() ? "?" : tok[0];
    uint64_t put_size = 0;
    bool valid = false;
    if (verb == "GET" && tok.size() == 2) valid = true;
    else if (verb == "PUT" && tok.size() == 3 && parse_uint64(tok[2], put_size)) valid = true;

    if (!valid) {
        reply_err(cfd, verb == "HEALTH" ? "HEALTH is not served by the load balancer"
                                         : "malformed or unknown request");
        close(cfd);
        return;
    }
    set_recv_timeout(cfd, 60000);

    const char* outcome = "err_backend_fail";
    std::string used = "-";
    int attempts = 0;
    bool excluded[16] = {false};
    const int max_attempts = g_retry ? (int)g_backends.size() : 1;

    while (attempts < max_attempts) {
        int bi = select_backend(excluded);
        if (bi < 0) {
            reply_err(cfd, "no healthy backend available");
            outcome = "err_no_backend";
            break;
        }
        attempts++;
        Backend& b = *g_backends[bi];
        used = b.name;

        // Failure *before* any response byte reached the client (B6, first clause)
        auto fail_early = [&](const char* why) -> bool {
            b.failed++;
            b.inflight.fetch_sub(1);
            if (g_retry && attempts < max_attempts) {
                b.healthy.store(false);       // eject until the next good probe
                excluded[bi] = true;
                return true;                  // caller retries
            }
            reply_err(cfd, why);
            outcome = "err_backend_fail";
            return false;
        };

        int bfd = connect_timeout(b.ip, b.port, 2000);
        if (bfd < 0) {
            if (fail_early("backend unreachable")) continue;
            break;
        }
        set_recv_timeout(bfd, 30000);
        b.forwarded++;

        SocketReader br(bfd);
        std::string resp;
        if (!send_all(bfd, line + "\n") || !br.read_line(resp)) {
            close(bfd);
            if (fail_early("backend failed before responding")) continue;
            break;
        }

        // ---- from here on, bytes go to the client: failures => close (B6) ----
        auto rtok = split_ws(resp);
        bool is_ok = (rtok.size() >= 1 && rtok[0] == "OK");
        bool finished = false;

        if (!send_all(cfd, resp + "\n")) {
            outcome = "client_gone"; finished = true;
        } else if (!is_ok) {
            outcome = "backend_err";          // legitimate ERR relayed to the client
            finished = true;
        } else if (verb == "GET") {
            uint64_t n = 0;
            if (rtok.size() != 2 || !parse_uint64(rtok[1], n)) {
                outcome = "closed_midstream"; finished = true;
            } else {
                bool src_side = false;
                if (relay_bytes(br, cfd, n, &src_side)) outcome = "ok";
                else outcome = src_side ? "closed_midstream" : "client_gone";
                finished = true;
            }
        } else { // PUT: ack already forwarded; stream body client -> backend
            bool src_side = false;
            if (!relay_bytes(cr, bfd, put_size, &src_side)) {
                outcome = src_side ? "client_gone" : "closed_midstream";
            } else {
                std::string fin;
                if (br.read_line(fin) && send_all(cfd, fin + "\n"))
                    outcome = (split_ws(fin).size() >= 1 && split_ws(fin)[0] == "OK") ? "ok" : "backend_err";
                else
                    outcome = "closed_midstream";
            }
            finished = true;
        }
        close(bfd);
        b.inflight.fetch_sub(1);
        if (!strcmp(outcome, "ok") || !strcmp(outcome, "backend_err")) b.completed++;
        else if (!strcmp(outcome, "closed_midstream")) b.failed++;
        (void)finished;
        break;
    }

    close(cfd); // one request per connection (framing rule)
    log_request(used, verb, outcome, attempts, (now_ns() - t_start) / 1e6);
}

// ---------------------------------------------------------------------------
static void on_signal(int) { g_stop.store(true); }

[[noreturn]] static void usage_die(const std::string& m) {
    std::fprintf(stderr, "error: %s\n", m.c_str());
    std::fprintf(stderr,
        "usage: lb --algo <rr|probe|inflight> [--retry] [--config path] "
        "[--health-log path] [--request-log path]\n");
    std::exit(1);
}

int main(int argc, char** argv) {
    std::string cfg_path = "config.json", health_path = "health.csv", req_path = "lb_requests.csv";
    bool have_algo = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) usage_die("missing value for " + a);
            return argv[++i];
        };
        if (a == "--algo") {
            std::string v = next();
            if (v == "rr") g_algo = Algo::RR;
            else if (v == "probe") g_algo = Algo::PROBE;
            else if (v == "inflight") g_algo = Algo::INFLIGHT;
            else usage_die("--algo must be rr, probe or inflight");
            have_algo = true;
        } else if (a == "--retry") g_retry = true;
        else if (a == "--config") cfg_path = next();
        else if (a == "--health-log") health_path = next();
        else if (a == "--request-log") req_path = next();
        else usage_die("unrecognized argument '" + a + "'");
    }
    if (!have_algo) usage_die("missing required flag --algo");

    Config cfg = load_config(cfg_path, /*require_lb=*/true);
    g_interval_ms = cfg.lb.health_interval_ms > 0 ? cfg.lb.health_interval_ms : 1000;
    for (auto& bc : cfg.lb.backends) {
        auto b = std::make_unique<Backend>();
        b->ip = bc.ip; b->port = bc.port;
        b->name = bc.ip + ":" + std::to_string(bc.port);
        g_backends.push_back(std::move(b));
    }

    g_health_log = std::fopen(health_path.c_str(), "w");
    g_req_log = std::fopen(req_path.c_str(), "w");
    if (!g_health_log || !g_req_log) die("cannot open log files for writing");
    std::fprintf(g_health_log, "timestamp,backend,status,rtt_ms,queue_depth\n");
    std::fprintf(g_req_log, "timestamp,backend,verb,outcome,attempts,duration_ms\n");

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(cfg.lb.port);
    if (inet_pton(AF_INET, cfg.lb.ip.c_str(), &addr.sin_addr) != 1)
        die("invalid load_balancer.ip '" + cfg.lb.ip + "'");
    if (bind(lfd, (struct sockaddr*)&addr, sizeof(addr)) != 0)
        die("bind() failed on " + cfg.lb.ip + ":" + std::to_string(cfg.lb.port) + ": " + std::strerror(errno));
    if (listen(lfd, 512) != 0) die("listen() failed");

    std::fprintf(stderr, "lb: listening on %s:%d algo=%s retry=%s health_interval=%dms backends=%zu\n",
                 cfg.lb.ip.c_str(), cfg.lb.port, algo_name(g_algo), g_retry ? "on" : "off",
                 g_interval_ms, g_backends.size());

    std::vector<std::thread> probers;
    for (auto& b : g_backends) probers.emplace_back(probe_loop, b.get());

    while (!g_stop.load()) {
        fd_set rf; FD_ZERO(&rf); FD_SET(lfd, &rf);
        struct timeval tv{0, 200000};
        int rv = select(lfd + 1, &rf, nullptr, nullptr, &tv);
        if (rv < 0) { if (errno == EINTR) continue; break; }
        if (rv == 0) continue;
        int cfd = accept(lfd, nullptr, nullptr);
        if (cfd < 0) continue;
        g_active++;                           // count before the thread starts, so drain can't miss it
        std::thread([cfd] { handle_client(cfd); g_active--; }).detach();
    }
    close(lfd);

    // B5: let exchanges in flight complete, then report.
    while (g_active.load() > 0) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    for (auto& t : probers) t.join();

    std::fprintf(stderr, "lb: shutdown complete. per-backend forwarded counts:\n");
    uint64_t total = 0;
    for (auto& b : g_backends) {
        std::fprintf(stderr, "  %-16s forwarded=%llu completed=%llu failed=%llu\n", b->name.c_str(),
                     (unsigned long long)b->forwarded.load(), (unsigned long long)b->completed.load(),
                     (unsigned long long)b->failed.load());
        total += b->forwarded.load();
    }
    std::fprintf(stderr, "  total forwarded=%llu\n", (unsigned long long)total);
    std::fclose(g_health_log);
    std::fclose(g_req_log);
    return 0;
}
