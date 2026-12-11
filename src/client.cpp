#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common.hpp"

[[noreturn]] static void cli_die(const std::string& msg) {
    std::fprintf(stderr, "error: %s\n", msg.c_str());
    std::exit(1);
}

static std::string basename_of(const std::string& path) {
    size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

// ---------------------------------------------------------------------------
// PUT: upload local file `path` under its basename.
// ---------------------------------------------------------------------------
static bool do_put(const ServerConfig& cfg, const std::string& local_path, bool quiet) {
    std::ifstream in(local_path, std::ios::binary);
    if (!in) { std::fprintf(stderr, "error: cannot open '%s'\n", local_path.c_str()); return false; }
    std::ostringstream ss; ss << in.rdbuf();
    std::string content = ss.str();
    std::string name = basename_of(local_path);
    if (!filename_is_valid(name)) { std::fprintf(stderr, "error: invalid filename '%s'\n", name.c_str()); return false; }

    int fd = connect_to(cfg.ip, cfg.port);
    if (fd < 0) { std::fprintf(stderr, "error: cannot connect to server\n"); return false; }
    set_recv_timeout(fd, 30000);

    std::string hdr = "PUT " + name + " " + std::to_string(content.size()) + "\n";
    if (!send_all(fd, hdr)) { close(fd); return false; }

    SocketReader reader(fd);
    std::string line;
    if (!reader.read_line(line)) { std::fprintf(stderr, "error: no response from server\n"); close(fd); return false; }
    if (line.rfind("OK", 0) != 0) { std::fprintf(stderr, "error: %s\n", line.c_str()); close(fd); return false; }

    if (!send_all(fd, content)) { close(fd); return false; }
    if (!reader.read_line(line)) { std::fprintf(stderr, "error: no final response from server\n"); close(fd); return false; }
    close(fd);
    if (line.rfind("OK", 0) != 0) { std::fprintf(stderr, "error: %s\n", line.c_str()); return false; }
    if (!quiet) std::printf("PUT %s: %s (%zu bytes)\n", name.c_str(), line.c_str(), content.size());
    return true;
}

// ---------------------------------------------------------------------------
// GET: download `name` into the current directory.
// ---------------------------------------------------------------------------
static bool do_get(const ServerConfig& cfg, const std::string& name, bool quiet) {
    if (!filename_is_valid(name)) { std::fprintf(stderr, "error: invalid filename '%s'\n", name.c_str()); return false; }
    int fd = connect_to(cfg.ip, cfg.port);
    if (fd < 0) { std::fprintf(stderr, "error: cannot connect to server\n"); return false; }
    set_recv_timeout(fd, 30000);

    std::string hdr = "GET " + name + "\n";
    if (!send_all(fd, hdr)) { close(fd); return false; }

    SocketReader reader(fd);
    std::string line;
    if (!reader.read_line(line)) { std::fprintf(stderr, "error: no response from server\n"); close(fd); return false; }

    std::vector<std::string> tok = split_ws(line);
    if (tok.size() != 2 || tok[0] != "OK") {
        std::fprintf(stderr, "error: %s\n", line.c_str());
        close(fd);
        return false;
    }
    uint64_t n = 0;
    if (!parse_uint64(tok[1], n)) { std::fprintf(stderr, "error: malformed size in response\n"); close(fd); return false; }

    std::string body;
    if (!reader.read_exact(body, n)) { std::fprintf(stderr, "error: short read from server\n"); close(fd); return false; }
    close(fd);

    std::ofstream out(name, std::ios::binary);
    out.write(body.data(), body.size());
    if (!quiet) std::printf("GET %s: %llu bytes written to ./%s\n", name.c_str(), (unsigned long long)n, name.c_str());
    return true;
}

// ---------------------------------------------------------------------------
// LOAD: closed-loop synthetic workload driver (A4).
// ---------------------------------------------------------------------------
static std::vector<std::string> list_files(const std::string& dir) {
    std::vector<std::string> out;
    DIR* d = opendir(dir.c_str());
    if (!d) cli_die("cannot open workload directory '" + dir + "'");
    struct dirent* ent;
    while ((ent = readdir(d)) != nullptr) {
        std::string name = ent->d_name;
        if (name == "." || name == "..") continue;
        std::string full = dir + "/" + name;
        struct stat st;
        if (stat(full.c_str(), &st) == 0 && S_ISREG(st.st_mode)) out.push_back(name);
    }
    closedir(d);
    if (out.empty()) cli_die("workload directory '" + dir + "' has no files");
    return out;
}

static void do_load(const ServerConfig& cfg, const std::string& workload_dir, uint64_t n_requests) {
    std::vector<std::string> files = list_files(workload_dir);

    // Seed: PUT every workload file once. Not counted in any metric (A4).
    std::fprintf(stderr, "load: seeding %zu files...\n", files.size());
    for (auto& f : files) {
        if (!do_put(cfg, workload_dir + "/" + f, /*quiet=*/true)) {
            cli_die("seeding failed for file '" + f + "'");
        }
    }

    std::atomic<uint64_t> counter{0};
    int nthreads = cfg.client_threads;
    std::fprintf(stderr, "load: issuing %llu requests across %d threads (closed-loop)\n",
                 (unsigned long long)n_requests, nthreads);

    auto worker = [&](int tid) {
        std::mt19937_64 rng(std::random_device{}() ^ (0x9e3779b97f4a7c15ULL * (tid + 1)));
        std::uniform_int_distribution<size_t> file_pick(0, files.size() - 1);
        std::uniform_int_distribution<int> coin(0, 1);
        for (;;) {
            uint64_t i = counter.fetch_add(1);
            if (i >= n_requests) break;
            const std::string& f = files[file_pick(rng)];
            if (coin(rng) == 0) {
                do_get(cfg, f, /*quiet=*/true);
            } else {
                do_put(cfg, workload_dir + "/" + f, /*quiet=*/true);
            }
        }
    };

    std::vector<std::thread> threads;
    for (int t = 0; t < nthreads; ++t) threads.emplace_back(worker, t);
    for (auto& t : threads) t.join();
    std::fprintf(stderr, "load: done. All metrics are in the server's CSV.\n");
}

// ---------------------------------------------------------------------------
int main(int argc, char** argv) {
    if (argc < 3) {
        std::fprintf(stderr,
            "usage:\n"
            "  %s put <local-path>  [--config path]\n"
            "  %s get <name>        [--config path]\n"
            "  %s load <workload-dir> --requests <N> [--config path]\n",
            argv[0], argv[0], argv[0]);
        return 1;
    }
    std::string op = argv[1];
    std::string target = argv[2];
    std::string config_path = "config.json";
    bool have_requests = false;
    uint64_t requests = 0;

    for (int i = 3; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&](const char* name) -> std::string {
            if (i + 1 >= argc) cli_die(std::string("missing value for ") + name);
            return argv[++i];
        };
        if (a == "--config") config_path = next("--config");
        else if (a == "--requests") {
            std::string v = next("--requests");
            if (!parse_uint64(v, requests) || requests == 0) cli_die("--requests must be a positive integer");
            have_requests = true;
        } else cli_die("unrecognized argument '" + a + "'");
    }

    if (op == "load" && !have_requests) cli_die("--requests is required for load");
    if (op != "load" && have_requests) cli_die("--requests is only valid with load");

    Config cfg = load_config(config_path, /*require_lb=*/false);

    if (op == "put") return do_put(cfg.server, target, false) ? 0 : 1;
    if (op == "get") return do_get(cfg.server, target, false) ? 0 : 1;
    if (op == "load") { do_load(cfg.server, target, requests); return 0; }

    cli_die("unknown operation '" + op + "' (expected put, get, or load)");
}
