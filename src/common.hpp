#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "json.hpp"

using json = nlohmann::json;

// ---------------------------------------------------------------------------
// Fatal error helper: every config problem must name the offending field and
// exit non-zero (assignment requirement).
// ---------------------------------------------------------------------------
[[noreturn]] inline void die(const std::string& msg) {
    std::fprintf(stderr, "error: %s\n", msg.c_str());
    std::exit(1);
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------
struct ServerConfig {
    std::string ip;
    int port = 0;
    int server_threads = 0;
    int client_threads = 0;
};

struct BackendConfig {
    std::string ip;
    int port = 0;
};

struct LoadBalancerConfig {
    std::string ip;
    int port = 0;
    int health_interval_ms = 0;
    std::vector<BackendConfig> backends;
};

struct Config {
    ServerConfig server;
    LoadBalancerConfig lb;
    bool has_lb = false;
};

// Pull a required field of a given JSON type out of an object, dying with a
// field-qualified message (e.g. "server.port") if it's absent or mistyped.
inline const json& req_field(const json& obj, const std::string& path,
                              const std::string& key) {
    if (!obj.contains(key)) {
        die("missing required field '" + path + "." + key + "'");
    }
    return obj.at(key);
}

inline std::string req_string(const json& obj, const std::string& path,
                               const std::string& key) {
    const json& v = req_field(obj, path, key);
    if (!v.is_string()) die("field '" + path + "." + key + "' must be a string");
    return v.get<std::string>();
}

inline int req_int(const json& obj, const std::string& path,
                    const std::string& key) {
    const json& v = req_field(obj, path, key);
    if (!v.is_number_integer())
        die("field '" + path + "." + key + "' must be an integer");
    return v.get<int>();
}

// Load config.json and validate the [server] section. If require_lb is set,
// also validate [load_balancer] (used by Part B; Part A only needs [server]
// but we parse defensively so a shared config file doesn't explode).
inline Config load_config(const std::string& path, bool require_lb) {
    std::ifstream in(path);
    if (!in) die("cannot open config file '" + path + "'");

    std::stringstream ss;
    ss << in.rdbuf();

    json j;
    try {
        j = json::parse(ss.str());
    } catch (const std::exception& e) {
        die(std::string("malformed JSON in '") + path + "': " + e.what());
    }

    Config cfg;
    if (!j.contains("server")) die("missing required field 'server'");
    const json& s = j.at("server");
    if (!s.is_object()) die("field 'server' must be an object");

    cfg.server.ip = req_string(s, "server", "ip");
    cfg.server.port = req_int(s, "server", "port");
    cfg.server.server_threads = req_int(s, "server", "server_threads");
    cfg.server.client_threads = req_int(s, "server", "client_threads");

    if (cfg.server.port <= 0 || cfg.server.port > 65535)
        die("field 'server.port' out of range");
    if (cfg.server.server_threads <= 0)
        die("field 'server.server_threads' must be positive");
    if (cfg.server.client_threads <= 0)
        die("field 'server.client_threads' must be positive");

    if (require_lb) {
        if (!j.contains("load_balancer"))
            die("missing required field 'load_balancer'");
        const json& lb = j.at("load_balancer");
        if (!lb.is_object()) die("field 'load_balancer' must be an object");

        cfg.lb.ip = req_string(lb, "load_balancer", "ip");
        cfg.lb.port = req_int(lb, "load_balancer", "port");
        cfg.lb.health_interval_ms =
            req_int(lb, "load_balancer", "health_interval_ms");

        if (!lb.contains("backends"))
            die("missing required field 'load_balancer.backends'");
        const json& backs = lb.at("backends");
        if (!backs.is_array() || backs.size() != 4)
            die("field 'load_balancer.backends' must be an array of exactly 4 entries");

        for (size_t i = 0; i < backs.size(); ++i) {
            std::string p = "load_balancer.backends[" + std::to_string(i) + "]";
            const json& b = backs[i];
            if (!b.is_object()) die("field '" + p + "' must be an object");
            BackendConfig bc;
            bc.ip = req_string(b, p, "ip");
            bc.port = req_int(b, p, "port");
            cfg.lb.backends.push_back(bc);
        }
        cfg.has_lb = true;
    }

    return cfg;
}

// ---------------------------------------------------------------------------
// Time
// ---------------------------------------------------------------------------
inline uint64_t now_ns() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ull +
           static_cast<uint64_t>(ts.tv_nsec);
}

// ---------------------------------------------------------------------------
// Socket helpers
// ---------------------------------------------------------------------------
inline void set_recv_timeout(int fd, int ms) {
    struct timeval tv;
    tv.tv_sec = ms / 1000;
    tv.tv_usec = (ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
}

inline void set_send_timeout(int fd, int ms) {
    struct timeval tv;
    tv.tv_sec = ms / 1000;
    tv.tv_usec = (ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

inline int connect_to(const std::string& ip, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1) {
        close(fd);
        return -1;
    }
    if (connect(fd, (struct sockaddr*)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

// Send exactly buf[0..len) to fd, looping over short writes.
// Returns true on success, false on error/broken connection.
inline bool send_all(int fd, const char* buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, 0);
        if (n <= 0) {
            if (n < 0 && (errno == EINTR)) continue;
            return false;
        }
        sent += static_cast<size_t>(n);
    }
    return true;
}

inline bool send_all(int fd, const std::string& s) {
    return send_all(fd, s.data(), s.size());
}

// Reads exactly n bytes into out, appending. Returns false on EOF/error.
inline bool recv_exact(int fd, std::string& out, size_t n) {
    size_t start = out.size();
    out.resize(start + n);
    size_t got = 0;
    while (got < n) {
        ssize_t r = recv(fd, &out[start + got], n - got, 0);
        if (r <= 0) {
            if (r < 0 && errno == EINTR) continue;
            out.resize(start + got);
            return false;
        }
        got += static_cast<size_t>(r);
    }
    return true;
}

// A tiny buffered line/byte reader over a socket. Used on both the admission
// path (read one header line, keep any extra bytes that arrived with it) and
// by clients reading responses.
class SocketReader {
public:
    explicit SocketReader(int fd) : fd_(fd) {}

    // Reads a line terminated by '\n' (exclusive of the '\n'). Returns false
    // on timeout/EOF/error before a full line was seen.
    bool read_line(std::string& line) {
        line.clear();
        for (;;) {
            size_t nl = buf_.find('\n', pos_);
            if (nl != std::string::npos) {
                line = buf_.substr(pos_, nl - pos_);
                pos_ = nl + 1;
                compact();
                return true;
            }
            char tmp[4096];
            ssize_t n = recv(fd_, tmp, sizeof(tmp), 0);
            if (n <= 0) {
                if (n < 0 && errno == EINTR) continue;
                return false;
            }
            buf_.append(tmp, n);
        }
    }

    // Reads exactly n bytes, first draining anything already buffered.
    bool read_exact(std::string& out, size_t n) {
        out.clear();
        size_t avail = buf_.size() - pos_;
        size_t take = std::min(avail, n);
        out.append(buf_, pos_, take);
        pos_ += take;
        compact();
        if (out.size() == n) return true;
        return recv_exact(fd_, out, n - out.size());
    }

    // Any bytes already read past the current logical position (used to
    // report "leftover" bytes captured alongside a header line).
    bool has_buffered() const { return pos_ < buf_.size(); }

    // Removes and returns whatever is left in the internal buffer (e.g. the
    // start of a PUT body that arrived in the same recv() as the header
    // line). Call this before the SocketReader goes out of scope if the
    // bytes still need to be consumed by whoever handles the rest of the
    // exchange (A17 / framing note).
    std::string take_leftover() {
        std::string rest = buf_.substr(pos_);
        buf_.clear();
        pos_ = 0;
        return rest;
    }

private:
    void compact() {
        if (pos_ > 0 && pos_ == buf_.size()) {
            buf_.clear();
            pos_ = 0;
        }
    }
    int fd_;
    std::string buf_;
    size_t pos_ = 0;
};

// Parses a "VERB rest..." request/response line into tokens split on single
// spaces (filenames are assumed not to contain spaces, consistent with the
// protocol's plain framing).
inline std::vector<std::string> split_ws(const std::string& s) {
    std::vector<std::string> out;
    std::istringstream iss(s);
    std::string tok;
    while (iss >> tok) out.push_back(tok);
    return out;
}

inline bool parse_uint64(const std::string& s, uint64_t& out) {
    if (s.empty()) return false;
    for (char c : s)
        if (!isdigit(static_cast<unsigned char>(c))) return false;
    try {
        out = std::stoull(s);
    } catch (...) {
        return false;
    }
    return true;
}

// A25: filename validation, shared by server (enforced) and client (so a
// user gets a clear local error instead of a round trip).
inline bool filename_is_valid(const std::string& name) {
    if (name.empty()) return false;
    if (name == "." || name == "..") return false;
    if (name.find('/') != std::string::npos) return false;
    return true;
}
