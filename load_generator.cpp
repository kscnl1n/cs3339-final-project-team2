/*
 * CS3339 Fall 2026 — STUDENT STARTER 
 * ============================================================================
 * PURPOSE
 *   Generate simulated multiplayer traffic to benchmark the companion
 *   game_server.cpp. One simulated player = one nonblocking TCP connection.
 *   A single epoll event loop handles all clients; no thread per player.
 *
 * WHAT IS IMPLEMENTED
 *   CLI parsing and validation; 16-byte request encoding; DNS resolution;
 *   socket/epoll setup; nonblocking player connections; control-socket START;
 *   connection cleanup; basic counters, scheduling data types, percentile helper.
 *
 * WHAT YOU COMPLETE
 *   Nine marked TODO functions: flushing partial sends, scheduling requests,
 *   reassembling responses, validating acknowledgments, reading control replies,
 *   dispatching epoll events, rate pacing, draining ACKs, and writing CSV results.
 *
 * IMPORTANT
 *   This file COMPILES, but a full benchmark WILL NOT RUN until the TODOs are
 *   implemented. The TODO methods deliberately throw std::logic_error instead
 *   of silently producing incorrect experimental measurements.
 *
 * WIRE PROTOCOL (matches game_server.cpp)
 *   Request, 16 bytes:  player_id | sequence | x | y
 *   Response, 16 bytes: player_id | sequence | status | reserved
 *   Each field is a 4-byte unsigned integer in network (big-endian) order.
 *   status = 0 for processed; status = 1 for queue rejection.
 *   TCP bytes can arrive in arbitrary chunks: never assume recv() yields a
 *   complete 16-byte response, or that send() transmits all 16 bytes.
 *
 * BUILD: g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread \
 *            load_generator.cpp -o load_generator
 * HELP:  ./load_generator --help
 *
 * Recommended order: TODO 6 (epoll dispatch), TODO 1–5 (network handling),
 * TODO 7 (pacing), TODO 8 (draining), and TODO 9 (results reporting).
 */

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <iomanip>
#include <iostream>
#include <fstream>
#include <limits>
#include <memory>
#include <netdb.h>
#include <netinet/tcp.h>
#include <queue>
#include <stdexcept>
#include <string>
#include <sys/epoll.h>
#include <sys/syscall.h>
#include <poll.h>
#include <numeric>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <unordered_map>
#include <vector>


 // sets up the clock and frame sizes used throughout the load generator
using Clock = std::chrono::steady_clock;
static constexpr size_t FRAME_SIZE = 16;
static constexpr int MAX_EVENTS = 2048;

// gets the current steady timestamp in nanoseconds for timing requests and responses
static int64_t ns_now() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        Clock::now().time_since_epoch()).count();
}

// reads a four byte number from a network response and converts it to the local byte order
static uint32_t get_u32(const uint8_t *p) {
    uint32_t net; std::memcpy(&net, p, 4); return ntohl(net);
}

// writes a four byte number into a network request in network byte order
static void put_u32(uint8_t *p, uint32_t value) {
    uint32_t net = htonl(value); std::memcpy(p, &net, 4);
}

// builds a player movement request using the player id sequence number and sample coordinates
[[maybe_unused]] static std::array<uint8_t, FRAME_SIZE> encode(uint32_t id, uint32_t seq) {
    std::array<uint8_t, FRAME_SIZE> a{};
    put_u32(a.data(), id); put_u32(a.data() + 4, seq);
    put_u32(a.data() + 8, seq % 10000); put_u32(a.data() + 12, (seq * 3U) % 10000);
    return a;
}

// allows a socket to be used without waiting for each read or write to finish
static void set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        throw std::runtime_error("fcntl failed");
}

// stores the connection settings number of players message rate and benchmark timings
struct Config {
    std::string host = "127.0.0.1";
    std::string token = "local-benchmark";
    std::string csv = "client.csv";
    int port = 9000, control_port = 9001, workers = 4;
    int players = 1000, max_inflight = 32;
    double rate = 60, warmup = 5, duration = 30, drain = 3, stop_wait = 60;
};







// OUTPUT

// prints the command line options that can be used to configure the load generator
static void help() {
    std::cout << "Usage: load_generator [options]\n"
              << "  --host HOST            Server IPv4 address or hostname\n"
              << "  --port N               Game TCP port (default 9000)\n"
              << "  --control-port N       Control TCP port (default port+1)\n"
              << "  --control-token S      Same token as game_server\n"
              << "  --workers N            Server worker count (CSV label only)\n"
              << "  --players N            Number of TCP player connections (default 1000)\n"
              << "  --rate HZ              Messages/second/player (default 60)\n"
              << "  --warmup SEC           Warm-up seconds (default 5)\n"
              << "  --duration SEC         Measurement seconds (default 30)\n"
              << "  --drain SEC            Initial acknowledgment drain (default 3)\n"
              << "  --stop-wait SEC        Extra seconds awaiting server report (default 60)\n"
              << "  --max-inflight N       Max outstanding messages/player (default 32)\n"
              << "  --csv FILE             One-row CSV output (default client.csv)\n";
}

// reads the command line settings and rejects missing or invalid values
static Config parse_args(int argc, char **argv) {
    Config c; bool explicit_control_port = false;
    for (int i = 1; i < argc; ++i) {
        std::string key = argv[i];
        if (key == "--help") { help(); std::exit(0); }
        if (i + 1 >= argc) throw std::runtime_error("Missing value for " + key);
        std::string v = argv[++i];
        if (key == "--host") c.host = v;
        else if (key == "--port") c.port = std::stoi(v);
        else if (key == "--control-port") {c.control_port = std::stoi(v); explicit_control_port = true;}
        else if (key == "--control-token") c.token = v;
        else if (key == "--workers") c.workers = std::stoi(v);
        else if (key == "--players") c.players = std::stoi(v);
        else if (key == "--rate") c.rate = std::stod(v);
        else if (key == "--warmup") c.warmup = std::stod(v);
        else if (key == "--duration") c.duration = std::stod(v);
        else if (key == "--drain") c.drain = std::stod(v);
        else if (key == "--stop-wait") c.stop_wait = std::stod(v);
        else if (key == "--max-inflight") c.max_inflight = std::stoi(v);
        else if (key == "--csv") c.csv = v;
        else throw std::runtime_error("Unknown argument: " + key);
    }
    if (!explicit_control_port) c.control_port = c.port + 1;
    if (!std::isfinite(c.rate) || !std::isfinite(c.duration) ||
        !std::isfinite(c.warmup) || !std::isfinite(c.drain) || !std::isfinite(c.stop_wait) ||
        c.players < 1 || c.players > 65535 || c.rate <= 0 || c.rate > 10000 ||
        c.duration <= 0 || c.warmup < 0 || c.drain < 0 || c.stop_wait < 0 || c.max_inflight < 1 ||
        c.port < 1 || c.port > 65535 || c.control_port < 1 || c.control_port > 65535 ||
        c.workers < 1 || c.token.empty()) throw std::runtime_error("Invalid options");
    return c;
}

// finds the ipv4 address for a server hostname and port so a socket can connect to it
static sockaddr_in resolve_ipv4(const std::string &hostname, int port) {
    addrinfo hints{}; hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM;
    addrinfo *result = nullptr;
    std::string portstr = std::to_string(port);
    int ret = getaddrinfo(hostname.c_str(), portstr.c_str(), &hints, &result);
    if (ret != 0) throw std::runtime_error("resolve " + hostname + ": " + gai_strerror(ret));
    sockaddr_in addr = *reinterpret_cast<sockaddr_in*>(result->ai_addr);
    freeaddrinfo(result);
    return addr;
}

// tracks a request that has been sent but has not received an acknowledgement
struct Pending { uint32_t seq; int64_t sent_ns; bool measured; };

// stores connection details buffered messages and unanswered requests for one simulated player
struct Client {
    int fd = -1;
    uint32_t id = 0, next_seq = 1;
    bool connected = false, failed = false, write_enabled = false;
    bool partial = false, pending_measured = false;
    std::array<uint8_t, FRAME_SIZE> pending_frame{};
    size_t pending_sent = 0;
    uint32_t pending_seq = 0;
    std::array<uint8_t, FRAME_SIZE> in{};
    size_t in_used = 0;
    std::unordered_map<uint32_t, Pending> outstanding;
};

// stores the next scheduled send time for a player
struct Due {
    int64_t ns;
    size_t index;

    // compares send times so the earliest scheduled update can be handled first
    bool operator>(const Due &other) const { return ns > other.ns; }
};

// manages the simulated players and coordinates network traffic for the benchmark
class Generator {
public:

    // prepares the server addresses event loop and storage for the simulated players
    explicit Generator(Config cfg) : cfg_(std::move(cfg)) {
        addr_ = resolve_ipv4(cfg_.host, cfg_.port);
        control_addr_ = resolve_ipv4(cfg_.host, cfg_.control_port);
        epfd_ = epoll_create1(EPOLL_CLOEXEC);
        if (epfd_ < 0) throw std::runtime_error("epoll_create1 failed");
        clients_.reserve(cfg_.players);
    }

    // closes the player connections and releases the control and event loop sockets
    ~Generator() {
        for (auto &p : clients_) if (p.fd >= 0) close(p.fd);
        if (controlfd_ >= 0) close(controlfd_);
        if (epfd_ >= 0) close(epfd_);
    }

    // connects the players runs warmup and measurement then gathers and saves the results
    void run() {
        connect_clients();
        connect_control();
        std::cerr << "Connected " << connected_ << " players; warmup=" << cfg_.warmup
                  << "s measure=" << cfg_.duration << "s, rate=" << cfg_.rate << " Hz\n";

        // runs the warmup before opening the measured benchmark window
        if (cfg_.warmup > 0) {
            run_phase(cfg_.warmup, false);
            // Finish warm-up work before START so it cannot enter server statistics.
            const auto deadline = ns_now() + static_cast<int64_t>(cfg_.stop_wait * 1e9);
            while (has_pending(false) && ns_now() < deadline) process_events(10);
            if (has_pending(false) || socket_failures_ || protocol_errors_)
                throw std::runtime_error("Warm-up did not drain cleanly; reduce the load or increase --stop-wait");
        }
        control_start();
        run_phase(cfg_.duration, true);

        // stops the timed trial then continues collecting any responses still arriving
        send_control("STOP " + cfg_.token + "\n");
        drain_responses(cfg_.drain);

        // keeps servicing the sockets while waiting for the server to finish its report
        const int64_t stop_wait_deadline = ns_now() + static_cast<int64_t>(cfg_.stop_wait * 1e9);
        while ((!control_done_ || has_pending(true)) && !control_failed_ &&
               ns_now() < stop_wait_deadline) process_events(10);
        if (!control_done_) std::cerr << "WARNING: timed out waiting for server's DONE.\n";
        save_results();
        if (!control_done_ || control_failed_ || socket_failures_ || protocol_errors_ ||
            has_pending(true))
            throw std::runtime_error("Benchmark incomplete or invalid; inspect CSV and diagnostics");
    }

private:
    // stores the active connections benchmark counters and timing information
    Config cfg_;
    sockaddr_in addr_{}, control_addr_{};
    int epfd_ = -1, controlfd_ = -1;
    size_t connected_ = 0;

    // keeps the simulated player states and a lookup from socket to player
    std::vector<Client> clients_;
    std::unordered_map<int, size_t> fd_to_index_;
    std::string control_in_;
    bool control_done_ = false, control_failed_ = false, stop_ack_ = false;
    int64_t measurement_start_ns_ = 0, measurement_stop_ns_ = 0;

    // tracks how many updates were scheduled sent accepted or rejected during measurement
    uint64_t offered_ = 0, sent_ = 0, ack_ok_ = 0, ack_rejected_ = 0;
    uint64_t rate_limited_ = 0, protocol_errors_ = 0, socket_failures_ = 0;
    uint64_t missed_schedule_ = 0, failed_attempts_ = 0, late_sends_ = 0;
    uint64_t ack_ok_in_window_ = 0, abandoned_partial_ = 0;

    // stores successful request round trip times for the final latency statistics
    std::vector<double> latencies_ms_;

    // registers a socket with the event loop so the generator can monitor its activity
    void ep_add(int fd, uint32_t e) {
        epoll_event ev{}; ev.data.fd = fd; ev.events = e;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) != 0)
            throw std::runtime_error(std::string("epoll_ctl add: ") + strerror(errno));
    }

    // changes which read write and disconnect events the generator watches for on a socket
    void ep_mod(int fd, uint32_t e) {
        epoll_event ev{}; ev.data.fd = fd; ev.events = e;
        if (epoll_ctl(epfd_, EPOLL_CTL_MOD, fd, &ev) != 0)
            throw std::runtime_error(std::string("epoll_ctl mod: ") + strerror(errno));
    }

    // watches for writable events only when a connection or partial send still needs attention
    void update_interest(Client &c) {
        bool wants_write = !c.connected || c.partial;
        if (wants_write != c.write_enabled) {
            c.write_enabled = wants_write;
            ep_mod(c.fd, EPOLLIN | EPOLLRDHUP | (wants_write ? static_cast<uint32_t>(EPOLLOUT) : 0U));
        }
    }

    // opens a nonblocking tcp connection for each simulated player and waits for them to connect
    void connect_clients() {
        // creates one socket and player record for each requested simulated connection
        for (int i = 0; i < cfg_.players; ++i) {
            int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
            if (fd < 0) throw std::runtime_error("socket failed: increase ulimit -n");
            int one = 1; setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            int rc = connect(fd, reinterpret_cast<sockaddr*>(&addr_), sizeof(addr_));
            if (rc < 0 && errno != EINPROGRESS) {
                std::string error = strerror(errno); close(fd);
                throw std::runtime_error("client connect: " + error);
            }
            Client c; c.fd = fd; c.id = static_cast<uint32_t>(i+1);
            c.connected = (rc == 0); c.write_enabled = !c.connected;
            clients_.push_back(c);
            fd_to_index_[fd] = clients_.size()-1;
            ep_add(fd, EPOLLIN | EPOLLRDHUP | (c.write_enabled ? static_cast<uint32_t>(EPOLLOUT) : 0U));
            if (c.connected) ++connected_;
        }

        // checks that every player connects before the connection deadline
        int64_t deadline = ns_now() + 30LL * 1000000000LL;
        while (connected_ < clients_.size() && ns_now() < deadline) {
            process_events(100);
            if (socket_failures_ > 0)
                throw std::runtime_error("One or more connections failed; see errors; check ulimit -n and server backlog");
        }
        if (connected_ != clients_.size())
            throw std::runtime_error("Timed out connecting all players; check server limit and network");
    }

    // opens a separate tcp connection for sending benchmark commands to the server
    void connect_control() {
        controlfd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (controlfd_ < 0) throw std::runtime_error("control socket failed");
        timeval tv{}; tv.tv_sec = 10;
        setsockopt(controlfd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(controlfd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (connect(controlfd_, reinterpret_cast<sockaddr*>(&control_addr_), sizeof(control_addr_)) != 0)
            throw std::runtime_error(std::string("control connect: ") + strerror(errno));
    }

    // sends a complete command over the benchmark control connection
    void send_control(const std::string &line) {
        size_t sent = 0;
        while (sent < line.size()) {
            ssize_t n = send(controlfd_, line.data()+sent, line.size()-sent, MSG_NOSIGNAL);
            if (n > 0) sent += static_cast<size_t>(n);
            else if (n < 0 && errno == EINTR) continue;
            else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                pollfd p{controlfd_, POLLOUT, 0};
                int rc;
                do { rc = poll(&p, 1, 1000); } while (rc < 0 && errno == EINTR);
                if (rc <= 0 || !(p.revents & POLLOUT))
                    throw std::runtime_error("control send timed out");
            } else throw std::runtime_error("control send failed");
        }
    }

    // asks the server to start measuring and checks that it accepted the command
    void control_start() {
        send_control("START " + cfg_.token + "\n");
        std::string line;
        char ch;
        while (line.size() < 128) {
            ssize_t n = recv(controlfd_, &ch, 1, 0);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) throw std::runtime_error("START: no control reply");
            if (ch == '\n') break;
            line += ch;
        }
        if (line != "OK START") throw std::runtime_error("START rejected: " + line);
        set_nonblocking(controlfd_);
        ep_add(controlfd_, EPOLLIN | EPOLLRDHUP);
    }

    // marks a failed player connection and removes its socket from the event loop
    void close_client(Client &c) {
        if (c.failed) return;
        c.failed = true; ++socket_failures_;
        if (c.connected) { c.connected = false; --connected_; }
        if (c.partial && c.pending_measured) ++abandoned_partial_;
        c.partial = false;
        // Retain measured outstanding requests so the CSV counts them as unanswered.
        std::cerr << "Player " << c.id << " connection failed\n";
        if (c.fd >= 0) {
            epoll_ctl(epfd_, EPOLL_CTL_DEL, c.fd, nullptr);
            fd_to_index_.erase(c.fd);
            close(c.fd); c.fd = -1;
        }
    }

    // Original starter description (now implemented):
    // placeholder for sending the remaining bytes of a player request and recording when it finishes
    // implementation for sending the remaining bytes of a player request and recording when it finishes
    void try_flush(Client &c) {
        if (c.failed || !c.connected || !c.partial) return;
        while (c.pending_sent < FRAME_SIZE) {
            const ssize_t n = send(c.fd, c.pending_frame.data() + c.pending_sent,
                                   FRAME_SIZE - c.pending_sent, MSG_NOSIGNAL);
            if (n > 0) c.pending_sent += static_cast<size_t>(n);
            else if (n < 0 && errno == EINTR) continue;
            else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                update_interest(c);
                return;
            } else { close_client(c); return; }
        }
        const int64_t sent_ns = ns_now();
        c.outstanding.emplace(c.pending_seq, Pending{c.pending_seq, sent_ns, c.pending_measured});
        if (c.pending_measured) {
            ++sent_;
            if (sent_ns >= measurement_stop_ns_) ++late_sends_;
        }
        c.partial = false;
        c.pending_sent = 0;
        update_interest(c);
    }

    // Original starter description (now implemented):
    // placeholder for scheduling a new player update while respecting the outstanding request limit
    // implementation for scheduling a new player update while respecting the outstanding request limit
    void schedule_send(Client &c, bool measured) {
        // counts every scheduled measured attempt even when it cannot be sent
        if (measured) ++offered_;

        if (c.failed || !c.connected) {
            if (measured) ++failed_attempts_;
            return;
        }
        if (c.partial || c.outstanding.size() >= static_cast<size_t>(cfg_.max_inflight)) {
            if (measured) ++rate_limited_;
            return;
        }
        c.pending_seq = c.next_seq++;
        c.pending_frame = encode(c.id, c.pending_seq);
        c.pending_sent = 0;
        c.pending_measured = measured;
        c.partial = true;
        try_flush(c);
    }

    // Original starter description (now implemented):
    // placeholder for receiving and assembling complete acknowledgements from a player socket
    // implementation for receiving and assembling complete acknowledgements from a player socket
    void read_client(Client &c) {
        uint8_t buf[4096];
        while (!c.failed) {
            const ssize_t n = recv(c.fd, buf, sizeof(buf), 0);
            if (n > 0) {
                size_t pos = 0;
                while (pos < static_cast<size_t>(n)) {
                    const size_t take = std::min(FRAME_SIZE - c.in_used,
                                                 static_cast<size_t>(n) - pos);
                    std::memcpy(c.in.data() + c.in_used, buf + pos, take);
                    c.in_used += take; pos += take;
                    if (c.in_used == FRAME_SIZE) {
                        record_ack(c, c.in.data());
                        c.in_used = 0;
                    }
                }
            } else if (n == 0) { close_client(c); return; }
            else if (errno == EINTR) continue;
            else if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            else { close_client(c); return; }
        }
    }

    // Original starter description (now implemented):
    // placeholder for checking an acknowledgement and recording the outcome and response time
    // implementation for checking an acknowledgement and recording the outcome and response time
    void record_ack(Client &c, const uint8_t *data) {
        // decodes the reply fields and looks for the matching outstanding player update
        const uint32_t id = get_u32(data);
        const uint32_t seq = get_u32(data + 4);
        const uint32_t status = get_u32(data + 8);
        const auto it = c.outstanding.find(seq);

        if (id != c.id || it == c.outstanding.end() || status > 1 || get_u32(data + 12) != 0) {
            ++protocol_errors_;
            return;
        }
        const Pending pending = it->second;
        c.outstanding.erase(it);
        if (!pending.measured) return;
        if (status == 1) { ++ack_rejected_; return; }
        ++ack_ok_;
        const int64_t now = ns_now();
        if (now < measurement_stop_ns_) ++ack_ok_in_window_;
        latencies_ms_.push_back((now - pending.sent_ns) / 1e6);
    }

    // Original starter description (now implemented):
    // placeholder for reading server control replies and detecting when the benchmark is complete
    // implementation for reading server control replies and detecting when the benchmark is complete
    void read_control() {
        char buf[512];
        while (true) {
            const ssize_t n = recv(controlfd_, buf, sizeof(buf), 0);
            if (n > 0) {
                control_in_.append(buf, static_cast<size_t>(n));
                size_t pos;
                while ((pos = control_in_.find('\n')) != std::string::npos) {
                    const std::string line = control_in_.substr(0, pos);
                    control_in_.erase(0, pos + 1);
                    if (line == "OK STOP") stop_ack_ = true;
                    else if (line == "DONE" && stop_ack_) control_done_ = true;
                    else { std::cerr << "Unexpected control reply: " << line << '\n'; control_failed_ = true; }
                }
                if (control_in_.size() > 4096) { control_failed_ = true; break; }
            } else if (n < 0 && errno == EINTR) continue;
            else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
            else break;
        }
        if (!control_done_) control_failed_ = true;
        epoll_ctl(epfd_, EPOLL_CTL_DEL, controlfd_, nullptr);
        close(controlfd_); controlfd_ = -1;
    }

    // Original starter description (now implemented):
    // placeholder for handling connection activity incoming replies and pending sends through the event loop
    // implementation for handling connection activity incoming replies and pending sends through the event loop
    void process_events(int timeout_ms, int64_t precise_ns = -1) {
        // waits for the operating system to report activity on monitored sockets
        std::array<epoll_event, MAX_EVENTS> events{};
        int n;
#ifdef SYS_epoll_pwait2
        if (precise_ns >= 0) {
            timespec ts{static_cast<time_t>(precise_ns / 1000000000LL),
                        static_cast<long>(precise_ns % 1000000000LL)};
            n = static_cast<int>(syscall(SYS_epoll_pwait2, epfd_, events.data(), MAX_EVENTS,
                                         &ts, nullptr, 0));
            if (n < 0 && errno == ENOSYS)
                n = epoll_wait(epfd_, events.data(), MAX_EVENTS, timeout_ms);
        } else
#endif
        { (void)precise_ns; n = epoll_wait(epfd_, events.data(), MAX_EVENTS, timeout_ms); }
        if (n < 0) {
            if (errno == EINTR) return;
            throw std::runtime_error("epoll_wait failed");
        }

        for (int i = 0; i < n; ++i) {
            const int fd = events[i].data.fd;
            const uint32_t e = events[i].events;
            if (fd == controlfd_) { read_control(); continue; }
            const auto it = fd_to_index_.find(fd);
            if (it == fd_to_index_.end()) continue;
            Client &c = clients_[it->second];
            if (!c.connected) {
                int error = 0; socklen_t len = sizeof(error);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) != 0 || error != 0) {
                    close_client(c); continue;
                }
                c.connected = true; ++connected_;
                update_interest(c);
            }
            if (e & EPOLLIN) read_client(c);
            if (!c.failed && (e & EPOLLOUT)) try_flush(c);
            if (!c.failed && (e & (EPOLLERR | EPOLLHUP | EPOLLRDHUP))) close_client(c);
        }
    }

    // Original starter description (now implemented):
    // placeholder for sending player updates at a steady rate during warmup or measurement
    // implementation for sending player updates at a steady rate during warmup or measurement
    void run_phase(double seconds, bool measured) {
        // sets the phase duration and time between planned updates for each player
        const int64_t start = ns_now();
        const int64_t end = start + static_cast<int64_t>(seconds * 1e9);
        const int64_t period = std::max<int64_t>(1, static_cast<int64_t>(std::ceil(1e9 / cfg_.rate)));
        std::priority_queue<Due, std::vector<Due>, std::greater<Due>> due;

        // spreads the first update times across the interval rather than sending everyone at once
        for (size_t i = 0; i < clients_.size(); ++i) {
            int64_t offset = static_cast<int64_t>(
                (static_cast<long double>(i) * period) / clients_.size());
            due.push(Due{start + offset, i});
        }

        if (measured) { measurement_start_ns_ = start; measurement_stop_ns_ = end; }
        while (true) {
            const int64_t now = ns_now();
            if (now >= end) break;
            // Limit each send batch so incoming ACKs are serviced even under overload.
            size_t batch = 0;
            while (!due.empty() && due.top().ns <= now && batch++ < 256 && ns_now() < end) {
                Due d = due.top(); due.pop();
                // Skip expired slots rather than sending a catch-up burst.
                const int64_t skipped = (now - d.ns) / period;
                if (measured) { offered_ += skipped; missed_schedule_ += skipped; }
                d.ns += skipped * period;
                schedule_send(clients_[d.index], measured);
                d.ns += period;
                due.push(d);
            }
            const int64_t remaining = std::max<int64_t>(0, std::min(end, due.top().ns) - ns_now());
            const int64_t wait = std::min<int64_t>(remaining, 10000000);
            process_events(static_cast<int>(wait / 1000000), wait);
        }
        // Count every scheduled slot before the deadline, including generator overload.
        if (measured) while (!due.empty()) {
            const Due d = due.top(); due.pop();
            if (d.ns < end) {
                const uint64_t missed = 1 + (end - 1 - d.ns) / period;
                offered_ += missed; missed_schedule_ += missed;
            }
        }
    }

    // counts measured player requests that have not received an acknowledgement yet
    uint64_t outstanding_count() const {
        uint64_t n = 0;
        for (const Client &c : clients_) for (const auto &kv : c.outstanding)
            if (kv.second.measured) ++n;
        return n;
    }

    // Check both partially written frames and outstanding acknowledgements.
    bool has_pending(bool measured) const {
        for (const Client &c : clients_) {
            if (c.failed) continue;
            if (c.partial && c.pending_measured == measured) return true;
            for (const auto &kv : c.outstanding)
                if (kv.second.measured == measured) return true;
        }
        return false;
    }

    // Original starter description (now implemented):
    // placeholder for collecting late acknowledgements after the timed measurement ends
    // implementation for collecting late acknowledgements after the timed measurement ends
    void drain_responses(double seconds) {
        const int64_t deadline = ns_now() + static_cast<int64_t>(seconds * 1e9);

        while (has_pending(true) && ns_now() < deadline) process_events(10);
    }

    // finds a requested response time percentile from the sorted latency samples
    static double percentile(const std::vector<double> &sorted, double p) {
        if (sorted.empty()) return 0;
        size_t i = static_cast<size_t>(std::ceil(p*sorted.size()))-1;
        return sorted[std::min(i, sorted.size()-1)];
    }

    // Original starter description (now implemented):
    // placeholder for calculating benchmark statistics and writing the results to a csv file
    // implementation for calculating benchmark statistics and writing the results to a csv file
    void save_results() {
        // sorts measured response times before calculating summary statistics
        std::sort(latencies_ms_.begin(), latencies_ms_.end());
        const double seconds =
            static_cast<double>(measurement_stop_ns_ - measurement_start_ns_) / 1e9;
        const uint64_t unanswered = outstanding_count();

        const double mean = latencies_ms_.empty() ? 0.0 :
            std::accumulate(latencies_ms_.begin(), latencies_ms_.end(), 0.0) / latencies_ms_.size();
        uint64_t partial = abandoned_partial_;
        for (const auto &c : clients_) if (c.partial && c.pending_measured) ++partial;
        std::ofstream file(cfg_.csv);
        if (!file) throw std::runtime_error("Cannot open CSV: " + cfg_.csv);
        file << "workers,players,connected,rate_hz,window_s,offered,sent,ack_ok,ack_rejected,"
             << "unanswered,rate_limited,protocol_errors,socket_failures,offered_msg_s,sent_msg_s,"
             << "throughput_msg_s,avg_latency_ms,p50_latency_ms,p95_latency_ms,p99_latency_ms,"
             << "missed_schedule,failed_attempts,partial_unsent,late_sends,ack_ok_in_window,"
             << "in_window_ack_msg_s,control_done,latency_samples,control_failed\n";
        file << std::fixed << std::setprecision(6)
             << cfg_.workers << ',' << cfg_.players << ',' << connected_ << ',' << cfg_.rate << ','
             << seconds << ',' << offered_ << ',' << sent_ << ',' << ack_ok_ << ',' << ack_rejected_
             << ',' << unanswered << ',' << rate_limited_ << ',' << protocol_errors_ << ',' << socket_failures_
             << ',' << offered_/seconds << ',' << sent_/seconds << ',' << ack_ok_/seconds << ',';
        if (latencies_ms_.empty()) file << ",,,";
        else file << mean << ',' << percentile(latencies_ms_, .50) << ','
                  << percentile(latencies_ms_, .95) << ',' << percentile(latencies_ms_, .99);
        file << ',' << missed_schedule_ << ',' << failed_attempts_ << ',' << partial << ',' << late_sends_
             << ',' << ack_ok_in_window_ << ',' << ack_ok_in_window_/seconds << ',' << control_done_
             << ',' << latencies_ms_.size() << ',' << control_failed_ << '\n';
        file.close();
        if (!file) throw std::runtime_error("Failed writing CSV: " + cfg_.csv);
        std::cerr << "RESULT offered=" << offered_ << " sent=" << sent_ << " ack_ok=" << ack_ok_
                  << " rejected=" << ack_rejected_ << " unanswered=" << unanswered
                  << " missed_schedule=" << missed_schedule_ << " p95_ms=";
        if (latencies_ms_.empty()) std::cerr << "N/A"; else std::cerr << percentile(latencies_ms_, .95);
        std::cerr << '\n';
    }
};

// starts the load generator with the chosen settings and reports any errors
int main(int argc, char **argv) {
    try {
        Generator gen(parse_args(argc, argv));
        gen.run();
    } catch (const std::exception &e) {
        std::cerr << "ERROR: " << e.what() << '\n'; return 1;
    }
    return 0;
}
