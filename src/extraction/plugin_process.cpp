#include <yams/compat/thread_stop_compat.h>
#include <yams/extraction/plugin_process.hpp>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <thread>

// Platform-specific includes
#ifdef _WIN32
#include <io.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <signal.h>
#include <unistd.h>
#include <sys/wait.h>
#ifdef __APPLE__
#include <crt_externs.h>
#else
extern char** environ;
#endif
#endif

namespace yams::extraction {

namespace {

// Helper: convert span to string_view
std::string_view span_to_string_view(std::span<const std::byte> data) {
    return {reinterpret_cast<const char*>(data.data()), data.size()};
}

std::string strerrorCopy(int errorNumber) {
    static std::mutex strerrorMutex;
    std::lock_guard<std::mutex> lock(strerrorMutex);
    return std::string(std::strerror(errorNumber)); // NOLINT(concurrency-mt-unsafe)
}

#ifdef _WIN32
std::wstring escape_arg(const std::string& arg) {
    std::wstring warg = std::wstring(arg.begin(), arg.end());
    if (warg.empty())
        return L"\"\"";
    if (warg.find_first_of(L" \t\n\v\"") == std::wstring::npos)
        return warg;

    std::wstring escaped = L"\"";
    for (auto it = warg.begin(); it != warg.end(); ++it) {
        unsigned int backslashes = 0;
        while (it != warg.end() && *it == L'\\') {
            ++it;
            ++backslashes;
        }

        if (it == warg.end()) {
            escaped.append(backslashes * 2, L'\\');
            break;
        } else if (*it == L'"') {
            escaped.append(backslashes * 2 + 1, L'\\');
            escaped.push_back(L'"');
        } else {
            escaped.append(backslashes, L'\\');
            escaped.push_back(*it);
        }
    }
    escaped.push_back(L'"');
    return escaped;
}
#endif

constexpr size_t kMaxStdoutBufferBytes = 64ULL * 1024 * 1024; // 64 MiB
constexpr size_t kMaxStderrBufferBytes = 4ULL * 1024 * 1024;  // 4 MiB

#ifndef _WIN32
char** get_current_environ() noexcept {
#ifdef __APPLE__
    char*** envp = _NSGetEnviron();
    return envp ? *envp : nullptr;
#else
    return environ;
#endif
}

class UniqueFd {
public:
    UniqueFd() noexcept = default;
    explicit UniqueFd(int fd) noexcept : fd_(fd) {}
    ~UniqueFd() { reset(); }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;
    UniqueFd(UniqueFd&& other) noexcept : fd_(other.release()) {}
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset(other.release());
        }
        return *this;
    }

    [[nodiscard]] int get() const noexcept { return fd_; }
    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }

    int release() noexcept {
        int old = fd_;
        fd_ = -1;
        return old;
    }

    void reset(int new_fd = -1) noexcept {
        if (fd_ >= 0) {
            ::close(fd_);
        }
        fd_ = new_fd;
    }

private:
    int fd_{-1};
};

#if !defined(__linux__)
// Serializes pipe()+fcntl(FD_CLOEXEC) against concurrent fork() on platforms without pipe2().
std::mutex& posix_cloexec_fork_mutex() {
    static std::mutex mu;
    return mu;
}
#endif

bool create_cloexec_pipe(UniqueFd& read_end, UniqueFd& write_end, std::string& err_msg) {
    int fds[2] = {-1, -1};
#if defined(__linux__)
    if (pipe2(fds, O_CLOEXEC) < 0) {
        err_msg = strerrorCopy(errno);
        return false;
    }
    read_end.reset(fds[0]);
    write_end.reset(fds[1]);
    return true;
#else
    std::lock_guard<std::mutex> lock(posix_cloexec_fork_mutex());
    if (pipe(fds) < 0) {
        err_msg = strerrorCopy(errno);
        return false;
    }
    UniqueFd r(fds[0]);
    UniqueFd w(fds[1]);
    if (fcntl(r.get(), F_SETFD, FD_CLOEXEC) < 0 || fcntl(w.get(), F_SETFD, FD_CLOEXEC) < 0) {
        err_msg = strerrorCopy(errno);
        return false;
    }
    read_end = std::move(r);
    write_end = std::move(w);
    return true;
#endif
}

bool dup_to_std_fd(int fd, int target) noexcept {
    if (fd == target) {
        int flags = fcntl(target, F_GETFD);
        return flags >= 0 && fcntl(target, F_SETFD, flags & ~FD_CLOEXEC) == 0;
    }
    while (dup2(fd, target) < 0) {
        if (errno != EINTR) {
            return false;
        }
    }
    return true;
}
#endif

} // anonymous namespace

/**
 * @brief Platform-specific process implementation (Pimpl)
 */
class PluginProcess::Impl {
public:
    explicit Impl(PluginProcessConfig config);
    ~Impl();

    // Non-copyable, move-only
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    Impl(Impl&&) noexcept = delete;
    Impl& operator=(Impl&&) noexcept = delete;

    [[nodiscard]] ProcessState state() const noexcept;
    [[nodiscard]] bool is_alive() const noexcept;
    void terminate(std::chrono::milliseconds timeout);
    [[nodiscard]] std::vector<std::byte> read_stdout();
    void consume_stdout(size_t bytes);
    [[nodiscard]] std::optional<std::string> read_stdout_line();
    [[nodiscard]] std::vector<std::byte> read_stderr();
    size_t write_stdin(std::span<const std::byte> data);
    void close_stdin();
    [[nodiscard]] int64_t pid() const noexcept;
    [[nodiscard]] std::chrono::milliseconds uptime() const noexcept;
    [[nodiscard]] bool wait_for_exit(std::chrono::milliseconds timeout);
    [[nodiscard]] std::optional<int> exit_code() const noexcept;

private:
    void spawn_process();
    void setup_pipes();
    void start_io_threads();
    void stop_io_threads();
    void read_stdout_loop(yams::compat::stop_token stop);
    void read_stderr_loop(yams::compat::stop_token stop);
    void set_exit_code(int code) const noexcept {
        exit_code_value_.store(code, std::memory_order_relaxed);
        has_exit_code_.store(true, std::memory_order_release);
    }

    PluginProcessConfig config_;
    mutable std::atomic<ProcessState> state_{ProcessState::Unstarted};
    std::chrono::steady_clock::time_point start_time_;
    mutable std::atomic<bool> has_exit_code_{false};
    mutable std::atomic<int> exit_code_value_{0};

    // I/O buffers and synchronization
    std::vector<std::byte> stdout_buffer_;
    size_t stdout_read_pos_{0};
    size_t stdout_scan_pos_{0};
    std::vector<std::byte> stderr_buffer_;
    bool stdout_overflow_logged_{false};
    bool stderr_overflow_logged_{false};
    mutable std::mutex stdout_mutex_;
    mutable std::mutex stderr_mutex_;
    mutable std::mutex stdin_mutex_;

#ifdef _WIN32
    // Windows-specific handles
    HANDLE process_handle_{INVALID_HANDLE_VALUE};
    HANDLE job_handle_{INVALID_HANDLE_VALUE}; // Job Object for child process cleanup
    HANDLE stdin_write_{INVALID_HANDLE_VALUE};
    HANDLE stdout_read_{INVALID_HANDLE_VALUE};
    HANDLE stderr_read_{INVALID_HANDLE_VALUE};
    DWORD process_id_{0};
#else
    // Unix-specific handles (declared before I/O threads so threads join before FDs close)
    pid_t process_id_{-1};
    UniqueFd stdin_fd_;
    UniqueFd stdout_fd_;
    UniqueFd stderr_fd_;
    UniqueFd child_stdin_fd_;
    UniqueFd child_stdout_fd_;
    UniqueFd child_stderr_fd_;
#endif

    // I/O threads
    yams::compat::jthread stdout_thread_; // C++20: auto-join on destruction
    yams::compat::jthread stderr_thread_;
};

// ============================================================================
// Unix (Linux/macOS) Implementation
// ============================================================================

#ifndef _WIN32

PluginProcess::Impl::Impl(PluginProcessConfig config) : config_{std::move(config)} {
    spdlog::debug("PluginProcess: Spawning process: {}", config_.executable.string());

    // Ignore SIGPIPE globally once to prevent crashes when plugin terminates unexpectedly
    // PBI-002: Critical fix for external_plugin_extractor SIGPIPE crashes (signal 13)
    static std::once_flag sigpipe_once;
    std::call_once(sigpipe_once, []() {
        signal(SIGPIPE, SIG_IGN);
        spdlog::debug("PluginProcess: SIGPIPE handling configured (ignored globally)");
    });

    state_.store(ProcessState::Starting, std::memory_order_release);
    start_time_ = std::chrono::steady_clock::now();

    try {
        setup_pipes();
        spawn_process(); // Uses exec status pipe to detect exec failures immediately
        start_io_threads();
        state_.store(ProcessState::Ready, std::memory_order_release);
    } catch (...) {
        state_.store(ProcessState::Failed, std::memory_order_release);
        throw;
    }
}

PluginProcess::Impl::~Impl() {
    spdlog::debug("PluginProcess::~Impl(): Destructor called, state={}, is_alive={}",
                  static_cast<int>(state()), is_alive());

    if (is_alive()) {
        spdlog::debug("PluginProcess::~Impl(): Process still alive, calling terminate");
        terminate(std::chrono::seconds{5});
    }
    stop_io_threads();

    // Close file descriptors explicitly after I/O threads have exited
    stdin_fd_.reset();
    stdout_fd_.reset();
    stderr_fd_.reset();
    child_stdin_fd_.reset();
    child_stdout_fd_.reset();
    child_stderr_fd_.reset();

    spdlog::debug("PluginProcess::~Impl(): Destructor completed");
}

void PluginProcess::Impl::setup_pipes() {
    UniqueFd stdin_read;
    UniqueFd stdin_write;
    UniqueFd stdout_read;
    UniqueFd stdout_write;
    UniqueFd stderr_read;
    UniqueFd stderr_write;

    std::string err_msg;
    if (!create_cloexec_pipe(stdin_read, stdin_write, err_msg) ||
        !create_cloexec_pipe(stdout_read, stdout_write, err_msg) ||
        !create_cloexec_pipe(stderr_read, stderr_write, err_msg)) {
        throw std::runtime_error("Failed to create pipes: " + err_msg);
    }

    // Set non-blocking on parent read ends so I/O loops can poll stop_token cleanly
    auto set_nonblock = [](int fd) {
        int flags = fcntl(fd, F_GETFL);
        if (flags >= 0) {
            (void)fcntl(fd, F_SETFL, flags | O_NONBLOCK);
        }
    };
    set_nonblock(stdout_read.get());
    set_nonblock(stderr_read.get());

    stdin_fd_ = std::move(stdin_write);  // Parent writes to child stdin
    stdout_fd_ = std::move(stdout_read); // Parent reads from child stdout
    stderr_fd_ = std::move(stderr_read); // Parent reads from child stderr
    child_stdin_fd_ = std::move(stdin_read);
    child_stdout_fd_ = std::move(stdout_write);
    child_stderr_fd_ = std::move(stderr_write);
}

void PluginProcess::Impl::spawn_process() {
    // Create a pipe to detect exec failures. Both ends have FD_CLOEXEC set,
    // so if exec succeeds, the write end is automatically closed and the parent sees EOF.
    // If exec fails, the child writes the errno to the pipe before exiting.
    UniqueFd exec_status_read;
    UniqueFd exec_status_write;
    std::string pipe_err;
    if (!create_cloexec_pipe(exec_status_read, exec_status_write, pipe_err)) {
        throw std::runtime_error("Failed to create exec status pipe: " + pipe_err);
    }

    // Prepare all strings, argv, envp, workdir, and executable search candidates BEFORE fork()
    // so the child performs zero heap allocations between fork() and execve().
    std::string exe_str = config_.executable.string();
    std::vector<char*> argv;
    argv.reserve(config_.args.size() + 2);
    argv.push_back(exe_str.data());
    for (const auto& arg : config_.args) {
        argv.push_back(const_cast<char*>(arg.c_str()));
    }
    argv.push_back(nullptr);

    std::string workdir_str;
    const char* workdir_cstr = nullptr;
    if (config_.workdir) {
        workdir_str = config_.workdir->string();
        workdir_cstr = workdir_str.c_str();
    }

    // Build merged environment (parent environ + config_.env overrides)
    std::unordered_map<std::string, std::string> merged_env;
    if (char** cur_env = get_current_environ()) {
        for (char** ep = cur_env; *ep != nullptr; ++ep) {
            std::string_view entry(*ep);
            const size_t eq = entry.find('=');
            if (eq != std::string_view::npos) {
                merged_env.emplace(std::string(entry.substr(0, eq)),
                                   std::string(entry.substr(eq + 1)));
            }
        }
    }
    for (const auto& [key, value] : config_.env) {
        if (!key.starts_with("__YAMS_")) {
            merged_env[key] = value;
        }
    }

    std::vector<std::string> env_storage;
    env_storage.reserve(merged_env.size());
    std::vector<char*> envp;
    envp.reserve(merged_env.size() + 1);
    for (const auto& [key, value] : merged_env) {
        env_storage.push_back(key + "=" + value);
    }
    for (auto& entry : env_storage) {
        envp.push_back(entry.data());
    }
    envp.push_back(nullptr);

    // Pre-build /bin/sh fallback argv before fork() for ENOEXEC (matching execvp() semantics)
    // with zero heap allocations in the child. Slot 1 is populated with the candidate path.
    std::string sh_path = "/bin/sh";
    std::vector<char*> sh_argv;
    sh_argv.reserve(config_.args.size() + 3);
    sh_argv.push_back(sh_path.data());
    sh_argv.push_back(nullptr);
    for (const auto& arg : config_.args) {
        sh_argv.push_back(const_cast<char*>(arg.c_str()));
    }
    sh_argv.push_back(nullptr);

    // Pre-compute PATH search candidates before fork() so execve() can replace execvp() safely
    std::vector<std::string> candidate_paths;
    if (exe_str.find('/') != std::string::npos) {
        candidate_paths.push_back(exe_str);
    } else {
        std::string path_env = "/usr/bin:/bin";
        if (auto it = merged_env.find("PATH"); it != merged_env.end()) {
            path_env = it->second;
        }
        size_t start = 0;
        while (start <= path_env.size()) {
            const size_t colon = path_env.find(':', start);
            const std::string_view dir =
                (colon == std::string::npos)
                    ? std::string_view(path_env).substr(start)
                    : std::string_view(path_env).substr(start, colon - start);
            if (dir.empty()) {
                candidate_paths.push_back("./" + exe_str);
            } else if (dir.back() == '/') {
                candidate_paths.push_back(std::string(dir) + exe_str);
            } else {
                candidate_paths.push_back(std::string(dir) + "/" + exe_str);
            }
            if (colon == std::string::npos) {
                break;
            }
            start = colon + 1;
        }
    }
    std::vector<const char*> candidate_cstrs;
    candidate_cstrs.reserve(candidate_paths.size());
    for (const auto& candidate : candidate_paths) {
        candidate_cstrs.push_back(candidate.c_str());
    }

    const int child_stdin = child_stdin_fd_.get();
    const int child_stdout = child_stdout_fd_.get();
    const int child_stderr = child_stderr_fd_.get();
    const int status_read = exec_status_read.get();
    const int status_write = exec_status_write.get();
    const bool redirect_stderr = config_.redirect_stderr;
    const size_t num_candidates = candidate_cstrs.size();
    const char* const* candidates_ptr = candidate_cstrs.data();
    char* const* argv_ptr = argv.data();
    char** sh_argv_ptr = sh_argv.data();
    const char* sh_path_cstr = sh_path.c_str();
    char* const* envp_ptr = envp.data();

    pid_t pid = -1;
    {
#if !defined(__linux__)
        std::lock_guard<std::mutex> fork_lock(posix_cloexec_fork_mutex());
#endif
        pid = fork();
    }

    if (pid < 0) {
        throw std::runtime_error("fork() failed: " + strerrorCopy(errno));
    }

    if (pid == 0) {
        // Child process: async-signal-safe syscalls only (zero heap allocations).
        ::close(status_read);
        setpgid(0, 0);

        if (!dup_to_std_fd(child_stdin, STDIN_FILENO) ||
            !dup_to_std_fd(child_stdout, STDOUT_FILENO) ||
            (redirect_stderr && !dup_to_std_fd(child_stderr, STDERR_FILENO))) {
            int err = errno;
            (void)write(status_write, &err, sizeof(err));
            _exit(127);
        }

        if (workdir_cstr != nullptr) {
            if (chdir(workdir_cstr) < 0) {
                int err = errno;
                (void)write(status_write, &err, sizeof(err));
                _exit(127);
            }
        }

        // All non-stdio pipe FDs carry FD_CLOEXEC and close automatically on execve().
        int saved_err = ENOENT;
        for (size_t i = 0; i < num_candidates; ++i) {
            execve(candidates_ptr[i], argv_ptr, envp_ptr);
            const int err = errno;
            if (err == ENOEXEC) {
                sh_argv_ptr[1] = const_cast<char*>(candidates_ptr[i]);
                execve(sh_path_cstr, sh_argv_ptr, envp_ptr);
                saved_err = errno;
                break;
            }
            if (num_candidates == 1) {
                saved_err = err;
                break;
            }
            if (err != ENOENT && err != ENOTDIR) {
                saved_err = err;
            }
        }

        (void)write(status_write, &saved_err, sizeof(saved_err));
        _exit(127);
    }

    // Parent process: close child pipe ends and exec-status write end immediately
    process_id_ = pid;
    child_stdin_fd_.reset();
    child_stdout_fd_.reset();
    child_stderr_fd_.reset();
    exec_status_write.reset();

    // Read from the exec status pipe to check if exec succeeded
    // If exec succeeded, the pipe was closed by FD_CLOEXEC and read returns 0
    // If exec failed, we get the errno value
    int exec_error = 0;
    ssize_t n = 0;
    do {
        n = read(exec_status_read.get(), &exec_error, sizeof(exec_error));
    } while (n < 0 && errno == EINTR);
    exec_status_read.reset();

    if (n < 0) {
        state_.store(ProcessState::Failed, std::memory_order_release);
        throw std::runtime_error("failed to read exec status pipe: " + strerrorCopy(errno));
    }

    if (n > 0) {
        // exec failed - reap the zombie child
        int status = 0;
        pid_t waited = -1;
        do {
            waited = waitpid(pid, &status, 0);
        } while (waited < 0 && errno == EINTR);
        if (waited == pid) {
            if (WIFEXITED(status)) {
                set_exit_code(WEXITSTATUS(status));
            } else if (WIFSIGNALED(status)) {
                set_exit_code(128 + WTERMSIG(status));
            } else {
                set_exit_code(127);
            }
        } else {
            set_exit_code(127);
        }
        state_.store(ProcessState::Failed, std::memory_order_release);
        throw std::runtime_error("exec failed: " + strerrorCopy(exec_error) +
                                 " (executable: " + config_.executable.string() + ")");
    }
    // n == 0 means EOF, exec succeeded

    spdlog::info("PluginProcess: Spawned process {} (pid={})", config_.executable.string(),
                 process_id_);
}

void PluginProcess::Impl::terminate(std::chrono::milliseconds timeout) {
    spdlog::debug("PluginProcess::terminate(): Called, state={}, is_alive={}, pid={}",
                  static_cast<int>(state()), is_alive(), process_id_);

    if (!is_alive()) {
        spdlog::debug("PluginProcess::terminate(): Process not alive, returning early");
        return;
    }

    // Safety check: ensure we have a valid PID before sending signals
    if (process_id_ <= 0) {
        spdlog::warn("PluginProcess: Invalid process ID {} during termination", process_id_);
        state_.store(ProcessState::Terminated, std::memory_order_release);
        return;
    }

    spdlog::info("PluginProcess: Terminating process {} (pid={})", config_.executable.string(),
                 process_id_);
    state_.store(ProcessState::ShuttingDown, std::memory_order_release);

    // Close stdin to signal EOF to the child process first
    {
        std::lock_guard lock{stdin_mutex_};
        stdin_fd_.reset();
    }

    // Try graceful shutdown (SIGTERM) to the process group
    // Use negative PID to send signal to the entire process group
    if (kill(-process_id_, SIGTERM) == 0) {
        if (wait_for_exit(timeout)) {
            state_.store(ProcessState::Terminated, std::memory_order_release);
            return;
        }
    }

    // Forceful kill (SIGKILL) to the process group
    spdlog::warn("PluginProcess: Forcefully killing process group {}", process_id_);
    kill(-process_id_, SIGKILL);
    (void)wait_for_exit(std::chrono::seconds{1}); // Best-effort wait after SIGKILL
    state_.store(ProcessState::Terminated, std::memory_order_release);
}

bool PluginProcess::Impl::wait_for_exit(std::chrono::milliseconds timeout) {
    auto start = std::chrono::steady_clock::now();

    while (std::chrono::steady_clock::now() - start < timeout) {
        int status;
        pid_t result = waitpid(process_id_, &status, WNOHANG);

        if (result > 0) {
            if (WIFEXITED(status)) {
                set_exit_code(WEXITSTATUS(status));
            } else if (WIFSIGNALED(status)) {
                set_exit_code(128 + WTERMSIG(status));
            }
            return true;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds{10});
    }

    return false;
}

size_t PluginProcess::Impl::write_stdin(std::span<const std::byte> data) {
    std::lock_guard lock{stdin_mutex_};

    if (!stdin_fd_.valid() || !is_alive()) {
        return 0;
    }

    size_t total_written = 0;
    while (total_written < data.size()) {
        ssize_t written =
            write(stdin_fd_.get(), data.data() + total_written, data.size() - total_written);
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            // PBI-002: Detect broken pipe (plugin terminated unexpectedly)
            if (errno == EPIPE) {
                spdlog::error(
                    "PluginProcess: Broken pipe detected (plugin terminated) - errno: EPIPE");
                state_.store(ProcessState::Terminated, std::memory_order_release);
                return total_written;
            }
            spdlog::error("PluginProcess: Failed to write to stdin: {} (errno: {})",
                          strerrorCopy(errno), errno);
            return total_written;
        }
        if (written == 0) {
            break;
        }
        total_written += static_cast<size_t>(written);
    }

    return total_written;
}

void PluginProcess::Impl::close_stdin() {
    std::lock_guard lock{stdin_mutex_};

    if (stdin_fd_.valid()) {
        spdlog::debug("PluginProcess: Closing stdin fd={} to signal EOF", stdin_fd_.get());
        stdin_fd_.reset();
    }
}

#endif // !_WIN32

// ============================================================================
// Windows Implementation
// ============================================================================

#ifdef _WIN32

PluginProcess::Impl::Impl(PluginProcessConfig config) : config_{std::move(config)} {
    spdlog::debug("PluginProcess: Spawning process: {}", config_.executable.string());
    state_.store(ProcessState::Starting, std::memory_order_release);
    start_time_ = std::chrono::steady_clock::now();

    try {
        setup_pipes();
        spawn_process();
        start_io_threads();
        state_.store(ProcessState::Ready, std::memory_order_release);
    } catch (...) {
        state_.store(ProcessState::Failed, std::memory_order_release);
        throw;
    }
}

PluginProcess::Impl::~Impl() {
    if (is_alive()) {
        terminate(std::chrono::seconds{5});
    }
    stop_io_threads();

    // Close remaining handles (stdout/stderr may already be closed by stop_io_threads)
    if (stdin_write_ != INVALID_HANDLE_VALUE)
        CloseHandle(stdin_write_);
    if (stdout_read_ != INVALID_HANDLE_VALUE)
        CloseHandle(stdout_read_);
    if (stderr_read_ != INVALID_HANDLE_VALUE)
        CloseHandle(stderr_read_);
    if (process_handle_ != INVALID_HANDLE_VALUE)
        CloseHandle(process_handle_);
    // Close Job Object - this will terminate any remaining child processes
    // since we configured JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if (job_handle_ != INVALID_HANDLE_VALUE) {
        spdlog::debug("PluginProcess: Closing Job Object (will terminate child processes)");
        CloseHandle(job_handle_);
    }
}

void PluginProcess::Impl::setup_pipes() {
    SECURITY_ATTRIBUTES sa{sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE};

    HANDLE stdin_rd, stdin_wr, stdout_rd, stdout_wr, stderr_rd, stderr_wr;

    if (!CreatePipe(&stdin_rd, &stdin_wr, &sa, 0) || !CreatePipe(&stdout_rd, &stdout_wr, &sa, 0) ||
        !CreatePipe(&stderr_rd, &stderr_wr, &sa, 0)) {
        throw std::runtime_error("Failed to create pipes");
    }

    stdin_write_ = stdin_wr;
    stdout_read_ = stdout_rd;
    stderr_read_ = stderr_rd;

    // Store child ends for CreateProcess
    config_.env["__YAMS_STDIN_RD__"] = std::to_string(reinterpret_cast<uintptr_t>(stdin_rd));
    config_.env["__YAMS_STDOUT_WR__"] = std::to_string(reinterpret_cast<uintptr_t>(stdout_wr));
    config_.env["__YAMS_STDERR_WR__"] = std::to_string(reinterpret_cast<uintptr_t>(stderr_wr));
}

void PluginProcess::Impl::spawn_process() {
    // Create a Job Object to track this process and all its children
    // When the Job Object is closed (or parent process exits), all child processes are terminated
    job_handle_ = CreateJobObjectW(nullptr, nullptr);
    if (job_handle_ == nullptr) {
        spdlog::warn("PluginProcess: Failed to create Job Object (error {}), proceeding without",
                     GetLastError());
    } else {
        // Configure the Job Object to terminate all processes when it's closed
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION jobInfo{};
        jobInfo.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

        if (!SetInformationJobObject(job_handle_, JobObjectExtendedLimitInformation, &jobInfo,
                                     sizeof(jobInfo))) {
            spdlog::warn("PluginProcess: Failed to configure Job Object (error {})",
                         GetLastError());
            CloseHandle(job_handle_);
            job_handle_ = INVALID_HANDLE_VALUE;
        } else {
            spdlog::debug("PluginProcess: Created Job Object for child process cleanup");
        }
    }

    // Build command line
    // Build command line with proper escaping
    std::wstring cmdline = L"\"" + config_.executable.wstring() + L"\"";
    for (const auto& arg : config_.args) {
        cmdline += L" " + escape_arg(arg);
    }

    spdlog::info("PluginProcess: Spawning '{}' with {} args", config_.executable.string(),
                 config_.args.size());
    for (size_t i = 0; i < config_.args.size(); ++i) {
        spdlog::info("  arg[{}]: '{}'", i, config_.args[i]);
    }
    if (config_.workdir) {
        spdlog::info("  workdir: '{}'", config_.workdir->string());
    }

    // Build environment block
    // We need to either pass nullptr to inherit parent environment,
    // or provide a complete environment block with CREATE_UNICODE_ENVIRONMENT flag.
    // For simplicity, we'll inherit the parent environment and only set custom vars
    // by prepending them to the inherited environment.
    std::wstring envblock;
    bool hasCustomEnv = false;
    for (const auto& [key, value] : config_.env) {
        if (!key.starts_with("__YAMS_")) {
            envblock += std::wstring(key.begin(), key.end()) + L"=" +
                        std::wstring(value.begin(), value.end()) + L'\0';
            hasCustomEnv = true;
        }
    }

    // If we have custom env vars, we need to also copy parent environment
    // and add CREATE_UNICODE_ENVIRONMENT flag. Otherwise pass nullptr to inherit.
    LPVOID envPtr = nullptr;
    DWORD creationFlags = CREATE_NO_WINDOW;

    if (hasCustomEnv) {
        // Get parent environment and append to our block
        LPWCH parentEnv = GetEnvironmentStringsW();
        if (parentEnv) {
            // Find the end of parent environment (double null terminated)
            LPWCH p = parentEnv;
            while (*p || *(p + 1)) {
                p++;
            }
            p += 2; // Include final double null
            size_t parentLen = p - parentEnv;

            // Append parent env to our custom vars
            envblock.append(parentEnv, parentLen);
            FreeEnvironmentStringsW(parentEnv);
        } else {
            // No parent env, just terminate our block
            envblock += L'\0';
        }
        envPtr = envblock.data();
        creationFlags |= CREATE_UNICODE_ENVIRONMENT;
    }

    // Create process in suspended state so we can add it to Job Object before it starts
    creationFlags |= CREATE_SUSPENDED;

    STARTUPINFOW si{sizeof(STARTUPINFOW)};
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = reinterpret_cast<HANDLE>(std::stoull(config_.env.at("__YAMS_STDIN_RD__")));
    si.hStdOutput = reinterpret_cast<HANDLE>(std::stoull(config_.env.at("__YAMS_STDOUT_WR__")));
    si.hStdError = reinterpret_cast<HANDLE>(std::stoull(config_.env.at("__YAMS_STDERR_WR__")));

    PROCESS_INFORMATION pi{};

    if (!CreateProcessW(nullptr, cmdline.data(), nullptr, nullptr, TRUE, creationFlags, envPtr,
                        config_.workdir ? config_.workdir->wstring().c_str() : nullptr, &si, &pi)) {
        DWORD error = GetLastError();
        spdlog::error("CreateProcessW failed with error {}", error);
        if (job_handle_ != INVALID_HANDLE_VALUE) {
            CloseHandle(job_handle_);
            job_handle_ = INVALID_HANDLE_VALUE;
        }
        throw std::runtime_error("CreateProcessW failed with error " + std::to_string(error));
    }

    process_handle_ = pi.hProcess;
    process_id_ = pi.dwProcessId;

    // Assign process to Job Object before resuming it
    // This ensures all child processes spawned by this process are also in the Job
    if (job_handle_ != INVALID_HANDLE_VALUE) {
        if (!AssignProcessToJobObject(job_handle_, process_handle_)) {
            spdlog::warn("PluginProcess: Failed to assign process to Job Object (error {})",
                         GetLastError());
            // Continue anyway - process will still work, just without child cleanup guarantee
        } else {
            spdlog::debug("PluginProcess: Assigned process {} to Job Object", process_id_);
        }
    }

    // Resume the process now that it's in the Job Object
    ResumeThread(pi.hThread);
    CloseHandle(pi.hThread);

    // Close child ends
    CloseHandle(si.hStdInput);
    CloseHandle(si.hStdOutput);
    CloseHandle(si.hStdError);

    spdlog::info("PluginProcess: Spawned process {} (pid={})", config_.executable.string(),
                 process_id_);
}

void PluginProcess::Impl::terminate(std::chrono::milliseconds timeout) {
    if (!is_alive()) {
        return;
    }

    spdlog::info("PluginProcess: Terminating process {} (pid={})", config_.executable.string(),
                 process_id_);
    state_.store(ProcessState::ShuttingDown, std::memory_order_release);

    // Close stdin to signal EOF to the child process
    // This is the graceful way to tell a stdin-reading process to exit
    {
        std::lock_guard lock{stdin_mutex_};
        if (stdin_write_ != INVALID_HANDLE_VALUE) {
            // Flush before closing
            FlushFileBuffers(stdin_write_);
            CloseHandle(stdin_write_);
            stdin_write_ = INVALID_HANDLE_VALUE;
            spdlog::debug("PluginProcess: Closed stdin pipe to signal EOF");
        }
    }

    // On Windows, closing stdin pipe may not immediately signal EOF to child
    // due to buffering. Give a short grace period then check if process exited.
    auto grace_period = std::min(timeout, std::chrono::milliseconds{500});
    if (wait_for_exit(grace_period)) {
        spdlog::debug("PluginProcess: Process exited gracefully after stdin close");
        stop_io_threads(); // Stop I/O threads before marking terminated
        state_.store(ProcessState::Terminated, std::memory_order_release);
        return;
    }

    // Terminate the process tree using Job Object if available
    spdlog::debug("PluginProcess: Process did not exit after stdin close, terminating");
    if (job_handle_ != INVALID_HANDLE_VALUE) {
        // Terminate all processes in the Job Object (including any child processes)
        if (!TerminateJobObject(job_handle_, 0)) {
            spdlog::warn("PluginProcess: TerminateJobObject failed with error {}", GetLastError());
            // Fall back to TerminateProcess
            if (!TerminateProcess(process_handle_, 0)) {
                spdlog::warn("PluginProcess: TerminateProcess failed with error {}",
                             GetLastError());
            }
        } else {
            spdlog::debug("PluginProcess: Terminated Job Object (all child processes killed)");
        }
    } else {
        // No Job Object, terminate process directly
        if (!TerminateProcess(process_handle_, 0)) {
            spdlog::warn("PluginProcess: TerminateProcess failed with error {}", GetLastError());
        }
    }

    // Wait for termination to complete
    wait_for_exit(std::chrono::seconds{1});

    // Stop I/O threads - this closes stdout/stderr handles to unblock ReadFile
    stop_io_threads();

    state_.store(ProcessState::Terminated, std::memory_order_release);
}

bool PluginProcess::Impl::wait_for_exit(std::chrono::milliseconds timeout) {
    DWORD result = WaitForSingleObject(process_handle_, static_cast<DWORD>(timeout.count()));

    if (result == WAIT_OBJECT_0) {
        DWORD code;
        if (GetExitCodeProcess(process_handle_, &code)) {
            set_exit_code(static_cast<int>(code));
        }
        return true;
    }

    return false;
}

size_t PluginProcess::Impl::write_stdin(std::span<const std::byte> data) {
    std::lock_guard lock{stdin_mutex_};

    if (stdin_write_ == INVALID_HANDLE_VALUE || !is_alive()) {
        return 0;
    }

    DWORD written;
    if (!WriteFile(stdin_write_, data.data(), static_cast<DWORD>(data.size()), &written, nullptr)) {
        spdlog::error("PluginProcess: Failed to write to stdin");
        return 0;
    }

    return static_cast<size_t>(written);
}

void PluginProcess::Impl::close_stdin() {
    std::lock_guard lock{stdin_mutex_};

    if (stdin_write_ != INVALID_HANDLE_VALUE) {
        spdlog::debug("PluginProcess: Closing stdin to signal EOF");
        FlushFileBuffers(stdin_write_);
        CloseHandle(stdin_write_);
        stdin_write_ = INVALID_HANDLE_VALUE;
    }
}

#endif // _WIN32

// ============================================================================
// Common Implementation (Platform-Independent)
// ============================================================================

void PluginProcess::Impl::start_io_threads() {
    // Stdout pump thread (C++20 jthread with stop_token)
    stdout_thread_ = yams::compat::jthread{
        [this](yams::compat::stop_token stop) { read_stdout_loop(std::move(stop)); }};

    // Stderr pump thread
    if (config_.redirect_stderr) {
        stderr_thread_ = yams::compat::jthread{
            [this](yams::compat::stop_token stop) { read_stderr_loop(std::move(stop)); }};
    }
}

void PluginProcess::Impl::stop_io_threads() {
    spdlog::debug("PluginProcess: Stopping I/O threads");

    // Request stop first
    stdout_thread_.request_stop();
    stderr_thread_.request_stop();

#ifdef _WIN32
    // On Windows, ReadFile on a pipe blocks indefinitely. We must close the handles
    // to unblock the reader threads before joining them.
    spdlog::debug("PluginProcess: Closing pipe handles to unblock readers");
    if (stdout_read_ != INVALID_HANDLE_VALUE) {
        // Cancel any pending I/O on this handle
        CancelIoEx(stdout_read_, nullptr);
        CloseHandle(stdout_read_);
        stdout_read_ = INVALID_HANDLE_VALUE;
    }
    if (stderr_read_ != INVALID_HANDLE_VALUE) {
        CancelIoEx(stderr_read_, nullptr);
        CloseHandle(stderr_read_);
        stderr_read_ = INVALID_HANDLE_VALUE;
    }
#endif

    // Explicitly join the threads with timeout
    // jthread will join on destruction, but we do it explicitly here for clarity
    spdlog::debug("PluginProcess: Joining stdout thread");
    if (stdout_thread_.joinable()) {
        stdout_thread_.join();
    }
    spdlog::debug("PluginProcess: Joining stderr thread");
    if (stderr_thread_.joinable()) {
        stderr_thread_.join();
    }
    spdlog::debug("PluginProcess: I/O threads stopped");
}

void PluginProcess::Impl::read_stdout_loop(yams::compat::stop_token stop) {
    std::array<std::byte, 4096> buffer;

    auto append_bounded = [this](const std::byte* data, size_t count) {
        std::lock_guard lock{stdout_mutex_};
        const size_t buffered = stdout_buffer_.size() - stdout_read_pos_;
        if (buffered < kMaxStdoutBufferBytes) {
            const size_t avail = kMaxStdoutBufferBytes - buffered;
            const size_t to_copy = std::min(count, avail);
            stdout_buffer_.insert(stdout_buffer_.end(), data, data + to_copy);
            if (to_copy < count && !stdout_overflow_logged_) {
                stdout_overflow_logged_ = true;
                spdlog::error(
                    "PluginProcess: stdout buffer cap ({} bytes) reached; truncating excess output",
                    kMaxStdoutBufferBytes);
            }
        } else if (!stdout_overflow_logged_) {
            stdout_overflow_logged_ = true;
            spdlog::error(
                "PluginProcess: stdout buffer cap ({} bytes) reached; dropping excess output",
                kMaxStdoutBufferBytes);
        }
    };

    // Keep reading until EOF, error, or stop request.
    while (!stop.stop_requested()) {
#ifdef _WIN32
        // Check handle validity before blocking ReadFile call
        if (stdout_read_ == INVALID_HANDLE_VALUE) {
            break;
        }
        DWORD bytes_read = 0;
        if (ReadFile(stdout_read_, buffer.data(), static_cast<DWORD>(buffer.size()), &bytes_read,
                     nullptr) &&
            bytes_read > 0) {
            append_bounded(buffer.data(), static_cast<size_t>(bytes_read));
        } else {
            if (GetLastError() == ERROR_INVALID_HANDLE || stdout_read_ == INVALID_HANDLE_VALUE) {
                break;
            }
            if (bytes_read == 0) {
                break;
            }
            if (stop.stop_requested()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
#else
        if (!stdout_fd_.valid()) {
            break;
        }
        ssize_t bytes_read = read(stdout_fd_.get(), buffer.data(), buffer.size());
        if (bytes_read > 0) {
            append_bounded(buffer.data(), static_cast<size_t>(bytes_read));
        } else if (bytes_read == 0) {
            // EOF - pipe closed by writer (process exited)
            break;
        } else {
            if (errno == EINTR) {
                continue; // Re-check stop_requested() at loop top
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (stop.stop_requested()) {
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds{10});
                continue;
            }
            // Real error (EBADF, etc.) - exit loop
            break;
        }
#endif
    }
}

void PluginProcess::Impl::read_stderr_loop(yams::compat::stop_token stop) {
    std::array<std::byte, 4096> buffer;

    auto append_bounded = [this](const std::byte* data, size_t count) {
        {
            std::lock_guard lock{stderr_mutex_};
            if (stderr_buffer_.size() < kMaxStderrBufferBytes) {
                const size_t avail = kMaxStderrBufferBytes - stderr_buffer_.size();
                const size_t to_copy = std::min(count, avail);
                stderr_buffer_.insert(stderr_buffer_.end(), data, data + to_copy);
                if (to_copy < count && !stderr_overflow_logged_) {
                    stderr_overflow_logged_ = true;
                    spdlog::warn("PluginProcess: stderr buffer cap ({} bytes) reached; truncating "
                                 "excess output",
                                 kMaxStderrBufferBytes);
                }
            } else if (!stderr_overflow_logged_) {
                stderr_overflow_logged_ = true;
                spdlog::warn(
                    "PluginProcess: stderr buffer cap ({} bytes) reached; dropping excess output",
                    kMaxStderrBufferBytes);
            }
        }
        std::string_view msg = span_to_string_view(std::span<const std::byte>(data, count));
        spdlog::debug("Plugin stderr: {}", msg);
    };

    // Keep reading until EOF, error, or stop request.
    while (!stop.stop_requested()) {
#ifdef _WIN32
        if (stderr_read_ == INVALID_HANDLE_VALUE) {
            break;
        }
        DWORD bytes_read = 0;
        if (ReadFile(stderr_read_, buffer.data(), static_cast<DWORD>(buffer.size()), &bytes_read,
                     nullptr) &&
            bytes_read > 0) {
            append_bounded(buffer.data(), static_cast<size_t>(bytes_read));
        } else {
            if (GetLastError() == ERROR_INVALID_HANDLE || stderr_read_ == INVALID_HANDLE_VALUE) {
                break;
            }
            if (bytes_read == 0) {
                break;
            }
            if (stop.stop_requested()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds{10});
        }
#else
        if (!stderr_fd_.valid()) {
            break;
        }
        ssize_t bytes_read = read(stderr_fd_.get(), buffer.data(), buffer.size());
        if (bytes_read > 0) {
            append_bounded(buffer.data(), static_cast<size_t>(bytes_read));
        } else if (bytes_read == 0) {
            // EOF - pipe closed by writer (process exited)
            break;
        } else {
            if (errno == EINTR) {
                continue; // Re-check stop_requested() at loop top
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (stop.stop_requested()) {
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds{10});
                continue;
            }
            // Real error (EBADF, etc.) - exit loop
            break;
        }
#endif
    }
}

ProcessState PluginProcess::Impl::state() const noexcept {
    return state_.load(std::memory_order_acquire);
}

bool PluginProcess::Impl::is_alive() const noexcept {
    auto current_state = state();
    if (current_state != ProcessState::Starting && current_state != ProcessState::Ready &&
        current_state != ProcessState::Busy) {
        return false;
    }

#ifdef _WIN32
    // On Windows, additionally check if the process is actually still running
    if (process_handle_ != INVALID_HANDLE_VALUE) {
        DWORD exit_code;
        if (GetExitCodeProcess(process_handle_, &exit_code)) {
            // STILL_ACTIVE means process hasn't exited yet
            if (exit_code != STILL_ACTIVE) {
                state_.store(ProcessState::Terminated, std::memory_order_release);
                set_exit_code(static_cast<int>(exit_code));
                return false;
            }
        }
    }
#else
    // On Unix, check if the process is still running using kill with signal 0
    if (process_id_ > 0) {
        if (kill(process_id_, 0) == -1 && errno == ESRCH) {
            // Process doesn't exist anymore
            state_.store(ProcessState::Terminated, std::memory_order_release);
            return false;
        }
    }
#endif
    return true;
}

std::vector<std::byte> PluginProcess::Impl::read_stdout() {
    std::lock_guard lock{stdout_mutex_};
    return std::vector<std::byte>(stdout_buffer_.begin() + static_cast<ptrdiff_t>(stdout_read_pos_),
                                  stdout_buffer_.end());
}

void PluginProcess::Impl::consume_stdout(size_t bytes) {
    std::lock_guard lock{stdout_mutex_};
    const size_t buffered = stdout_buffer_.size() - stdout_read_pos_;
    if (bytes > 0 && bytes <= buffered) {
        stdout_read_pos_ += bytes;
        if (stdout_scan_pos_ < stdout_read_pos_) {
            stdout_scan_pos_ = stdout_read_pos_;
        }
        if (stdout_read_pos_ == stdout_buffer_.size()) {
            stdout_buffer_.clear();
            stdout_read_pos_ = 0;
            stdout_scan_pos_ = 0;
        } else if (stdout_read_pos_ >= 4096 && stdout_read_pos_ * 2 >= stdout_buffer_.size()) {
            stdout_buffer_.erase(stdout_buffer_.begin(),
                                 stdout_buffer_.begin() + static_cast<ptrdiff_t>(stdout_read_pos_));
            stdout_scan_pos_ -= stdout_read_pos_;
            stdout_read_pos_ = 0;
        }
    }
}

std::optional<std::string> PluginProcess::Impl::read_stdout_line() {
    std::lock_guard lock{stdout_mutex_};
    if (stdout_scan_pos_ < stdout_read_pos_) {
        stdout_scan_pos_ = stdout_read_pos_;
    }
    auto it = std::find(stdout_buffer_.begin() + static_cast<ptrdiff_t>(stdout_scan_pos_),
                        stdout_buffer_.end(), std::byte{'\n'});
    if (it == stdout_buffer_.end()) {
        stdout_scan_pos_ = stdout_buffer_.size();
        return std::nullopt;
    }
    const auto newline_pos = static_cast<size_t>(std::distance(stdout_buffer_.begin(), it));
    const size_t line_len = newline_pos - stdout_read_pos_;
    std::string line(reinterpret_cast<const char*>(stdout_buffer_.data() + stdout_read_pos_),
                     line_len);
    stdout_read_pos_ = newline_pos + 1;
    stdout_scan_pos_ = stdout_read_pos_;
    if (stdout_read_pos_ == stdout_buffer_.size()) {
        stdout_buffer_.clear();
        stdout_read_pos_ = 0;
        stdout_scan_pos_ = 0;
    } else if (stdout_read_pos_ >= 4096 && stdout_read_pos_ * 2 >= stdout_buffer_.size()) {
        stdout_buffer_.erase(stdout_buffer_.begin(),
                             stdout_buffer_.begin() + static_cast<ptrdiff_t>(stdout_read_pos_));
        stdout_scan_pos_ -= stdout_read_pos_;
        stdout_read_pos_ = 0;
    }
    return line;
}

std::vector<std::byte> PluginProcess::Impl::read_stderr() {
    std::lock_guard lock{stderr_mutex_};
    return stderr_buffer_;
}

int64_t PluginProcess::Impl::pid() const noexcept {
    return static_cast<int64_t>(process_id_);
}

std::chrono::milliseconds PluginProcess::Impl::uptime() const noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                                                 start_time_);
}

std::optional<int> PluginProcess::Impl::exit_code() const noexcept {
    if (!has_exit_code_.load(std::memory_order_acquire)) {
        return std::nullopt;
    }
    return exit_code_value_.load(std::memory_order_relaxed);
}

// ============================================================================
// PluginProcess Public Interface (forwards to Impl)
// ============================================================================

PluginProcess::PluginProcess(PluginProcessConfig config)
    : impl_{std::make_unique<Impl>(std::move(config))} {}

PluginProcess::~PluginProcess() = default;

PluginProcess::PluginProcess(PluginProcess&&) noexcept = default;
PluginProcess& PluginProcess::operator=(PluginProcess&&) noexcept = default;

ProcessState PluginProcess::state() const noexcept {
    return impl_->state();
}

bool PluginProcess::is_alive() const noexcept {
    return impl_->is_alive();
}

void PluginProcess::terminate(std::chrono::milliseconds timeout) {
    impl_->terminate(timeout);
}

std::vector<std::byte> PluginProcess::read_stdout() {
    return impl_->read_stdout();
}

void PluginProcess::consume_stdout(size_t bytes) {
    impl_->consume_stdout(bytes);
}

std::optional<std::string> PluginProcess::read_stdout_line() {
    return impl_->read_stdout_line();
}

std::vector<std::byte> PluginProcess::read_stderr() {
    return impl_->read_stderr();
}

size_t PluginProcess::write_stdin(std::span<const std::byte> data) {
    return impl_->write_stdin(data);
}

void PluginProcess::close_stdin() {
    impl_->close_stdin();
}

int64_t PluginProcess::pid() const noexcept {
    return impl_->pid();
}

std::chrono::milliseconds PluginProcess::uptime() const noexcept {
    return impl_->uptime();
}

bool PluginProcess::wait_for_exit(std::chrono::milliseconds timeout) {
    return impl_->wait_for_exit(timeout);
}

std::optional<int> PluginProcess::exit_code() const noexcept {
    return impl_->exit_code();
}

} // namespace yams::extraction
