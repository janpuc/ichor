// Low-level Linux system helpers for ichor-engine: positioned file/block I/O,
// strict fdatasync/fsync barriers, hole punching, block device probing,
// monotonic clocks, signal handling, and Unix domain socket IPC.

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <linux/falloc.h>
#include <linux/fs.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/file.h>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

static _Thread_local char g_last_err[512];
static atomic_int g_stop_requested = 0;

static void set_err(const char *msg, int errnum) {
    if (errnum != 0) {
        snprintf(g_last_err, sizeof(g_last_err), "%s: %s (errno %d)", msg, strerror(errnum), errnum);
    } else {
        snprintf(g_last_err, sizeof(g_last_err), "%s", msg);
    }
}

static int copy_path(const uint8_t *p, size_t n, char *out, size_t cap) {
    if (!p || n == 0 || n >= cap) {
        set_err("invalid path length", EINVAL);
        return -1;
    }
    memcpy(out, p, n);
    out[n] = '\0';
    return 0;
}

size_t ichor_last_error(uint8_t *buf, size_t cap) {
    size_t n = strlen(g_last_err);
    if (n > cap) n = cap;
    if (n > 0 && buf) memcpy(buf, g_last_err, n);
    return n;
}

static void on_signal(int sig) {
    (void)sig;
    atomic_store_explicit(&g_stop_requested, 1, memory_order_release);
}

int32_t ichor_install_signals(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, NULL) != 0) {
        set_err("sigaction SIGINT failed", errno);
        return -1;
    }
    if (sigaction(SIGTERM, &sa, NULL) != 0) {
        set_err("sigaction SIGTERM failed", errno);
        return -1;
    }
    signal(SIGPIPE, SIG_IGN);
    return 0;
}

int32_t ichor_stop_requested(void) {
    return atomic_load_explicit(&g_stop_requested, memory_order_acquire);
}

void ichor_request_stop(void) {
    atomic_store_explicit(&g_stop_requested, 1, memory_order_release);
}

uint64_t ichor_monotonic_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

uint64_t ichor_realtime_secs(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec;
}

void ichor_sleep_ms(uint64_t ms) {
    struct timespec ts;
    ts.tv_sec = (time_t)(ms / 1000ULL);
    ts.tv_nsec = (long)((ms % 1000ULL) * 1000000ULL);
    nanosleep(&ts, NULL);
}

// Open flags: bit 0 = O_RDWR (else O_RDONLY), bit 1 = O_CREAT, bit 2 = O_TRUNC,
// bit 3 = O_DIRECT, bit 4 = O_SYNC
int32_t ichor_fd_open(const uint8_t *path, size_t path_len, uint32_t flags, int32_t *out_fd) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    int oflags = (flags & 1u) ? O_RDWR : O_RDONLY;
    oflags |= O_CLOEXEC;
    if (flags & 2u) oflags |= O_CREAT;
    if (flags & 4u) oflags |= O_TRUNC;
    if (flags & 8u) oflags |= O_DIRECT;
    if (flags & 16u) oflags |= O_DSYNC;
    int fd = open(p, oflags, 0640);
    if (fd < 0) {
        set_err("open failed", errno);
        return -1;
    }
    *out_fd = fd;
    return 0;
}

int32_t ichor_fd_close(int32_t fd) {
    if (fd < 0) return 0;
    if (close(fd) != 0) {
        set_err("close failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_fd_pread_all(int32_t fd, uint64_t offset, uint8_t *buf, size_t len, uint64_t *out_read) {
    size_t done = 0;
    while (done < len) {
        ssize_t n = pread(fd, buf + done, len - done, (off_t)(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            set_err("pread failed", errno);
            return -1;
        }
        if (n == 0) break;
        done += (size_t)n;
    }
    *out_read = (uint64_t)done;
    return 0;
}

int32_t ichor_fd_pread_n(int32_t fd, uint64_t offset, uint8_t *buf, size_t cap, uint64_t want, uint64_t *out_read) {
    if (want > cap) {
        set_err("pread_n exceeds buffer capacity", EINVAL);
        return -1;
    }
    return ichor_fd_pread_all(fd, offset, buf, (size_t)want, out_read);
}

int32_t ichor_fd_pwrite_all(int32_t fd, uint64_t offset, const uint8_t *buf, size_t len) {
    size_t done = 0;
    while (done < len) {
        ssize_t n = pwrite(fd, buf + done, len - done, (off_t)(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            set_err("pwrite failed", errno);
            return -1;
        }
        if (n == 0) {
            set_err("pwrite returned zero", EIO);
            return -1;
        }
        done += (size_t)n;
    }
    return 0;
}

int32_t ichor_fd_fdatasync(int32_t fd) {
    if (fdatasync(fd) != 0) {
        set_err("fdatasync failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_fd_fsync(int32_t fd) {
    if (fsync(fd) != 0) {
        set_err("fsync failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_fd_truncate(int32_t fd, uint64_t len) {
    if (ftruncate(fd, (off_t)len) != 0) {
        set_err("ftruncate failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_fd_punch_hole(int32_t fd, uint64_t offset, uint64_t len) {
    if (len == 0) return 0;
    if (fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, (off_t)offset, (off_t)len) != 0) {
        // Ignore EOPNOTSUPP on filesystems or block devices without punch support
        if (errno == EOPNOTSUPP || errno == ENOSYS) return 0;
        set_err("fallocate punch hole failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_fd_size(int32_t fd, uint64_t *out_size, int32_t *out_is_block) {
    struct stat st;
    if (fstat(fd, &st) != 0) {
        set_err("fstat failed", errno);
        return -1;
    }
    if (S_ISBLK(st.st_mode)) {
        uint64_t bsz = 0;
        if (ioctl(fd, BLKGETSIZE64, &bsz) != 0) {
            set_err("ioctl BLKGETSIZE64 failed", errno);
            return -1;
        }
        *out_size = bsz;
        *out_is_block = 1;
        return 0;
    }
    *out_size = (uint64_t)st.st_size;
    *out_is_block = 0;
    return 0;
}

int32_t ichor_fd_flock(int32_t fd, int32_t exclusive, int32_t nonblocking) {
    int op = exclusive ? LOCK_EX : LOCK_SH;
    if (nonblocking) op |= LOCK_NB;
    if (flock(fd, op) != 0) {
        set_err("flock failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_sync_dir(const uint8_t *path, size_t path_len) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    int fd = open(p, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        set_err("open dir for fsync failed", errno);
        return -1;
    }
    int rc = fsync(fd);
    int saved = errno;
    close(fd);
    if (rc != 0) {
        set_err("fsync dir failed", saved);
        return -1;
    }
    return 0;
}

int32_t ichor_path_statvfs(const uint8_t *path, size_t path_len, uint64_t *out_total, uint64_t *out_avail) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    struct statvfs st;
    if (statvfs(p, &st) != 0) {
        set_err("statvfs failed", errno);
        return -1;
    }
    uint64_t fr = (uint64_t)st.f_frsize;
    if (fr == 0) fr = (uint64_t)st.f_bsize;
    *out_total = (uint64_t)st.f_blocks * fr;
    *out_avail = (uint64_t)st.f_bavail * fr;
    return 0;
}

int32_t ichor_path_is_block(const uint8_t *path, size_t path_len, int32_t *out_is_block) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    struct stat st;
    if (stat(p, &st) != 0) {
        *out_is_block = 0;
        return 0;
    }
    *out_is_block = S_ISBLK(st.st_mode) ? 1 : 0;
    return 0;
}

int32_t ichor_unlink(const uint8_t *path, size_t path_len) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    if (unlink(p) != 0 && errno != ENOENT) {
        set_err("unlink failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_rename(const uint8_t *old_path, size_t old_len, const uint8_t *new_path, size_t new_len) {
    char op[4096];
    char np[4096];
    if (copy_path(old_path, old_len, op, sizeof(op)) != 0) return -1;
    if (copy_path(new_path, new_len, np, sizeof(np)) != 0) return -1;
    if (rename(op, np) != 0) {
        set_err("rename failed", errno);
        return -1;
    }
    return 0;
}

void ichor_stderr_log(const uint8_t *msg, size_t len) {
    if (!msg || len == 0) return;
    size_t done = 0;
    while (done < len) {
        ssize_t n = write(STDERR_FILENO, msg + done, len - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) break;
        done += (size_t)n;
    }
}

// Unix domain socket server and client for local CSI and ichorctl IPC

int32_t ichor_path_exists(const uint8_t *path, size_t path_len) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return 0;
    struct stat st;
    return stat(p, &st) == 0 ? 1 : 0;
}

// Returns 1 if block device is currently mounted/held exclusively by the kernel
// (O_EXCL returns EBUSY), 0 if unused or missing, -1 on unexpected error.
int32_t ichor_block_dev_in_use(const uint8_t *path, size_t path_len) {
    char p[4096];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    int fd = open(p, O_RDONLY | O_EXCL | O_NONBLOCK | O_CLOEXEC);
    if (fd >= 0) {
        close(fd);
        return 0;
    }
    if (errno == EBUSY) return 1;
    if (errno == ENOENT) return 0;
    return -1;
}

int32_t ichor_unix_listen(const uint8_t *path, size_t path_len, int32_t *out_fd) {
    char p[108];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    unlink(p);
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        set_err("unix socket failed", errno);
        return -1;
    }
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path, p, strlen(p) + 1);
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        int saved = errno;
        close(fd);
        set_err("unix bind failed", saved);
        return -1;
    }
    chmod(p, 0660);
    if (listen(fd, 256) != 0) {
        int saved = errno;
        close(fd);
        set_err("unix listen failed", saved);
        return -1;
    }
    *out_fd = fd;
    return 0;
}

int32_t ichor_unix_connect(const uint8_t *path, size_t path_len, int32_t *out_fd) {
    char p[108];
    if (copy_path(path, path_len, p, sizeof(p)) != 0) return -1;
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        set_err("unix socket failed", errno);
        return -1;
    }
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path, p, strlen(p) + 1);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        int saved = errno;
        close(fd);
        set_err("unix connect failed", saved);
        return -1;
    }
    *out_fd = fd;
    return 0;
}

int32_t ichor_unix_accept(int32_t listen_fd, int32_t timeout_ms, int32_t *out_fd) {
    if (timeout_ms >= 0) {
        struct pollfd pfd;
        pfd.fd = listen_fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int ready = poll(&pfd, 1, timeout_ms);
        if (ready == 0) {
            *out_fd = -1;
            return 0;
        }
        if (ready < 0) {
            if (errno == EINTR) {
                *out_fd = -1;
                return 0;
            }
            set_err("poll accept failed", errno);
            return -1;
        }
    }
    int cfd = accept4(listen_fd, NULL, NULL, SOCK_CLOEXEC);
    if (cfd < 0) {
        if (errno == EINTR || errno == EAGAIN) {
            *out_fd = -1;
            return 0;
        }
        set_err("accept4 failed", errno);
        return -1;
    }
    struct timeval rtv;
    rtv.tv_sec = 5;
    rtv.tv_usec = 0;
    setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &rtv, sizeof(rtv));
    setsockopt(cfd, SOL_SOCKET, SO_SNDTIMEO, &rtv, sizeof(rtv));
    *out_fd = cfd;
    return 0;
}

int32_t ichor_stream_read(int32_t fd, uint8_t *buf, size_t len, uint64_t *out_read) {
    ssize_t n;
    do {
        n = read(fd, buf, len);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        set_err("stream read failed", errno);
        return -1;
    }
    *out_read = (uint64_t)n;
    return 0;
}

int32_t ichor_stream_write_all(int32_t fd, const uint8_t *buf, size_t len) {
    size_t done = 0;
    while (done < len) {
        ssize_t n = write(fd, buf + done, len - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            set_err("stream write failed", errno);
            return -1;
        }
        if (n == 0) {
            set_err("stream write returned zero", EPIPE);
            return -1;
        }
        done += (size_t)n;
    }
    return 0;
}

int32_t ichor_stream_read_exact(int32_t fd, uint8_t *buf, size_t len, uint64_t *out_read) {
    size_t done = 0;
    while (done < len) {
        ssize_t n = read(fd, buf + done, len - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            set_err("stream read_exact failed", errno);
            return -1;
        }
        if (n == 0) break;
        done += (size_t)n;
    }
    *out_read = (uint64_t)done;
    return 0;
}

int32_t ichor_tcp_listen(const uint8_t *host, size_t host_len, uint16_t port, int32_t *out_fd, uint16_t *out_port) {
    char h[256];
    if (host_len == 0) {
        strcpy(h, "0.0.0.0");
    } else if (copy_path(host, host_len, h, sizeof(h)) != 0) {
        return -1;
    }
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        set_err("tcp socket failed", errno);
        return -1;
    }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, h, &addr.sin_addr) != 1) {
        close(fd);
        set_err("invalid listen IPv4 address", EINVAL);
        return -1;
    }
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        int saved = errno;
        close(fd);
        set_err("tcp bind failed", saved);
        return -1;
    }
    if (listen(fd, 128) != 0) {
        int saved = errno;
        close(fd);
        set_err("tcp listen failed", saved);
        return -1;
    }
    socklen_t alen = sizeof(addr);
    if (getsockname(fd, (struct sockaddr *)&addr, &alen) == 0) {
        *out_port = ntohs(addr.sin_port);
    } else {
        *out_port = port;
    }
    *out_fd = fd;
    return 0;
}

int32_t ichor_tcp_accept(int32_t listen_fd, int32_t timeout_ms, int32_t *out_fd) {
    int rc = ichor_unix_accept(listen_fd, timeout_ms, out_fd);
    if (rc == 0 && *out_fd >= 0) {
        int one = 1;
        setsockopt(*out_fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    }
    return rc;
}

int32_t ichor_tcp_connect(const uint8_t *host, size_t host_len, uint16_t port, int32_t timeout_ms, int32_t *out_fd) {
    char h[256];
    if (copy_path(host, host_len, h, sizeof(h)) != 0) return -1;
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);

    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo *res = NULL;
    int grc = getaddrinfo(h, port_str, &hints, &res);
    if (grc != 0 || !res) {
        set_err("getaddrinfo failed", EINVAL);
        return -1;
    }

    int fd = socket(res->ai_family, res->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, res->ai_protocol);
    if (fd < 0) {
        int saved = errno;
        freeaddrinfo(res);
        set_err("tcp connect socket failed", saved);
        return -1;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    int connect_ms = timeout_ms > 0 ? timeout_ms : 5000;
    int rc = connect(fd, res->ai_addr, res->ai_addrlen);
    if (rc != 0) {
        int saved = errno;
        if (saved != EINPROGRESS && saved != EINTR) {
            close(fd);
            freeaddrinfo(res);
            set_err("tcp connect failed", saved);
            return -1;
        }
        uint64_t deadline_ns = ichor_monotonic_ns() + (uint64_t)connect_ms * 1000000ULL;
        for (;;) {
            if (ichor_stop_requested()) {
                close(fd);
                freeaddrinfo(res);
                set_err("tcp connect aborted on shutdown", ECANCELED);
                return -1;
            }
            uint64_t now_ns = ichor_monotonic_ns();
            if (now_ns >= deadline_ns) {
                close(fd);
                freeaddrinfo(res);
                set_err("tcp connect timed out", ETIMEDOUT);
                return -1;
            }
            int rem_ms = (int)((deadline_ns - now_ns + 999999ULL) / 1000000ULL);
            if (rem_ms > 200) rem_ms = 200;
            struct pollfd pfd;
            pfd.fd = fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            int prc = poll(&pfd, 1, rem_ms);
            if (prc < 0) {
                if (errno == EINTR) continue;
                int psaved = errno;
                close(fd);
                freeaddrinfo(res);
                set_err("tcp connect poll failed", psaved);
                return -1;
            }
            if (prc > 0) {
                int so_err = 0;
                socklen_t slen = sizeof(so_err);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) != 0) {
                    int gsaved = errno;
                    close(fd);
                    freeaddrinfo(res);
                    set_err("tcp connect getsockopt failed", gsaved);
                    return -1;
                }
                if (so_err != 0) {
                    close(fd);
                    freeaddrinfo(res);
                    set_err("tcp connect failed", so_err);
                    return -1;
                }
                break;
            }
        }
    }

    int fl = fcntl(fd, F_GETFL, 0);
    if (fl >= 0) {
        (void)fcntl(fd, F_SETFL, fl & ~O_NONBLOCK);
    }
    int io_ms = timeout_ms >= 5000 ? timeout_ms : 5000;
    struct timeval tv;
    tv.tv_sec = io_ms / 1000;
    tv.tv_usec = (io_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    freeaddrinfo(res);
    *out_fd = fd;
    return 0;
}

// Polls an array of file descriptors for POLLIN in a single syscall.
// Writes 1 to out_ready[i] when fds[i] is readable (or hung up/errored), else 0.
int32_t ichor_poll_fds(const int32_t *fds, size_t n, int32_t timeout_ms, uint8_t *out_ready, size_t out_n) {
    if (n == 0) {
        if (timeout_ms > 0) ichor_sleep_ms((uint64_t)timeout_ms);
        return 0;
    }
    size_t count = n < out_n ? n : out_n;
    struct pollfd stack_pfds[128];
    struct pollfd *pfds = stack_pfds;
    if (count > 128) {
        pfds = (struct pollfd *)calloc(count, sizeof(struct pollfd));
        if (!pfds) {
            set_err("calloc pollfds failed", ENOMEM);
            return -1;
        }
    }
    for (size_t i = 0; i < count; i++) {
        pfds[i].fd = fds[i];
        pfds[i].events = POLLIN;
        pfds[i].revents = 0;
        out_ready[i] = 0;
    }
    int rc = poll(pfds, (nfds_t)count, timeout_ms);
    if (rc < 0) {
        int saved = errno;
        if (pfds != stack_pfds) free(pfds);
        if (saved == EINTR) return 0;
        set_err("poll failed", saved);
        return -1;
    }
    if (rc > 0) {
        for (size_t i = 0; i < count; i++) {
            if (pfds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
                out_ready[i] = 1;
            }
        }
    }
    if (pfds != stack_pfds) free(pfds);
    return rc;
}

int32_t ichor_eventfd_new(int32_t *out_fd) {
    int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        set_err("eventfd failed", errno);
        return -1;
    }
    *out_fd = fd;
    return 0;
}

void ichor_eventfd_signal(int32_t fd) {
    if (fd < 0) return;
    uint64_t one = 1;
    ssize_t n = write(fd, &one, sizeof(one));
    (void)n;
}

void ichor_eventfd_drain(int32_t fd) {
    if (fd < 0) return;
    uint64_t val = 0;
    ssize_t n = read(fd, &val, sizeof(val));
    (void)n;
}

void ichor_malloc_trim(void) {
#if defined(__GLIBC__)
    (void)malloc_trim(0);
#endif
}
