// Linux ublk + raw io_uring (SQE128/CQE32) data plane shim for ichor-engine.
// Zero external liburing dependency: talks directly to the kernel via
// SYS_io_uring_setup, SYS_io_uring_enter, SYS_io_uring_register, /dev/ublk-control,
// and /dev/ublkcN. Supports UBLK_F_USER_RECOVERY and UBLK_F_USER_RECOVERY_REISSUE
// so running Kubernetes pods survive ichor-engine restarts without I/O errors.

#include <errno.h>
#include <fcntl.h>
#include <linux/io_uring.h>
#include <linux/ublk_cmd.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/poll.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef IORING_FEAT_SINGLE_MMAP
#define IORING_FEAT_SINGLE_MMAP (1U << 0)
#endif

#ifndef UBLK_CTRL_DEV
#define UBLK_CTRL_DEV "/dev/ublk-control"
#endif

static _Thread_local char g_ublk_err[512];

static void ublk_set_err(const char *msg, int errnum) {
    if (errnum != 0) {
        snprintf(g_ublk_err, sizeof(g_ublk_err), "%s: %s (errno %d)", msg, strerror(errnum), errnum);
    } else {
        snprintf(g_ublk_err, sizeof(g_ublk_err), "%s", msg);
    }
}

size_t ichor_ublk_last_error(uint8_t *buf, size_t cap) {
    size_t n = strlen(g_ublk_err);
    if (n > cap) n = cap;
    if (n > 0 && buf) memcpy(buf, g_ublk_err, n);
    return n;
}

static inline int sys_io_uring_setup(unsigned entries, struct io_uring_params *p) {
    return (int)syscall(SYS_io_uring_setup, entries, p);
}

static inline int sys_io_uring_enter(int fd, unsigned to_submit, unsigned min_complete, unsigned flags) {
    return (int)syscall(SYS_io_uring_enter, fd, to_submit, min_complete, flags, NULL, 0);
}

static inline int sys_io_uring_register(int fd, unsigned opcode, void *arg, unsigned nr_args) {
    return (int)syscall(SYS_io_uring_register, fd, opcode, arg, nr_args);
}

struct raw_ring {
    int fd;
    void *sq_ptr;
    size_t sq_mmap_len;
    void *cq_ptr;
    size_t cq_mmap_len;
    uint8_t *sqes;
    size_t sqes_mmap_len;
    uint32_t *sq_head;
    uint32_t *sq_tail;
    uint32_t *sq_mask;
    uint32_t *sq_array;
    uint32_t *cq_head;
    uint32_t *cq_tail;
    uint32_t *cq_mask;
    uint8_t *cqes;
    uint32_t sqe_stride;
    uint32_t cqe_stride;
    int single_mmap;
};

static int raw_ring_init(struct raw_ring *r, uint32_t entries) {
    memset(r, 0, sizeof(*r));
    r->fd = -1;
    struct io_uring_params p;
    memset(&p, 0, sizeof(p));
    p.flags = IORING_SETUP_SQE128 | IORING_SETUP_CQE32;

    int fd = sys_io_uring_setup(entries, &p);
    if (fd < 0) {
        ublk_set_err("io_uring_setup(SQE128|CQE32) failed", errno);
        return -1;
    }
    r->fd = fd;
    r->sqe_stride = 128;
    r->cqe_stride = 32;
    r->single_mmap = (p.features & IORING_FEAT_SINGLE_MMAP) ? 1 : 0;

    size_t sq_len = p.sq_off.array + p.sq_entries * sizeof(uint32_t);
    size_t cq_len = p.cq_off.cqes + p.cq_entries * r->cqe_stride;
    if (r->single_mmap && cq_len > sq_len) sq_len = cq_len;

    r->sq_ptr = mmap(NULL, sq_len, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_SQ_RING);
    if (r->sq_ptr == MAP_FAILED) {
        r->sq_ptr = NULL;
        ublk_set_err("mmap SQ ring failed", errno);
        close(fd);
        r->fd = -1;
        return -1;
    }
    r->sq_mmap_len = sq_len;

    if (r->single_mmap) {
        r->cq_ptr = r->sq_ptr;
        r->cq_mmap_len = 0;
    } else {
        r->cq_ptr = mmap(NULL, cq_len, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_CQ_RING);
        if (r->cq_ptr == MAP_FAILED) {
            r->cq_ptr = NULL;
            ublk_set_err("mmap CQ ring failed", errno);
            munmap(r->sq_ptr, r->sq_mmap_len);
            close(fd);
            r->fd = -1;
            return -1;
        }
        r->cq_mmap_len = cq_len;
    }

    r->sqes_mmap_len = (size_t)p.sq_entries * r->sqe_stride;
    r->sqes = mmap(NULL, r->sqes_mmap_len, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, IORING_OFF_SQES);
    if (r->sqes == MAP_FAILED) {
        r->sqes = NULL;
        ublk_set_err("mmap SQEs failed", errno);
        if (!r->single_mmap && r->cq_ptr) munmap(r->cq_ptr, r->cq_mmap_len);
        munmap(r->sq_ptr, r->sq_mmap_len);
        close(fd);
        r->fd = -1;
        return -1;
    }

    uint8_t *sqb = (uint8_t *)r->sq_ptr;
    uint8_t *cqb = (uint8_t *)r->cq_ptr;
    r->sq_head = (uint32_t *)(sqb + p.sq_off.head);
    r->sq_tail = (uint32_t *)(sqb + p.sq_off.tail);
    r->sq_mask = (uint32_t *)(sqb + p.sq_off.ring_mask);
    r->sq_array = (uint32_t *)(sqb + p.sq_off.array);
    r->cq_head = (uint32_t *)(cqb + p.cq_off.head);
    r->cq_tail = (uint32_t *)(cqb + p.cq_off.tail);
    r->cq_mask = (uint32_t *)(cqb + p.cq_off.ring_mask);
    r->cqes = cqb + p.cq_off.cqes;
    return 0;
}

static void raw_ring_destroy(struct raw_ring *r) {
    if (r->sqes) munmap(r->sqes, r->sqes_mmap_len);
    if (!r->single_mmap && r->cq_ptr) munmap(r->cq_ptr, r->cq_mmap_len);
    if (r->sq_ptr) munmap(r->sq_ptr, r->sq_mmap_len);
    if (r->fd >= 0) close(r->fd);
    memset(r, 0, sizeof(*r));
    r->fd = -1;
}

static struct io_uring_sqe *raw_ring_get_sqe(struct raw_ring *r) {
    uint32_t head = atomic_load_explicit((_Atomic uint32_t *)r->sq_head, memory_order_acquire);
    uint32_t tail = *r->sq_tail;
    uint32_t mask = *r->sq_mask;
    if ((tail - head) > mask) return NULL;
    uint32_t idx = tail & mask;
    r->sq_array[idx] = idx;
    struct io_uring_sqe *sqe = (struct io_uring_sqe *)(r->sqes + (size_t)idx * r->sqe_stride);
    memset(sqe, 0, r->sqe_stride);
    return sqe;
}

static void raw_ring_advance_sq(struct raw_ring *r, uint32_t n) {
    atomic_store_explicit((_Atomic uint32_t *)r->sq_tail, *r->sq_tail + n, memory_order_release);
}

static int raw_ring_peek_cqe(struct raw_ring *r, struct io_uring_cqe **out) {
    uint32_t head = *r->cq_head;
    uint32_t tail = atomic_load_explicit((_Atomic uint32_t *)r->cq_tail, memory_order_acquire);
    if (head == tail) return 0;
    uint32_t idx = head & (*r->cq_mask);
    *out = (struct io_uring_cqe *)(r->cqes + (size_t)idx * r->cqe_stride);
    return 1;
}

static void raw_ring_seen_cqe(struct raw_ring *r) {
    atomic_store_explicit((_Atomic uint32_t *)r->cq_head, *r->cq_head + 1, memory_order_release);
}

// Synchronous control command over /dev/ublk-control
static int ublk_ctrl_cmd(int ctrl_fd, uint32_t cmd_op, const struct ublksrv_ctrl_cmd *cmd) {
    struct raw_ring ring;
    if (raw_ring_init(&ring, 4) != 0) return -1;

    struct io_uring_sqe *sqe = raw_ring_get_sqe(&ring);
    if (!sqe) {
        raw_ring_destroy(&ring);
        ublk_set_err("ctrl ring full", EBUSY);
        return -1;
    }
    sqe->opcode = IORING_OP_URING_CMD;
    sqe->fd = ctrl_fd;
    sqe->cmd_op = cmd_op;
    sqe->user_data = 1;
    memcpy(sqe->cmd, cmd, sizeof(*cmd));
    raw_ring_advance_sq(&ring, 1);

    int rc;
    do {
        rc = sys_io_uring_enter(ring.fd, 1, 1, IORING_ENTER_GETEVENTS);
    } while (rc < 0 && errno == EINTR);
    if (rc < 0) {
        int saved = errno;
        raw_ring_destroy(&ring);
        ublk_set_err("ctrl io_uring_enter failed", saved);
        return -1;
    }

    struct io_uring_cqe *cqe = NULL;
    if (!raw_ring_peek_cqe(&ring, &cqe)) {
        raw_ring_destroy(&ring);
        ublk_set_err("ctrl missing cqe", EIO);
        return -1;
    }
    int res = cqe->res;
    raw_ring_seen_cqe(&ring);
    raw_ring_destroy(&ring);

    if (res < 0) {
        ublk_set_err("ublk ctrl command failed", -res);
        return res;
    }
    return res;
}

struct ichor_ublk_dev {
    int ctrl_fd;
    int char_fd;
    uint32_t dev_id;
    uint16_t queue_depth;
    uint32_t max_io_bytes;
    uint64_t size_bytes;
    struct raw_ring io_ring;
    struct ublksrv_io_desc *io_descs;
    size_t io_descs_len;
    uint8_t **tag_bufs;
    pthread_t start_thread;
    int start_thread_active;
    atomic_int start_result;
    int is_recovery;
};

static void *ublk_start_worker(void *arg) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)arg;
    struct ublksrv_ctrl_cmd cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.dev_id = d->dev_id;
    cmd.queue_id = (uint16_t)-1;
    cmd.data[0] = (uint64_t)getpid();
    uint32_t op = d->is_recovery ? UBLK_U_CMD_END_USER_RECOVERY : UBLK_U_CMD_START_DEV;
    int rc = ublk_ctrl_cmd(d->ctrl_fd, op, &cmd);
    atomic_store_explicit(&d->start_result, rc, memory_order_release);
    return NULL;
}

static size_t align_page(size_t n) {
    long ps = sysconf(_SC_PAGESIZE);
    size_t p = (ps > 0) ? (size_t)ps : 4096;
    return (n + p - 1) & ~(p - 1);
}

static int ublk_setup_data_queue(struct ichor_ublk_dev *d) {
    char cpath[64];
    snprintf(cpath, sizeof(cpath), "/dev/ublkc%u", d->dev_id);
    d->char_fd = open(cpath, O_RDWR | O_CLOEXEC);
    if (d->char_fd < 0) {
        ublk_set_err("open /dev/ublkcN failed", errno);
        return -1;
    }

    size_t desc_bytes = align_page((size_t)d->queue_depth * sizeof(struct ublksrv_io_desc));
    d->io_descs = mmap(NULL, desc_bytes, PROT_READ, MAP_SHARED | MAP_POPULATE, d->char_fd, UBLKSRV_CMD_BUF_OFFSET);
    if (d->io_descs == MAP_FAILED) {
        d->io_descs = NULL;
        ublk_set_err("mmap ublkc io_desc failed", errno);
        return -1;
    }
    d->io_descs_len = desc_bytes;

    d->tag_bufs = calloc(d->queue_depth, sizeof(uint8_t *));
    if (!d->tag_bufs) {
        ublk_set_err("calloc tag_bufs failed", ENOMEM);
        return -1;
    }
    for (uint16_t t = 0; t < d->queue_depth; t++) {
        // Demand-zero anonymous mmap keeps idle ublk device RSS near zero until touched.
        void *p = mmap(NULL, d->max_io_bytes, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) {
            ublk_set_err("mmap tag buf failed", errno);
            return -1;
        }
        d->tag_bufs[t] = (uint8_t *)p;
    }

    uint32_t ring_entries = d->queue_depth;
    if (ring_entries < 32) ring_entries = 32;
    if (raw_ring_init(&d->io_ring, ring_entries) != 0) return -1;

    int reg_fds[1] = { d->char_fd };
    if (sys_io_uring_register(d->io_ring.fd, IORING_REGISTER_FILES, reg_fds, 1) < 0) {
        ublk_set_err("io_uring_register(FILES) failed", errno);
        return -1;
    }

    // Submit initial FETCH_REQ for every tag
    for (uint16_t t = 0; t < d->queue_depth; t++) {
        struct io_uring_sqe *sqe = raw_ring_get_sqe(&d->io_ring);
        if (!sqe) {
            ublk_set_err("io ring exhausted during FETCH_REQ", ENOBUFS);
            return -1;
        }
        sqe->opcode = IORING_OP_URING_CMD;
        sqe->flags = IOSQE_FIXED_FILE;
        sqe->fd = 0;
        sqe->cmd_op = UBLK_U_IO_FETCH_REQ;
        sqe->user_data = (uint64_t)t;
        struct ublksrv_io_cmd *ic = (struct ublksrv_io_cmd *)sqe->cmd;
        ic->q_id = 0;
        ic->tag = t;
        ic->addr = (uint64_t)(uintptr_t)d->tag_bufs[t];
        raw_ring_advance_sq(&d->io_ring, 1);
    }

    int sub = sys_io_uring_enter(d->io_ring.fd, d->queue_depth, 0, 0);
    if (sub < 0) {
        ublk_set_err("initial FETCH_REQ submit failed", errno);
        return -1;
    }
    return 0;
}

static void ublk_free_dev(struct ichor_ublk_dev *d) {
    if (!d) return;
    if (d->start_thread_active) {
        pthread_join(d->start_thread, NULL);
        d->start_thread_active = 0;
    }
    raw_ring_destroy(&d->io_ring);
    if (d->tag_bufs) {
        for (uint16_t t = 0; t < d->queue_depth; t++) {
            if (d->tag_bufs[t]) {
                munmap(d->tag_bufs[t], d->max_io_bytes);
            }
        }
        free(d->tag_bufs);
    }
    if (d->io_descs) munmap(d->io_descs, d->io_descs_len);
    if (d->char_fd >= 0) close(d->char_fd);
    if (d->ctrl_fd >= 0) close(d->ctrl_fd);
    free(d);
}

// Probes whether /dev/ublk-control exists and ublk_drv is loaded.
int32_t ichor_ublk_available(void) {
    int fd = open(UBLK_CTRL_DEV, O_RDWR | O_CLOEXEC);
    if (fd < 0) return 0;
    close(fd);
    return 1;
}

// Queries state of an existing ublk device (-1 if not found, else UBLK_S_DEV_*).
int32_t ichor_ublk_device_state(uint32_t dev_id) {
    int cfd = open(UBLK_CTRL_DEV, O_RDWR | O_CLOEXEC);
    if (cfd < 0) return -1;
    struct ublksrv_ctrl_dev_info info;
    memset(&info, 0, sizeof(info));
    struct ublksrv_ctrl_cmd cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.dev_id = dev_id;
    cmd.queue_id = (uint16_t)-1;
    cmd.addr = (uint64_t)(uintptr_t)&info;
    cmd.len = sizeof(info);
    int rc = ublk_ctrl_cmd(cfd, UBLK_U_CMD_GET_DEV_INFO, &cmd);
    close(cfd);
    if (rc < 0) return -1;
    return (int32_t)info.state;
}

static int ublk_apply_params(int ctrl_fd, uint32_t dev_id, uint64_t size_bytes, uint32_t max_io_bytes) {
    struct ublk_params params;
    memset(&params, 0, sizeof(params));
    params.len = sizeof(params);
    params.types = UBLK_PARAM_TYPE_BASIC | UBLK_PARAM_TYPE_DISCARD;
    params.basic.attrs = UBLK_ATTR_VOLATILE_CACHE | UBLK_ATTR_FUA;
    params.basic.logical_bs_shift = 12;   // 4096 B
    params.basic.physical_bs_shift = 12;  // 4096 B
    params.basic.io_opt_shift = 16;       // 64 KiB extent size
    params.basic.io_min_shift = 12;
    params.basic.max_sectors = max_io_bytes >> 9;
    params.basic.chunk_sectors = 128;     // 64 KiB
    params.basic.dev_sectors = size_bytes >> 9;
    params.discard.discard_alignment = 0;
    params.discard.discard_granularity = 65536;
    params.discard.max_discard_sectors = 131072;      // 64 MiB
    params.discard.max_write_zeroes_sectors = 131072; // 64 MiB
    params.discard.max_discard_segments = 1;

    struct ublksrv_ctrl_cmd cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.dev_id = dev_id;
    cmd.queue_id = (uint16_t)-1;
    cmd.addr = (uint64_t)(uintptr_t)&params;
    cmd.len = sizeof(params);
    return ublk_ctrl_cmd(ctrl_fd, UBLK_U_CMD_SET_PARAMS, &cmd);
}

// Creates a new /dev/ublkbN device with UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE.
int32_t ichor_ublk_create(
    int32_t dev_id_hint,
    uint64_t size_bytes,
    uint16_t queue_depth,
    uint32_t max_io_bytes,
    uint64_t *out_handle,
    uint32_t *out_dev_id
) {
    if (queue_depth == 0 || queue_depth > 256) queue_depth = 32;
    if (max_io_bytes < 65536) max_io_bytes = 262144;

    struct ichor_ublk_dev *d = calloc(1, sizeof(*d));
    if (!d) {
        ublk_set_err("calloc ublk_dev failed", ENOMEM);
        return -1;
    }
    d->ctrl_fd = -1;
    d->char_fd = -1;
    d->io_ring.fd = -1;
    d->queue_depth = queue_depth;
    d->max_io_bytes = max_io_bytes;
    d->size_bytes = size_bytes;
    d->is_recovery = 0;
    atomic_store(&d->start_result, 0);

    d->ctrl_fd = open(UBLK_CTRL_DEV, O_RDWR | O_CLOEXEC);
    if (d->ctrl_fd < 0) {
        ublk_set_err("open /dev/ublk-control failed", errno);
        ublk_free_dev(d);
        return -1;
    }

    struct ublksrv_ctrl_dev_info info;
    memset(&info, 0, sizeof(info));
    info.nr_hw_queues = 1;
    info.queue_depth = queue_depth;
    info.max_io_buf_bytes = max_io_bytes;
    info.dev_id = (dev_id_hint < 0) ? (uint32_t)-1 : (uint32_t)dev_id_hint;
    info.ublksrv_pid = getpid();
    info.flags = UBLK_F_USER_RECOVERY | UBLK_F_USER_RECOVERY_REISSUE | UBLK_F_CMD_IOCTL_ENCODE;

    struct ublksrv_ctrl_cmd cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.dev_id = info.dev_id;
    cmd.queue_id = (uint16_t)-1;
    cmd.addr = (uint64_t)(uintptr_t)&info;
    cmd.len = sizeof(info);

    if (ublk_ctrl_cmd(d->ctrl_fd, UBLK_U_CMD_ADD_DEV, &cmd) < 0) {
        ublk_free_dev(d);
        return -1;
    }
    d->dev_id = info.dev_id;

    if (ublk_apply_params(d->ctrl_fd, d->dev_id, size_bytes, max_io_bytes) < 0) {
        struct ublksrv_ctrl_cmd del_cmd;
        memset(&del_cmd, 0, sizeof(del_cmd));
        del_cmd.dev_id = d->dev_id;
        del_cmd.queue_id = (uint16_t)-1;
        ublk_ctrl_cmd(d->ctrl_fd, UBLK_U_CMD_DEL_DEV, &del_cmd);
        ublk_free_dev(d);
        return -1;
    }

    if (ublk_setup_data_queue(d) != 0) {
        struct ublksrv_ctrl_cmd del_cmd;
        memset(&del_cmd, 0, sizeof(del_cmd));
        del_cmd.dev_id = d->dev_id;
        del_cmd.queue_id = (uint16_t)-1;
        ublk_ctrl_cmd(d->ctrl_fd, UBLK_U_CMD_DEL_DEV, &del_cmd);
        ublk_free_dev(d);
        return -1;
    }

    // Launch START_DEV asynchronously while the caller enters the poll loop
    if (pthread_create(&d->start_thread, NULL, ublk_start_worker, d) != 0) {
        ublk_set_err("pthread_create START_DEV failed", errno);
        ublk_free_dev(d);
        return -1;
    }
    d->start_thread_active = 1;

    *out_handle = (uint64_t)(uintptr_t)d;
    *out_dev_id = d->dev_id;
    return 0;
}

// Reconnects to a quiesced /dev/ublkcN after ichor-engine restart (UBLK_F_USER_RECOVERY).
int32_t ichor_ublk_recover(
    uint32_t dev_id,
    uint64_t size_bytes,
    uint16_t queue_depth,
    uint32_t max_io_bytes,
    uint64_t *out_handle
) {
    if (queue_depth == 0 || queue_depth > 256) queue_depth = 32;
    if (max_io_bytes < 65536) max_io_bytes = 262144;

    struct ichor_ublk_dev *d = calloc(1, sizeof(*d));
    if (!d) {
        ublk_set_err("calloc ublk_dev failed", ENOMEM);
        return -1;
    }
    d->ctrl_fd = -1;
    d->char_fd = -1;
    d->io_ring.fd = -1;
    d->dev_id = dev_id;
    d->queue_depth = queue_depth;
    d->max_io_bytes = max_io_bytes;
    d->size_bytes = size_bytes;
    d->is_recovery = 1;
    atomic_store(&d->start_result, 0);

    d->ctrl_fd = open(UBLK_CTRL_DEV, O_RDWR | O_CLOEXEC);
    if (d->ctrl_fd < 0) {
        ublk_set_err("open /dev/ublk-control failed", errno);
        ublk_free_dev(d);
        return -1;
    }

    // Preserve the existing kernel device's queue_depth and max_io_buf_bytes
    // across upgrades even when defaults change for newly created devices.
    struct ublksrv_ctrl_dev_info existing_info;
    memset(&existing_info, 0, sizeof(existing_info));
    struct ublksrv_ctrl_cmd info_cmd;
    memset(&info_cmd, 0, sizeof(info_cmd));
    info_cmd.dev_id = dev_id;
    info_cmd.queue_id = (uint16_t)-1;
    info_cmd.addr = (uint64_t)(uintptr_t)&existing_info;
    info_cmd.len = sizeof(existing_info);
    if (ublk_ctrl_cmd(d->ctrl_fd, UBLK_U_CMD_GET_DEV_INFO, &info_cmd) == 0) {
        if (existing_info.queue_depth > 0 && existing_info.queue_depth <= 256) {
            d->queue_depth = existing_info.queue_depth;
        }
        if (existing_info.max_io_buf_bytes >= 65536) {
            d->max_io_bytes = existing_info.max_io_buf_bytes;
        }
    }

    struct ublksrv_ctrl_cmd cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.dev_id = dev_id;
    cmd.queue_id = (uint16_t)-1;
    if (ublk_ctrl_cmd(d->ctrl_fd, UBLK_U_CMD_START_USER_RECOVERY, &cmd) < 0) {
        ublk_free_dev(d);
        return -1;
    }

    if (ublk_setup_data_queue(d) != 0) {
        ublk_free_dev(d);
        return -1;
    }

    if (pthread_create(&d->start_thread, NULL, ublk_start_worker, d) != 0) {
        ublk_set_err("pthread_create END_USER_RECOVERY failed", errno);
        ublk_free_dev(d);
        return -1;
    }
    d->start_thread_active = 1;

    *out_handle = (uint64_t)(uintptr_t)d;
    return 0;
}

// Updates device capacity on live resize.
int32_t ichor_ublk_ring_fd(uint64_t handle) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d) return -1;
    return d->io_ring.fd;
}

#ifndef ICHOR_UBLK_U_CMD_UPDATE_SIZE
#define ICHOR_UBLK_U_CMD_UPDATE_SIZE _IOWR('u', 0x15, struct ublksrv_ctrl_cmd)
#endif

int32_t ichor_ublk_resize(uint64_t handle, uint64_t new_size_bytes) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d) return -1;
    // Try Linux 6.16+ live online UPDATE_SIZE first (instant, zero disruption on LIVE devices)
    struct ublksrv_ctrl_cmd cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.dev_id = d->dev_id;
    cmd.queue_id = (uint16_t)-1;
    cmd.data[0] = new_size_bytes >> 9;
    if (ublk_ctrl_cmd(d->ctrl_fd, ICHOR_UBLK_U_CMD_UPDATE_SIZE, &cmd) == 0) {
        d->size_bytes = new_size_bytes;
        return 0;
    }
    if (ublk_apply_params(d->ctrl_fd, d->dev_id, new_size_bytes, d->max_io_bytes) < 0) {
        return -1;
    }
    d->size_bytes = new_size_bytes;
    return 0;
}

// Polls for the next pending ublk I/O request.
// Returns: 1 = got request, 0 = timeout, -2 = device aborted/quiesced, -1 = error.
int32_t ichor_ublk_poll(
    uint64_t handle,
    int32_t timeout_ms,
    uint16_t *out_tag,
    uint32_t *out_op,
    uint32_t *out_flags,
    uint64_t *out_offset,
    uint32_t *out_len
) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d) return -1;

    struct io_uring_cqe *cqe = NULL;
    if (!raw_ring_peek_cqe(&d->io_ring, &cqe)) {
        if (timeout_ms == 0) return 0;
        struct pollfd pfd;
        pfd.fd = d->io_ring.fd;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int prc = poll(&pfd, 1, timeout_ms);
        if (prc == 0) return 0;
        if (prc < 0) {
            if (errno == EINTR) return 0;
            ublk_set_err("poll io_ring failed", errno);
            return -1;
        }
        if (!raw_ring_peek_cqe(&d->io_ring, &cqe)) return 0;
    }

    uint16_t tag = (uint16_t)cqe->user_data;
    int32_t res = cqe->res;
    raw_ring_seen_cqe(&d->io_ring);

    if (res == UBLK_IO_RES_ABORT || res == -ENODEV) {
        return -2;
    }
    if (res < 0) {
        ublk_set_err("ublk io cqe error", -res);
        return -1;
    }
    if (tag >= d->queue_depth) {
        ublk_set_err("invalid ublk tag", EINVAL);
        return -1;
    }

    const struct ublksrv_io_desc *iod = &d->io_descs[tag];
    *out_tag = tag;
    *out_op = (uint32_t)ublksrv_get_op(iod);
    *out_flags = ublksrv_get_flags(iod);
    *out_offset = iod->start_sector << 9;
    *out_len = iod->nr_sectors << 9;
    return 1;
}

int32_t ichor_ublk_read_buf(uint64_t handle, uint16_t tag, uint8_t *dst, size_t len) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d || tag >= d->queue_depth || len > d->max_io_bytes) return -1;
    if (len > 0) memcpy(dst, d->tag_bufs[tag], len);
    return 0;
}

int32_t ichor_ublk_write_buf(uint64_t handle, uint16_t tag, const uint8_t *src, size_t len) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d || tag >= d->queue_depth || len > d->max_io_bytes) return -1;
    if (len > 0) memcpy(d->tag_bufs[tag], src, len);
    return 0;
}

int32_t ichor_ublk_commit_queue(uint64_t handle, uint16_t tag, int32_t result) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d || tag >= d->queue_depth) return -1;

    struct io_uring_sqe *sqe = raw_ring_get_sqe(&d->io_ring);
    if (!sqe) {
        ublk_set_err("io ring full on commit", EBUSY);
        return -1;
    }
    sqe->opcode = IORING_OP_URING_CMD;
    sqe->flags = IOSQE_FIXED_FILE;
    sqe->fd = 0;
    sqe->cmd_op = UBLK_U_IO_COMMIT_AND_FETCH_REQ;
    sqe->user_data = (uint64_t)tag;
    struct ublksrv_io_cmd *ic = (struct ublksrv_io_cmd *)sqe->cmd;
    ic->q_id = 0;
    ic->tag = tag;
    ic->result = result;
    ic->addr = (uint64_t)(uintptr_t)d->tag_bufs[tag];
    raw_ring_advance_sq(&d->io_ring, 1);
    return 0;
}

int32_t ichor_ublk_submit_commits(uint64_t handle, uint32_t count) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d) return -1;
    if (count == 0) return 0;
    int sub;
    do {
        sub = sys_io_uring_enter(d->io_ring.fd, count, 0, 0);
    } while (sub < 0 && errno == EINTR);
    if (sub < 0) {
        ublk_set_err("commit io_uring_enter failed", errno);
        return -1;
    }
    return 0;
}

int32_t ichor_ublk_commit(uint64_t handle, uint16_t tag, int32_t result) {
    if (ichor_ublk_commit_queue(handle, tag, result) != 0) return -1;
    return ichor_ublk_submit_commits(handle, 1);
}

#ifndef ICHOR_UBLK_U_CMD_DEL_DEV_ASYNC
#define ICHOR_UBLK_U_CMD_DEL_DEV_ASYNC _IOWR('u', 0x14, struct ublksrv_ctrl_cmd)
#endif

// Closes the ublk handle.
// delete_dev == 1: closes io_ring + /dev/ublkcN first so kernel aborts pending
// FETCH_REQ commands without deadlocking, then deletes /dev/ublkbN asynchronously
// via UBLK_U_CMD_DEL_DEV_ASYNC so the single-threaded event loop never blocks.
// delete_dev == 0: closes /dev/ublkcN only so kernel quiesces /dev/ublkbN for UBLK_F_USER_RECOVERY.
int32_t ichor_ublk_close(uint64_t handle, int32_t delete_dev) {
    struct ichor_ublk_dev *d = (struct ichor_ublk_dev *)(uintptr_t)handle;
    if (!d) return 0;

    // Tear down data ring and char_fd FIRST so any in-flight FETCH_REQ or
    // START_DEV/END_USER_RECOVERY thread unblocks immediately.
    raw_ring_destroy(&d->io_ring);
    if (d->io_descs) {
        munmap(d->io_descs, d->io_descs_len);
        d->io_descs = NULL;
    }
    if (d->char_fd >= 0) {
        close(d->char_fd);
        d->char_fd = -1;
    }

    if (d->start_thread_active) {
        pthread_join(d->start_thread, NULL);
        d->start_thread_active = 0;
    }

    if (delete_dev && d->ctrl_fd >= 0) {
        struct ublksrv_ctrl_cmd cmd;
        memset(&cmd, 0, sizeof(cmd));
        cmd.dev_id = d->dev_id;
        cmd.queue_id = (uint16_t)-1;
        if (ublk_ctrl_cmd(d->ctrl_fd, ICHOR_UBLK_U_CMD_DEL_DEV_ASYNC, &cmd) < 0) {
            ublk_ctrl_cmd(d->ctrl_fd, UBLK_U_CMD_DEL_DEV, &cmd);
        }
    }

    ublk_free_dev(d);
    return 0;
}
