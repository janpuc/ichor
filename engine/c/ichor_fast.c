// High-speed native primitives for ichor-engine:
// - Hardware SSE4.2 CRC32C with automatic Castagnoli software fallback
// - Native C -O3 xxHash64 (exact parity with std.hash.xxh64)
// - Native 64-bit word zero-block scan and bounded memcpy/memset
// - Runtime-loaded libzstd.so.1 level 1 compression and decompression with
//   reusable thread-local CCtx/DCtx and clean fallback when absent

#include <dlfcn.h>
#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

// ---- CRC32C (Castagnoli) ----

static uint32_t g_crc32c_table[256];
static int g_crc32c_hw = 0;
static pthread_once_t g_crc32c_once = PTHREAD_ONCE_INIT;

static void crc32c_init(void) {
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t crc = i;
        for (int b = 0; b < 8; b++) {
            if (crc & 1u) {
                crc = (crc >> 1) ^ 0x82F63B78u;
            } else {
                crc >>= 1;
            }
        }
        g_crc32c_table[i] = crc;
    }
#if defined(__x86_64__) || defined(_M_X64)
    {
        uint32_t eax = 1u, ebx = 0u, ecx = 0u, edx = 0u;
        __asm__ volatile("cpuid" : "+a"(eax), "=b"(ebx), "=c"(ecx), "=d"(edx));
        if (ecx & (1u << 20)) {
            g_crc32c_hw = 1;
        }
    }
#endif
}

#if defined(__x86_64__) || defined(_M_X64)
__attribute__((target("sse4.2")))
static uint32_t crc32c_sse42(uint32_t crc, const uint8_t *p, size_t len) {
    uint64_t c = (uint64_t)crc;
    while (len >= 8) {
        uint64_t v;
        memcpy(&v, p, sizeof(v));
        __asm__ volatile("crc32q %1, %0" : "+r"(c) : "rm"(v));
        p += 8;
        len -= 8;
    }
    uint32_t c32 = (uint32_t)c;
    while (len > 0) {
        uint8_t b = *p++;
        __asm__ volatile("crc32b %1, %0" : "+r"(c32) : "rm"(b));
        len--;
    }
    return c32;
}
#endif

static uint32_t crc32c_sw(uint32_t crc, const uint8_t *p, size_t len) {
    for (size_t i = 0; i < len; i++) {
        crc = g_crc32c_table[(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
    }
    return crc;
}

uint32_t ichor_fast_crc32c(const uint8_t *data, size_t len, uint32_t init) {
    pthread_once(&g_crc32c_once, crc32c_init);
    uint32_t crc = ~init;
    if (len > 0 && data) {
#if defined(__x86_64__) || defined(_M_X64)
        if (g_crc32c_hw) {
            crc = crc32c_sse42(crc, data, len);
        } else {
            crc = crc32c_sw(crc, data, len);
        }
#else
        crc = crc32c_sw(crc, data, len);
#endif
    }
    return ~crc;
}

// ---- xxHash64 (canonical reference algorithm) ----

#define XXH_P1 11400714785074694791ULL
#define XXH_P2 14029467366897019727ULL
#define XXH_P3  1609587929392839161ULL
#define XXH_P4  9650029242287828579ULL
#define XXH_P5  2870177450012600261ULL

static inline uint64_t rotl64(uint64_t x, int r) {
    return (x << r) | (x >> (64 - r));
}

static inline uint64_t read_le64(const uint8_t *p) {
    uint64_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline uint32_t read_le32(const uint8_t *p) {
    uint32_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}

static inline uint64_t xxh_round(uint64_t acc, uint64_t input) {
    acc += input * XXH_P2;
    acc = rotl64(acc, 31);
    acc *= XXH_P1;
    return acc;
}

static inline uint64_t xxh_merge_round(uint64_t acc, uint64_t val) {
    val = xxh_round(0, val);
    acc ^= val;
    acc = acc * XXH_P1 + XXH_P4;
    return acc;
}

uint64_t ichor_fast_xxh64(const uint8_t *data, size_t len, uint64_t seed) {
    const uint8_t *p = data;
    const uint8_t *end = data + len;
    uint64_t h64;

    if (len >= 32) {
        const uint8_t *limit = end - 32;
        uint64_t v1 = seed + XXH_P1 + XXH_P2;
        uint64_t v2 = seed + XXH_P2;
        uint64_t v3 = seed;
        uint64_t v4 = seed - XXH_P1;

        do {
            v1 = xxh_round(v1, read_le64(p)); p += 8;
            v2 = xxh_round(v2, read_le64(p)); p += 8;
            v3 = xxh_round(v3, read_le64(p)); p += 8;
            v4 = xxh_round(v4, read_le64(p)); p += 8;
        } while (p <= limit);

        h64 = rotl64(v1, 1) + rotl64(v2, 7) + rotl64(v3, 12) + rotl64(v4, 18);
        h64 = xxh_merge_round(h64, v1);
        h64 = xxh_merge_round(h64, v2);
        h64 = xxh_merge_round(h64, v3);
        h64 = xxh_merge_round(h64, v4);
    } else {
        h64 = seed + XXH_P5;
    }

    h64 += (uint64_t)len;

    while (p + 8 <= end) {
        uint64_t k1 = xxh_round(0, read_le64(p));
        h64 ^= k1;
        h64 = rotl64(h64, 27) * XXH_P1 + XXH_P4;
        p += 8;
    }
    if (p + 4 <= end) {
        h64 ^= (uint64_t)read_le32(p) * XXH_P1;
        h64 = rotl64(h64, 23) * XXH_P2 + XXH_P3;
        p += 4;
    }
    while (p < end) {
        h64 ^= (uint64_t)(*p) * XXH_P5;
        h64 = rotl64(h64, 11) * XXH_P1;
        p++;
    }

    h64 ^= h64 >> 33;
    h64 *= XXH_P2;
    h64 ^= h64 >> 29;
    h64 *= XXH_P3;
    h64 ^= h64 >> 32;
    return h64;
}

// ---- Fast zero check and bulk slice copy ----

int32_t ichor_fast_is_zero(const uint8_t *data, size_t len) {
    if (!data || len == 0) return 1;
    size_t i = 0;
    while (i + 32 <= len) {
        uint64_t a, b, c, d;
        memcpy(&a, data + i, 8);
        memcpy(&b, data + i + 8, 8);
        memcpy(&c, data + i + 16, 8);
        memcpy(&d, data + i + 24, 8);
        if ((a | b | c | d) != 0) return 0;
        i += 32;
    }
    while (i + 8 <= len) {
        uint64_t v;
        memcpy(&v, data + i, 8);
        if (v != 0) return 0;
        i += 8;
    }
    while (i < len) {
        if (data[i] != 0) return 0;
        i++;
    }
    return 1;
}

int32_t ichor_fast_memcpy(
    uint8_t *dst,
    size_t dst_len,
    uint64_t dst_off,
    const uint8_t *src,
    size_t src_len,
    uint64_t src_off,
    uint64_t count
) {
    if (count == 0) return 0;
    if (!dst || !src) return -1;
    if (dst_off > dst_len || count > dst_len - dst_off) return -1;
    if (src_off > src_len || count > src_len - src_off) return -1;
    memmove(dst + dst_off, src + src_off, (size_t)count);
    return 0;
}

int32_t ichor_fast_memset(
    uint8_t *dst,
    size_t dst_len,
    uint64_t dst_off,
    uint8_t val,
    uint64_t count
) {
    if (count == 0) return 0;
    if (!dst) return -1;
    if (dst_off > dst_len || count > dst_len - dst_off) return -1;
    memset(dst + dst_off, val, (size_t)count);
    return 0;
}

// ---- Runtime libzstd.so.1 SIMD fast path ----

typedef void *(*fn_zstd_create_cctx)(void);
typedef size_t (*fn_zstd_compress_cctx)(void *, void *, size_t, const void *, size_t, int);
typedef void *(*fn_zstd_create_dctx)(void);
typedef size_t (*fn_zstd_decompress_dctx)(void *, void *, size_t, const void *, size_t);
typedef unsigned (*fn_zstd_is_error)(size_t);

static pthread_once_t g_zstd_once = PTHREAD_ONCE_INIT;
static int g_zstd_ok = 0;
static fn_zstd_create_cctx g_zstd_create_cctx = NULL;
static fn_zstd_compress_cctx g_zstd_compress_cctx = NULL;
static fn_zstd_create_dctx g_zstd_create_dctx = NULL;
static fn_zstd_decompress_dctx g_zstd_decompress_dctx = NULL;
static fn_zstd_is_error g_zstd_is_error = NULL;

static _Thread_local void *tl_zstd_cctx = NULL;
static _Thread_local void *tl_zstd_dctx = NULL;

static void zstd_init(void) {
    void *h = dlopen("libzstd.so.1", RTLD_LAZY | RTLD_LOCAL);
    if (!h) h = dlopen("libzstd.so", RTLD_LAZY | RTLD_LOCAL);
    if (!h) return;

    g_zstd_create_cctx = (fn_zstd_create_cctx)dlsym(h, "ZSTD_createCCtx");
    g_zstd_compress_cctx = (fn_zstd_compress_cctx)dlsym(h, "ZSTD_compressCCtx");
    g_zstd_create_dctx = (fn_zstd_create_dctx)dlsym(h, "ZSTD_createDCtx");
    g_zstd_decompress_dctx = (fn_zstd_decompress_dctx)dlsym(h, "ZSTD_decompressDCtx");
    g_zstd_is_error = (fn_zstd_is_error)dlsym(h, "ZSTD_isError");

    if (g_zstd_create_cctx && g_zstd_compress_cctx && g_zstd_create_dctx &&
        g_zstd_decompress_dctx && g_zstd_is_error) {
        g_zstd_ok = 1;
    }
}

// Returns >= 0 compressed length on success, -2 if libzstd unavailable, -1 on error.
int64_t ichor_fast_zstd_compress(
    const uint8_t *src,
    size_t src_len,
    uint8_t *dst,
    size_t dst_cap,
    int32_t level
) {
    pthread_once(&g_zstd_once, zstd_init);
    if (!g_zstd_ok) return -2;
    if (!tl_zstd_cctx) {
        tl_zstd_cctx = g_zstd_create_cctx();
        if (!tl_zstd_cctx) return -2;
    }
    size_t rc = g_zstd_compress_cctx(tl_zstd_cctx, dst, dst_cap, src, src_len, level);
    if (g_zstd_is_error(rc)) return -1;
    return (int64_t)rc;
}

// Returns >= 0 decompressed length on success, -2 if libzstd unavailable, -1 on error.
int64_t ichor_fast_zstd_decompress(
    const uint8_t *src,
    size_t src_len,
    uint8_t *dst,
    size_t dst_cap
) {
    pthread_once(&g_zstd_once, zstd_init);
    if (!g_zstd_ok) return -2;
    if (!tl_zstd_dctx) {
        tl_zstd_dctx = g_zstd_create_dctx();
        if (!tl_zstd_dctx) return -2;
    }
    size_t rc = g_zstd_decompress_dctx(tl_zstd_dctx, dst, dst_cap, src, src_len);
    if (g_zstd_is_error(rc)) return -1;
    return (int64_t)rc;
}
