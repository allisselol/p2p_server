// Общие функции трекера и пира. Стиль и write_all - как в примерах с занятий.
#define _GNU_SOURCE
#include "common.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

// ======================= Сеть =======================

int write_all(int fd, const void *buf, size_t len) {
    const char *p = buf;
    while (len > 0) {
        ssize_t n = write(fd, p, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

int read_all(int fd, void *buf, size_t len) {
    char *p = buf;
    while (len > 0) {
        ssize_t n = read(fd, p, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;                      // ошибка или таймаут (EAGAIN)
        }
        if (n == 0) return -1;              // собеседник закрыл соединение раньше времени
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

// Читаем по одному байту: медленно, но после строки в сокете не остаётся
// "лишних" данных в нашем буфере - следом можно сразу делать read_all
// для двоичных данных куска (ответ DATA <длина>).
ssize_t read_line(int fd, char *buf, size_t max) {
    size_t len = 0;
    for (;;) {
        char ch;
        ssize_t n = read(fd, &ch, 1);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            if (len == 0) return 0;         // закрыли между строками - это нормально
            return -1;                      // закрыли посреди строки
        }
        if (ch == '\n') break;
        if (len + 1 >= max) return -1;      // слишком длинная строка - не доверяем
        buf[len++] = ch;
    }
    if (len > 0 && buf[len - 1] == '\r') len--;   // на случай nc / telnet
    buf[len] = '\0';
    return (ssize_t)len;
}

int set_timeout(int fd, int sec) {
    struct timeval tv = { .tv_sec = sec, .tv_usec = 0 };
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv) < 0) return -1;
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv) < 0) return -1;
    return 0;
}

int tcp_listen(unsigned short port, int backlog) {
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) { log_error("socket: %m"); return -1; }

    int opt = 1;
    if (setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt) < 0) {
        log_error("setsockopt: %m"); close(srv); return -1;
    }

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(srv, (struct sockaddr *)&addr, sizeof addr) < 0) { log_error("bind: %m"); close(srv); return -1; }
    if (listen(srv, backlog) < 0) { log_error("listen: %m"); close(srv); return -1; }
    return srv;
}

int tcp_connect(const char *ip, unsigned short port, int timeout_sec) {
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        log_error("Неверный IP-адрес: %s", ip);
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { log_error("socket: %m"); return -1; }

    // В Linux SO_SNDTIMEO действует и на connect(), поэтому ставим таймаут заранее
    if (set_timeout(fd, timeout_sec) < 0) { log_error("setsockopt: %m"); close(fd); return -1; }

    if (connect(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        log_error("connect: %m");
        close(fd);
        return -1;
    }
    return fd;
}

// atoi не годится: "abc" -> 0, "99999" -> переполнение. Значениям из сети не доверяем.
int parse_port(const char *s, unsigned short *out) {
    if (s == NULL || *s == '\0') return -1;
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (errno != 0 || *end != '\0' || v < 1 || v > 65535) return -1;
    *out = (unsigned short)v;
    return 0;
}

// ============ Проверка значений из сети ============
// Значениям из сети не доверяем.

int valid_name(const char *s) {
    size_t len = strlen(s);
    if (len == 0 || len > NAME_MAX_LEN) return 0;
    if (s[0] == '.') return 0;              // нет скрытым файлам, "." и ".."
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!isalnum(c) && c != '.' && c != '_' && c != '-') return 0;   // '/' сюда не пройдёт
    }
    return 1;
}

int valid_hash(const char *s) {
    if (strlen(s) != HASH_HEX_LEN) return 0;
    for (int i = 0; i < HASH_HEX_LEN; i++) {
        if (!isdigit((unsigned char)s[i]) && (s[i] < 'a' || s[i] > 'f')) return 0;
    }
    return 1;
}

int valid_piece_size(uint64_t v) {
    return v >= PIECE_SIZE_MIN && v <= PIECE_SIZE_MAX;
}

int parse_u64(const char *s, uint64_t *out) {
    // strtoull молча принимает "-1" и пробелы в начале, поэтому сначала
    // проверяем, что строка начинается с цифры
    if (s == NULL || !isdigit((unsigned char)s[0])) return -1;
    char *end;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno != 0 || *end != '\0') return -1;
    *out = (uint64_t)v;
    return 0;
}

// ===================== SHA-256 =====================
// SHA-256 через libcrypto. Используем EVP-интерфейс: старые SHA256_Init/Update
// в OpenSSL 3 помечены устаревшими и дают предупреждения при -Wall.


static void to_hex(const unsigned char *bin, unsigned int len, char *out) {
    static const char digits[] = "0123456789abcdef";
    for (unsigned int i = 0; i < len; i++) {
        out[2 * i]     = digits[bin[i] >> 4];
        out[2 * i + 1] = digits[bin[i] & 0x0f];
    }
    out[2 * len] = '\0';
}

int sha256_file(const char *path, char out[HASH_HEX_LEN + 1]) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) { log_error("%s: %m", path); return -1; }

    EVP_MD_CTX *ctx = EVP_MD_CTX_new();
    if (ctx == NULL || EVP_DigestInit_ex(ctx, EVP_sha256(), NULL) != 1) {
        log_error("EVP_DigestInit_ex: ошибка");
        EVP_MD_CTX_free(ctx);
        close(fd);
        return -1;
    }

    // Файл может быть большим - читаем и хешируем порциями
    char buf[65536];
    int rc = 0;
    for (;;) {
        ssize_t n = read(fd, buf, sizeof buf);
        if (n < 0) {
            if (errno == EINTR) continue;
            log_error("read: %m");
            rc = -1;
            break;
        }
        if (n == 0) break;
        if (EVP_DigestUpdate(ctx, buf, (size_t)n) != 1) { rc = -1; break; }
    }

    unsigned char md[EVP_MAX_MD_SIZE];
    unsigned int md_len = 0;
    if (rc == 0 && EVP_DigestFinal_ex(ctx, md, &md_len) == 1) to_hex(md, md_len, out);
    else rc = -1;

    EVP_MD_CTX_free(ctx);
    close(fd);
    return rc;
}

int sha256_buf(const void *buf, size_t len, char out[HASH_HEX_LEN + 1]) {
    unsigned char md[EVP_MAX_MD_SIZE];
    unsigned int md_len = 0;
    // EVP_Digest - всё за один вызов: init + update + final
    if (EVP_Digest(buf, len, md, &md_len, EVP_sha256(), NULL) != 1) return -1;
    to_hex(md, md_len, out);
    return 0;
}

// ================= Метафайл: хеш каждого куска (М2.1) =================

int build_meta(const char *path, uint64_t piece, char **meta, size_t *meta_len,
               char file_hash[HASH_HEX_LEN + 1]) {
    *meta = NULL;
    int fd = open(path, O_RDONLY);
    if (fd < 0) { log_error("%s: %m", path); return -1; }

    struct stat st;
    if (fstat(fd, &st) < 0) { log_error("fstat: %m"); close(fd); return -1; }
    uint64_t size = (uint64_t)st.st_size;
    uint64_t npieces = (size + piece - 1) / piece;
    if (npieces > META_MAX_PIECES) {
        log_error("%s: слишком много кусков (%" PRIu64 "), увеличьте размер куска", path, npieces);
        close(fd);
        return -1;
    }

    // Первую строку допишем в конце, когда будет известен хеш файла;
    // место под неё - с запасом
    size_t hdr_max = 128;
    char *buf = malloc(hdr_max + npieces * META_LINE);
    char *data = malloc(piece);
    EVP_MD_CTX *ctx = EVP_MD_CTX_new();
    int rc = -1;
    if (!buf || !data || !ctx || EVP_DigestInit_ex(ctx, EVP_sha256(), NULL) != 1) goto out;

    char *p = buf + hdr_max;
    for (uint64_t i = 0; i < npieces; i++) {
        size_t want = (size - i * piece < piece) ? (size_t)(size - i * piece) : (size_t)piece;
        size_t got = 0;
        while (got < want) {                // read может вернуть меньше - дочитываем
            ssize_t n = read(fd, data + got, want - got);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) { log_error("%s: файл изменился во время чтения", path); goto out; }
            got += (size_t)n;
        }
        // Один проход по файлу: кусок идёт и в хеш куска, и в хеш всего файла
        if (sha256_buf(data, want, p) < 0) goto out;
        p[HASH_HEX_LEN] = '\n';
        p += META_LINE;
        if (EVP_DigestUpdate(ctx, data, want) != 1) goto out;
    }

    unsigned char md[EVP_MAX_MD_SIZE];
    unsigned int md_len = 0;
    if (EVP_DigestFinal_ex(ctx, md, &md_len) != 1) goto out;
    to_hex(md, md_len, file_hash);

    // Теперь пишем первую строку и сдвигаем её вплотную к хешам кусков
    char hdr[128];
    int hl = snprintf(hdr, sizeof hdr, "P2PMETA %" PRIu64 " %" PRIu64 " %s\n", size, piece, file_hash);
    memmove(buf + hl, buf + hdr_max, npieces * META_LINE);
    memcpy(buf, hdr, (size_t)hl);
    *meta = buf;
    *meta_len = (size_t)hl + npieces * META_LINE;
    buf = NULL;
    rc = 0;

out:
    free(buf);
    free(data);
    EVP_MD_CTX_free(ctx);
    close(fd);
    return rc;
}

long meta_check(const char *meta, size_t len, uint64_t size, uint64_t piece,
                const char *file_hash, char *file_hash_out) {
    // Первая строка: "P2PMETA <размер> <кусок> <хеш>\n"
    const char *nl = memchr(meta, '\n', len < 200 ? len : 200);
    if (nl == NULL) return -1;
    size_t hl = (size_t)(nl - meta) + 1;

    char hdr[200];
    memcpy(hdr, meta, hl - 1);
    hdr[hl - 1] = '\0';
    char *save;
    char *tag = strtok_r(hdr, " ", &save);
    char *size_s = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    char *hash_s = strtok_r(NULL, " ", &save);
    uint64_t m_size, m_piece;
    if (!tag || strcmp(tag, "P2PMETA") != 0 || !size_s || !piece_s || !hash_s ||
        strtok_r(NULL, " ", &save) || parse_u64(size_s, &m_size) < 0 ||
        parse_u64(piece_s, &m_piece) < 0 || !valid_hash(hash_s)) return -1;
    if (m_size != size || m_piece != piece) return -1;
    if (file_hash && strcmp(hash_s, file_hash) != 0) return -1;

    // Дальше ровно по строке на кусок: 64 hex-символа и '\n'
    uint64_t npieces = (size + piece - 1) / piece;
    if (npieces > META_MAX_PIECES || len != hl + npieces * META_LINE) return -1;
    for (uint64_t i = 0; i < npieces; i++) {
        const char *l = meta + hl + i * META_LINE;
        if (l[HASH_HEX_LEN] != '\n') return -1;
        for (int k = 0; k < HASH_HEX_LEN; k++)
            if (!isdigit((unsigned char)l[k]) && (l[k] < 'a' || l[k] > 'f')) return -1;
    }
    if (file_hash_out) snprintf(file_hash_out, HASH_HEX_LEN + 1, "%s", hash_s);
    return (long)hl;
}

// ===================== Журнал (М1.5) =====================

static int log_fd = -1;                     // файл журнала, -1 - нет
static char log_tag[32] = "";
static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;
static char status_line[256];               // текущая строка прогресса (М1.2)
static int status_on = 0;

#define CLEAR_LINE "\r\033[K"              // в начало строки и стереть её (ANSI)

int log_is_tty(void) {
    return isatty(STDERR_FILENO);
}

void log_status(const char *text) {
    if (!log_is_tty()) return;
    pthread_mutex_lock(&log_lock);
    if (text || status_on) write_all(STDERR_FILENO, CLEAR_LINE, strlen(CLEAR_LINE));
    if (text) {
        snprintf(status_line, sizeof status_line, "%s", text);
        write_all(STDERR_FILENO, status_line, strlen(status_line));
        status_on = 1;
    } else {
        status_on = 0;
    }
    pthread_mutex_unlock(&log_lock);
}

int log_init(const char *path, const char *tag) {
    snprintf(log_tag, sizeof log_tag, "%s", tag);
    if (path == NULL) return 0;
    // O_APPEND: каждый write дописывает в конец атомарно, поэтому несколько
    // пиров могут писать в один журнал, и строки не перемешаются
    log_fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (log_fd < 0) { perror(path); return -1; }
    return 0;
}

void log_msg(int level, const char *fmt, ...) {
    static const char *names[] = { "INFO ", "WARN ", "ERROR", "DEBUG" };
    int saved = errno;                      // для %m: время и прочее могут испортить errno

    // Метка времени с миллисекундами: 2026-12-16 13:16:05.123
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    struct tm tm;
    localtime_r(&ts.tv_sec, &tm);           // localtime_r, а не localtime: у нас потоки

    char line[1024];
    size_t len = strftime(line, sizeof line, "%Y-%m-%d %H:%M:%S", &tm);
    len += (size_t)snprintf(line + len, sizeof line - len, ".%03ld [%s] %s  ",
                            ts.tv_nsec / 1000000, names[level], log_tag);

    va_list ap;
    va_start(ap, fmt);
    errno = saved;
    int n = vsnprintf(line + len, sizeof line - len, fmt, ap);
    va_end(ap);
    if (n > 0) len += (size_t)n;
    if (len > sizeof line - 2) len = sizeof line - 2;      // длинное сообщение обрезаем
    while (len > 0 && line[len - 1] == '\n') len--;        // перевод строки ставим сами
    line[len++] = '\n';

    // Строка уходит одним write: потоки не разрывают строки друг друга
    pthread_mutex_lock(&log_lock);
    if (level != L_DEBUG) {
        int fd = (level == L_INFO) ? STDOUT_FILENO : STDERR_FILENO;
        // Если внизу висит строка прогресса - стираем её, печатаем сообщение
        // и рисуем прогресс заново под ним
        if (status_on) write_all(STDERR_FILENO, CLEAR_LINE, strlen(CLEAR_LINE));
        write_all(fd, line, len);
        if (status_on) write_all(STDERR_FILENO, status_line, strlen(status_line));
    }
    if (log_fd >= 0) write_all(log_fd, line, len);
    pthread_mutex_unlock(&log_lock);
    errno = saved;
}
