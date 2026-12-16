// Общие функции трекера и пира. Стиль и write_all - как в примерах с занятий.
#define _GNU_SOURCE
#include "common.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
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
    if (srv < 0) { perror("socket"); return -1; }

    int opt = 1;
    if (setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt) < 0) {
        perror("setsockopt"); close(srv); return -1;
    }

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(srv, (struct sockaddr *)&addr, sizeof addr) < 0) { perror("bind"); close(srv); return -1; }
    if (listen(srv, backlog) < 0) { perror("listen"); close(srv); return -1; }
    return srv;
}

int tcp_connect(const char *ip, unsigned short port, int timeout_sec) {
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        fprintf(stderr, "Неверный IP-адрес: %s\n", ip);
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }

    // В Linux SO_SNDTIMEO действует и на connect(), поэтому ставим таймаут заранее
    if (set_timeout(fd, timeout_sec) < 0) { perror("setsockopt"); close(fd); return -1; }

    if (connect(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        perror("connect");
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
    if (fd < 0) { perror(path); return -1; }

    EVP_MD_CTX *ctx = EVP_MD_CTX_new();
    if (ctx == NULL || EVP_DigestInit_ex(ctx, EVP_sha256(), NULL) != 1) {
        fprintf(stderr, "EVP_DigestInit_ex: ошибка\n");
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
            perror("read");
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
