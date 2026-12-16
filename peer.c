// Пир: раздаёт и качает файлы.
// Сборка: make
// Запуск:
//   ./peer -p 7001 seed f.bin            - раздавать f.bin на порту 7001
//   ./peer get f.bin                     - только скачать
//   ./peer -p 7002 get f.bin             - скачать и потом раздавать на 7002
//   опции: -t ip[:порт] трекера, -s размер куска, -d каталог, -l журнал
//   (полный список - ./peer без аргументов)
//
// Файл разделён на две части:
//   РАЗДАЮЩИЙ - отдаёт куски по команде PIECE (каркас - server.c с занятий);
//   КАЧАЮЩИЙ  - качает куски параллельно у нескольких пиров.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdint.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "common.h"

#define BACKLOG 16
#define CLIENT_TIMEOUT 30       // сек. без запросов - раздающий отключает клиента
#define LOG_FILE "peer.log"
#define DEFAULT_TRACKER_IP "127.0.0.1"
#define DEFAULT_TRACKER_PORT 9000

// =====================================================================
//              Общее для раздающего и качающего
// =====================================================================
// Качающий с -p раздаёт уже скачанные куски, не дожидаясь конца загрузки
// (М3.2), поэтому раздающему нужно видеть состояние загрузки.

#define MAX_PEERS 32
#define MAX_ROUNDS 3

// Состояние куска
#define PIECE_TODO  0           // ещё не взят
#define PIECE_BUSY  1           // качается сейчас
#define PIECE_DONE  2           // скачан и записан

struct peer_addr {
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
};

// Общее состояние загрузки. state, done и bytes_done - только под lock.
struct dl {
    uint64_t size;
    uint64_t piece;             // размер куска - тот, что сообщил трекер (М1.1)
    uint64_t npieces;
    const char *name;
    int fd;                     // файл name.part
    int map_fd;                 // М2.3: карта готовых кусков name.part.map
    long map_hdr;               // М2.3: длина первой строки карты
    const char *meta;           // М2.1: метафайл с хешами кусков (NULL - нет)
    long meta_hdr;              // М2.1: длина первой строки метафайла
    char *state;                // state[i] - PIECE_TODO / BUSY / DONE
    uint64_t done;
    uint64_t bytes_done;        // М1.2: сколько байт уже скачано
    uint64_t bytes_start;       // М2.3: сколько было скачано до этого запуска
    int finished;               // М1.2: сигнал потоку прогресса остановиться
    double t_start;             // М1.2: время начала загрузки, сек
    // М3.1: rarest first
    unsigned *avail;            // avail[i] - у скольких пиров есть кусок i
    uint32_t *order;            // номера кусков от редких к частым (на текущий раунд)
    uint64_t returned;          // сколько раз куски возвращали в очередь
    int ready;                  // сколько потоков раунда уже получили BITFIELD
    int order_ready;            // порядок посчитан - можно качать
    pthread_cond_t cond;
    pthread_mutex_t lock;
};

struct worker {
    struct dl *d;
    struct peer_addr peer;
    int got;                    // сколько кусков скачано у этого пира (для журнала)
    char *skip;                 // М2.1: куски, которые этот пир прислал испорченными
    char *have;                 // М3.1: какие куски есть у пира ('0'/'1', из BITFIELD)
    int active;                 // М3.1: подключились и получили BITFIELD
    uint64_t cursor;            // М3.1: где мы в d->order
    uint64_t seen_returned;     // М3.1: если куски возвращали - начать order сначала
};

// =====================================================================
//                              РАЗДАЮЩИЙ
// =====================================================================
// Логика ответа (prepare_piece) отделена от цикла соединений (client_thread):
// при переходе на epoll (М3.3) переписывается только цикл.

struct client {
    int fd;
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
};

// Метафайл раздаваемого файла (М2.1). Заполняется один раз в start_seeding
// до запуска потоков, дальше потоки его только читают - мьютекс не нужен.
static const char *seed_name;
static uint64_t seed_piece;
static char *seed_meta;
static size_t seed_meta_len;

// М3.2: пока файл качается, seed_dl указывает на состояние загрузки, а куски
// отдаются из seed_part (name.part) - только готовые. Когда загрузка
// закончилась, seed_dl = NULL и раздаётся уже готовый файл name.
// seed_lock защищает seed_dl и переименование .part -> name.
static struct dl *seed_dl;
static char seed_part[NAME_MAX_LEN + 8];
static pthread_mutex_t seed_lock = PTHREAD_MUTEX_INITIALIZER;

// Читает ровно len байт по смещению off. Возврат: 0 - ок, -1 - ошибка или конец файла.
static int pread_all(int fd, void *buf, size_t len, uint64_t off) {
    char *p = buf;
    while (len > 0) {
        ssize_t n = pread(fd, p, len, (off_t)off);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        p += n;
        off += (uint64_t)n;
        len -= (size_t)n;
    }
    return 0;
}

// Разбирает "META <имя> <размер_куска>" и готовит метафайл (М2.1).
// Для своего файла и своего размера куска отдаём готовый seed_meta,
// для другого размера куска строим метафайл на лету.
// В *data - метафайл, *must_free = 1, если его потом нужно освободить.
static void prepare_meta(char *line, char *hdr, size_t hdr_max,
                         char **data, size_t *data_len, int *must_free) {
    *data = NULL;
    *data_len = 0;
    *must_free = 0;

    char *save;
    strtok_r(line, " ", &save);             // "META"
    char *name = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    uint64_t piece;
    if (!name || !piece_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }
    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; }
    if (parse_u64(piece_s, &piece) < 0 || !valid_piece_size(piece)) { snprintf(hdr, hdr_max, "ERR piece\n"); return; }

    if (seed_meta && strcmp(name, seed_name) == 0 && piece == seed_piece) {
        *data = seed_meta;
        *data_len = seed_meta_len;
    } else {
        // Те же проверки, что и для PIECE: только обычный файл, не ссылка
        struct stat st;
        char file_hash[HASH_HEX_LEN + 1];
        if (lstat(name, &st) < 0 || !S_ISREG(st.st_mode)) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }
        if (build_meta(name, piece, data, data_len, file_hash) < 0) { snprintf(hdr, hdr_max, "ERR meta\n"); return; }
        *must_free = 1;
    }
    snprintf(hdr, hdr_max, "DATA %zu\n", *data_len);
}

// Разбирает "BITFIELD <имя> <размер_куска>" (М3.1): какие куски у нас есть.
// Ответ - "DATA <N>" и N символов '0'/'1', по одному на кусок.
// Целый файл - все '1'; файл, который ещё качается (М3.2), - по состоянию загрузки.
static void prepare_bitfield(char *line, char *hdr, size_t hdr_max,
                             char **data, size_t *data_len, int *must_free) {
    *data = NULL;
    *data_len = 0;
    *must_free = 0;

    char *save;
    strtok_r(line, " ", &save);             // "BITFIELD"
    char *name = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    uint64_t piece;
    if (!name || !piece_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }
    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; }
    if (parse_u64(piece_s, &piece) < 0 || !valid_piece_size(piece)) { snprintf(hdr, hdr_max, "ERR piece\n"); return; }

    char *bits = NULL;
    uint64_t n = 0;
    pthread_mutex_lock(&seed_lock);
    if (seed_dl && strcmp(name, seed_name) == 0) {
        if (piece != seed_dl->piece) {
            pthread_mutex_unlock(&seed_lock);
            snprintf(hdr, hdr_max, "ERR piece\n");
            return;
        }
        n = seed_dl->npieces;
        bits = malloc(n ? n : 1);
        if (bits) {
            pthread_mutex_lock(&seed_dl->lock);
            for (uint64_t i = 0; i < n; i++) bits[i] = (seed_dl->state[i] == PIECE_DONE) ? '1' : '0';
            pthread_mutex_unlock(&seed_dl->lock);
        }
        pthread_mutex_unlock(&seed_lock);
    } else {
        pthread_mutex_unlock(&seed_lock);
        struct stat st;
        if (lstat(name, &st) < 0 || !S_ISREG(st.st_mode)) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }
        n = ((uint64_t)st.st_size + piece - 1) / piece;
        if (n > META_MAX_PIECES) { snprintf(hdr, hdr_max, "ERR piece\n"); return; }
        bits = malloc(n ? n : 1);
        if (bits) memset(bits, '1', n);
    }
    if (bits == NULL) { snprintf(hdr, hdr_max, "ERR memory\n"); return; }
    *data = bits;
    *data_len = n;
    *must_free = 1;
    snprintf(hdr, hdr_max, "DATA %zu\n", (size_t)n);
}

// Разбирает строку "PIECE <имя> <номер> [<размер_куска>]" и готовит ответ.
// Размер куска задаёт качающий (он берёт его у трекера, М1.1), поэтому раздающий
// с любым своим -s правильно отдаёт куски любого размера. Без него - 16 КБ.
// В hdr пишется заголовок ("DATA <длина>\n" или "ERR <причина>\n"),
// в data - сами байты куска, в *data_len - их число (0 при ошибке).
static void prepare_piece(char *line, char *hdr, size_t hdr_max,
                          char *data, size_t *data_len) {
    *data_len = 0;

    char *save;
    char *cmd = strtok_r(line, " ", &save);
    char *name = strtok_r(NULL, " ", &save);
    char *idx_s = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    uint64_t idx, piece = PIECE_SIZE_DEFAULT;

    if (!cmd || strcmp(cmd, "PIECE") != 0) { snprintf(hdr, hdr_max, "ERR unknown\n"); return; }
    if (!name || !idx_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }
    if (piece_s && (parse_u64(piece_s, &piece) < 0 || !valid_piece_size(piece))) {
        snprintf(hdr, hdr_max, "ERR piece\n");
        return;
    }

    // Имя проверяем здесь, хотя трекер его уже проверял: запрос PIECE может
    // прислать кто угодно, а не только честный пир (вопрос 3 на защите)
    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; }
    if (parse_u64(idx_s, &idx) < 0) { snprintf(hdr, hdr_max, "ERR index\n"); return; }

    // М3.2: файл ещё качается - отдаём только готовые куски из name.part.
    // Открываем файл под seed_lock: так он не переименуется у нас из-под рук
    const char *path = name;
    pthread_mutex_lock(&seed_lock);
    if (seed_dl && strcmp(name, seed_name) == 0) {
        int have = 0;
        if (piece == seed_dl->piece && idx < seed_dl->npieces) {
            pthread_mutex_lock(&seed_dl->lock);
            have = (seed_dl->state[idx] == PIECE_DONE);
            pthread_mutex_unlock(&seed_dl->lock);
        }
        if (!have) {
            pthread_mutex_unlock(&seed_lock);
            snprintf(hdr, hdr_max, "ERR missing\n");
            return;
        }
        path = seed_part;
    }
    // O_NOFOLLOW - не идём по символической ссылке (она могла бы вести за
    // пределы каталога). Открываем имя без пути, т.е. только в текущем каталоге.
    int fd = open(path, O_RDONLY | O_NOFOLLOW);
    pthread_mutex_unlock(&seed_lock);
    if (fd < 0) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }

    struct stat st;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) {    // только обычные файлы (ФТ-10)
        snprintf(hdr, hdr_max, "ERR nofile\n");
        close(fd);
        return;
    }

    uint64_t size = (uint64_t)st.st_size;
    uint64_t npieces = (size + piece - 1) / piece;   // у пустого файла 0 кусков
    if (idx >= npieces) {
        snprintf(hdr, hdr_max, "ERR range\n");
        close(fd);
        return;
    }

    // Последний кусок может быть короче
    uint64_t off = idx * piece;             // переполнения нет: idx < npieces
    size_t want = (size - off < piece) ? (size_t)(size - off) : (size_t)piece;

    // pread тоже может вернуть меньше, чем просили - дочитываем в цикле
    size_t got = 0;
    while (got < want) {
        ssize_t n = pread(fd, data + got, want - got, (off_t)(off + got));
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) break;                  // файл укоротили прямо во время чтения
        got += (size_t)n;
    }
    close(fd);

    if (got != want) { snprintf(hdr, hdr_max, "ERR read\n"); return; }
    *data_len = got;
    snprintf(hdr, hdr_max, "DATA %zu\n", got);
}

static void *client_thread(void *arg) {
    struct client *c = arg;
    char line[LINE_MAX_LEN];
    char hdr[64];
    char *data = malloc(PIECE_SIZE_MAX);    // под самый большой кусок; в куче, а не на стеке потока
    char *out = malloc(sizeof hdr + PIECE_SIZE_MAX);   // заголовок + данные одним куском

    log_info("[+] %s:%hu подключился", c->ip, c->port);
    if (data == NULL || out == NULL) goto done;
    if (set_timeout(c->fd, CLIENT_TIMEOUT) < 0) log_error("setsockopt: %m");

    // По одному соединению - много запросов подряд (ФТ-9)
    for (;;) {
        ssize_t n = read_line(c->fd, line, sizeof line);
        if (n <= 0) break;                  // закрыли соединение, ошибка или таймаут

        char req[LINE_MAX_LEN];             // копия для журнала: strtok_r портит line
        snprintf(req, sizeof req, "%s", line);

        if (strncmp(line, "META ", 5) == 0 || strncmp(line, "BITFIELD ", 9) == 0) {
            // М2.1, М3.1: ответ может быть больше куска - для него отдельный буфер
            char *meta;
            size_t meta_len;
            int must_free;
            if (line[0] == 'M') prepare_meta(line, hdr, sizeof hdr, &meta, &meta_len, &must_free);
            else prepare_bitfield(line, hdr, sizeof hdr, &meta, &meta_len, &must_free);
            log_info("%s:%hu %s -> %s", c->ip, c->port, req, hdr);
            size_t hl = strlen(hdr);
            char *msg = malloc(hl + meta_len);
            int rc = -1;
            if (msg) {
                memcpy(msg, hdr, hl);
                if (meta_len) memcpy(msg + hl, meta, meta_len);
                rc = write_all(c->fd, msg, hl + meta_len);
            }
            free(msg);
            if (must_free) free(meta);
            if (rc < 0) { log_error("write: %m"); break; }
            continue;
        }

        size_t data_len;
        prepare_piece(line, hdr, sizeof hdr, data, &data_len);
        log_info("%s:%hu %s -> %s", c->ip, c->port, req, hdr);

        // Заголовок и данные отправляем ОДНИМ write. Если отправить их двумя,
        // сработает алгоритм Нейгла: второй пакет ждёт подтверждения первого,
        // а получатель шлёт подтверждение с задержкой ~40 мс (delayed ACK).
        // Итог - 40 мс простоя на каждый кусок, загрузка в десятки раз медленнее.
        size_t hdr_len = strlen(hdr);
        memcpy(out, hdr, hdr_len);
        memcpy(out + hdr_len, data, data_len);
        if (write_all(c->fd, out, hdr_len + data_len) < 0) {
            log_error("write: %m");
            break;
        }
    }

done:
    log_info("[-] %s:%hu отключился", c->ip, c->port);
    free(data);
    free(out);
    close(c->fd);
    free(c);
    return NULL;
}

// Обслуживает соединения на слушающем сокете srv (поток на клиента). Не возвращается.
static void seed_run(int srv) {
    for (;;) {
        struct sockaddr_in peer;
        socklen_t plen = sizeof peer;
        int fd = accept(srv, (struct sockaddr *)&peer, &plen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            log_error("accept: %m");
            continue;
        }

        // Каждому потоку - своя структура в куче (не указатель на стек!)
        struct client *c = malloc(sizeof *c);
        if (!c) { close(fd); continue; }
        c->fd = fd;
        inet_ntop(AF_INET, &peer.sin_addr, c->ip, sizeof c->ip);
        c->port = ntohs(peer.sin_port);

        pthread_t tid;
        int rc = pthread_create(&tid, NULL, client_thread, c);
        if (rc != 0) {
            log_error("pthread_create: %s", strerror(rc));
            close(fd);
            free(c);
            continue;
        }
        pthread_detach(tid);
    }
}

static int tracker_announce(const char *tip, unsigned short tport, const char *name,
                            uint64_t size, const char *hash, unsigned short my_port,
                            uint64_t piece, const char *meta_hash);

// Поток раздачи для качающего с -p (М3.2): seed_run в фоне, пока идёт загрузка
static void *seed_thread(void *arg) {
    seed_run((int)(intptr_t)arg);
    return NULL;
}

// =====================================================================
//                              КАЧАЮЩИЙ
// =====================================================================
// На каждого раздающего - свой поток и одно соединение (ФТ-12).
// Потоки берут куски из общей очереди: кто быстрее, тот и берёт следующий,
// поэтому быстрый пир сам собой отдаёт больше кусков. Если пир сломался,
// его кусок возвращается в очередь (ФТ-13), а недокачанное добирается
// повторными раундами, не больше MAX_ROUNDS.

// Спрашивает у трекера параметры файла (размер, хеш, размер куска, хеш
// метафайла) и список раздающих.
// Возврат: число пиров (>0), 0 - файла нет, -1 - ошибка.
static int tracker_get(const char *tip, unsigned short tport, const char *name,
                       uint64_t *size, char hash[HASH_HEX_LEN + 1], uint64_t *piece,
                       char meta_hash[HASH_HEX_LEN + 1], struct peer_addr *peers) {
    int fd = tcp_connect(tip, tport, NET_TIMEOUT_SEC);
    if (fd < 0) return -1;

    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "GET %s\n", name);
    if (write_all(fd, line, strlen(line)) < 0) { log_error("write: %m"); close(fd); return -1; }

    if (read_line(fd, line, sizeof line) <= 0) {
        log_error("Трекер не ответил");
        close(fd);
        return -1;
    }
    if (strcmp(line, "NOFILE") == 0) { close(fd); return 0; }

    // Ответ трекера тоже проверяем: значениям из сети не доверяем
    char *save;
    char *tag = strtok_r(line, " ", &save);
    char *size_s = strtok_r(NULL, " ", &save);
    char *hash_s = strtok_r(NULL, " ", &save);
    char *n_s = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);     // М1.1; у старого трекера его нет
    char *meta_s = strtok_r(NULL, " ", &save);      // М2.1; "-" - метафайла нет
    uint64_t n;
    *piece = PIECE_SIZE_DEFAULT;
    if (!tag || strcmp(tag, "FILE") != 0 || !size_s || !hash_s || !n_s ||
        parse_u64(size_s, size) < 0 || !valid_hash(hash_s) ||
        parse_u64(n_s, &n) < 0 || n == 0 || n > MAX_PEERS ||
        (piece_s && (parse_u64(piece_s, piece) < 0 || !valid_piece_size(*piece))) ||
        (meta_s && strcmp(meta_s, "-") != 0 && !valid_hash(meta_s))) {
        log_error("Неверный ответ трекера");
        close(fd);
        return -1;
    }
    snprintf(hash, HASH_HEX_LEN + 1, "%s", hash_s);
    snprintf(meta_hash, HASH_HEX_LEN + 1, "%s", meta_s ? meta_s : "-");

    int count = 0;
    for (uint64_t i = 0; i < n; i++) {
        if (read_line(fd, line, sizeof line) <= 0) break;
        char *ip = strtok_r(line, " ", &save);
        char *port_s = strtok_r(NULL, " ", &save);
        struct in_addr tmp;
        unsigned short port;
        if (!ip || !port_s || inet_pton(AF_INET, ip, &tmp) != 1 || parse_port(port_s, &port) < 0) {
            log_warn("Пропускаю неверную строку пира");
            continue;
        }
        snprintf(peers[count].ip, sizeof peers[count].ip, "%s", ip);
        peers[count].port = port;
        count++;
    }
    close(fd);
    return count > 0 ? count : -1;
}

// М2.1: получает метафайл у первого пира, который отдаст правильный.
// Правильный = его SHA-256 совпал с хешем от трекера и он описывает наш файл.
// Так поддельный метафайл от нечестного пира не пройдёт.
// Возврат: метафайл (malloc) или NULL.
static char *fetch_meta(struct peer_addr *peers, int npeers, struct dl *d,
                        const char *meta_hash, const char *file_hash, size_t *len_out) {
    size_t max = 200 + d->npieces * META_LINE;      // больше этого метафайл быть не может
    for (int i = 0; i < npeers; i++) {
        int fd = tcp_connect(peers[i].ip, peers[i].port, NET_TIMEOUT_SEC);
        if (fd < 0) continue;

        char line[LINE_MAX_LEN];
        snprintf(line, sizeof line, "META %s %" PRIu64 "\n", d->name, d->piece);
        uint64_t len;
        char *meta = NULL;
        char h[HASH_HEX_LEN + 1];
        if (write_all(fd, line, strlen(line)) == 0 && read_line(fd, line, sizeof line) > 0 &&
            strncmp(line, "DATA ", 5) == 0 && parse_u64(line + 5, &len) == 0 && len <= max &&
            (meta = malloc(len)) != NULL && read_all(fd, meta, len) == 0 &&
            sha256_buf(meta, len, h) == 0 && strcmp(h, meta_hash) == 0 &&
            (d->meta_hdr = meta_check(meta, len, d->size, d->piece, file_hash, NULL)) > 0) {
            close(fd);
            *len_out = len;
            return meta;
        }
        log_warn("[!] %s:%hu не отдал правильный метафайл", peers[i].ip, peers[i].port);
        free(meta);
        close(fd);
    }
    return NULL;
}

// М2.1: сверяет кусок с его хешем из метафайла. Возврат: 1 - целый, 0 - испорчен.
static int piece_ok(struct dl *d, uint64_t idx, const char *buf, size_t len) {
    if (d->meta == NULL) return 1;          // хешей кусков нет - проверит только общий хеш
    char h[HASH_HEX_LEN + 1];
    if (sha256_buf(buf, len, h) < 0) return 0;
    return memcmp(h, d->meta + d->meta_hdr + idx * META_LINE, HASH_HEX_LEN) == 0;
}

static size_t piece_len(struct dl *d, uint64_t idx) {
    uint64_t off = idx * d->piece;
    return (d->size - off < d->piece) ? (size_t)(d->size - off) : (size_t)d->piece;
}

// М3.1: берёт следующий кусок по порядку редкости (d->order), который есть
// у пира этого потока, свободен и не был прислан этим пиром испорченным.
// Курсор только идёт вперёд, поэтому выбор в среднем O(1). Если какой-то
// кусок вернули в очередь, он может оказаться позади курсора - тогда
// начинаем с начала. Возврат: номер куска или -1, если подходящих нет.
static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static int64_t take_piece(struct dl *d, struct worker *w) {
    int64_t idx = -1;
    pthread_mutex_lock(&d->lock);
    if (w->seen_returned != d->returned) {
        w->cursor = 0;
        w->seen_returned = d->returned;
    }
    while (w->cursor < d->npieces) {
        uint32_t i = d->order[w->cursor++];
        if (d->state[i] == PIECE_TODO && w->have[i] == '1' && !w->skip[i]) {
            d->state[i] = PIECE_BUSY;
            idx = i;
            break;
        }
    }
    pthread_mutex_unlock(&d->lock);
    return idx;
}

static void finish_piece(struct dl *d, uint64_t idx, int ok) {
    if (ok) {
        // М2.3: отмечаем кусок в карте. Данные куска уже записаны в .part,
        // поэтому после kill -9 карта никогда не скажет "есть" про кусок,
        // которого нет. А если отметка не успела - кусок просто скачается ещё раз.
        if (pwrite(d->map_fd, "1", 1, (off_t)(d->map_hdr + (long)idx)) != 1)
            log_error("запись в карту кусков: %m");
    }
    pthread_mutex_lock(&d->lock);
    if (ok) {
        d->state[idx] = PIECE_DONE;
        d->done++;
        d->bytes_done += piece_len(d, idx);
    } else {
        d->state[idx] = PIECE_TODO;         // вернуть в очередь - достанется другому пиру
        d->returned++;                      // М3.1: потоки начнут свой order сначала
    }
    pthread_mutex_unlock(&d->lock);
}

// Запрашивает у пира один кусок, проверяет его хеш и пишет в .part.
// Возврат: 0 - ок, -1 - сбой связи или протокола, -2 - кусок испорчен (М2.1).
static int fetch_piece(int fd, struct dl *d, uint64_t idx, char *buf) {
    uint64_t off = idx * d->piece;
    size_t want = piece_len(d, idx);

    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "PIECE %s %" PRIu64 " %" PRIu64 "\n", d->name, idx, d->piece);
    if (write_all(fd, line, strlen(line)) < 0) return -1;

    if (read_line(fd, line, sizeof line) <= 0) return -1;
    uint64_t len;
    if (strncmp(line, "DATA ", 5) != 0 || parse_u64(line + 5, &len) < 0) {
        log_warn("кусок %" PRIu64 ": ответ \"%s\"", idx, line);
        return -1;
    }
    // Длину сверяем с ожидаемой: иначе чужой пир заставит нас прочитать
    // сколько угодно байт или записать кусок не того размера
    if (len != want) {
        log_warn("кусок %" PRIu64 ": длина %" PRIu64 ", ждали %zu", idx, len, want);
        return -1;
    }
    if (read_all(fd, buf, want) < 0) return -1;

    // М2.1: испорченный кусок не пишем в файл вообще
    if (!piece_ok(d, idx, buf, want)) return -2;

    // pwrite пишет по смещению и не трогает общую позицию в файле,
    // поэтому разные потоки могут писать в один fd одновременно
    size_t put = 0;
    while (put < want) {
        ssize_t n = pwrite(d->fd, buf + put, want - put, (off_t)(off + put));
        if (n < 0) {
            if (errno == EINTR) continue;
            log_error("pwrite: %m");
            return -1;
        }
        put += (size_t)n;
    }
    return 0;
}

// М3.1: спрашивает у пира, какие куски у него есть. Старый пир без
// BITFIELD ответит "ERR unknown" - тогда считаем, что у него есть всё.
// Возврат: 0 - ок, -1 - сбой.
static int get_bitfield(int fd, struct dl *d, char *have) {
    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "BITFIELD %s %" PRIu64 "\n", d->name, d->piece);
    if (write_all(fd, line, strlen(line)) < 0 || read_line(fd, line, sizeof line) <= 0) return -1;
    if (strcmp(line, "ERR unknown") == 0) {
        memset(have, '1', d->npieces);
        return 0;
    }
    uint64_t n;
    if (strncmp(line, "DATA ", 5) != 0 || parse_u64(line + 5, &n) < 0 || n != d->npieces) return -1;
    if (n > 0 && read_all(fd, have, n) < 0) return -1;
    for (uint64_t i = 0; i < n; i++)
        if (have[i] != '0' && have[i] != '1') return -1;
    return 0;
}

// М3.1: считает, у скольких пиров есть каждый кусок, и сортирует куски
// от редких к частым. Среди одинаково редких порядок случайный - так разные
// качающие не набрасываются на одни и те же куски. Вызывается под d->lock.
static void compute_order(struct dl *d, struct worker *workers, int n) {
    unsigned hist[MAX_PEERS + 1] = {0};
    for (uint64_t i = 0; i < d->npieces; i++) {
        d->avail[i] = 0;
        for (int k = 0; k < n; k++)
            if (workers[k].active && workers[k].have[i] == '1') d->avail[i]++;
        if (d->state[i] == PIECE_TODO) hist[d->avail[i]]++;
    }

    // Сортируем по ключу (редкость, случайное число, номер) одним qsort:
    // всё упаковано в одно 64-битное число. Номер куска < 2^20 (META_MAX_PIECES),
    // редкость <= 32, на случайное число остаётся 26 бит
    uint64_t *keys = malloc((d->npieces ? d->npieces : 1) * sizeof *keys);
    static unsigned seed;
    if (seed == 0) seed = (unsigned)time(NULL) ^ (unsigned)getpid();
    for (uint64_t i = 0; i < d->npieces; i++) {
        uint64_t rnd = (uint64_t)rand_r(&seed) & 0x3FFFFFF;
        if (keys) keys[i] = ((uint64_t)d->avail[i] << 46) | (rnd << 20) | i;
    }
    if (keys) {
        qsort(keys, d->npieces, sizeof *keys, cmp_u64);
        for (uint64_t i = 0; i < d->npieces; i++) d->order[i] = (uint32_t)(keys[i] & 0xFFFFF);
    } else {
        for (uint64_t i = 0; i < d->npieces; i++) d->order[i] = (uint32_t)i;   // без памяти - по порядку
    }
    free(keys);

    // В журнал: сколько оставшихся кусков есть у 1, 2, ... пиров
    char text[256];
    size_t len = (size_t)snprintf(text, sizeof text, "Rarest first, осталось кусков по числу владельцев:");
    for (int a = 0; a <= MAX_PEERS && len < sizeof text; a++)
        if (hist[a]) len += (size_t)snprintf(text + len, sizeof text - len, " у %d - %u;", a, hist[a]);
    log_info("%s", text);
}

// Поток на одного раздающего: берёт куски из очереди, пока они есть.
static void *worker_thread(void *arg) {
    struct worker *w = arg;
    struct dl *d = w->d;

    char *buf = malloc(d->piece);
    w->active = 0;
    int fd = buf ? tcp_connect(w->peer.ip, w->peer.port, NET_TIMEOUT_SEC) : -1;
    if (fd < 0) {
        log_warn("[!] %s:%hu недоступен", w->peer.ip, w->peer.port);
    } else if (get_bitfield(fd, d, w->have) < 0) {
        log_warn("[!] %s:%hu не прислал BITFIELD", w->peer.ip, w->peer.port);
        close(fd);
        fd = -1;
    } else {
        w->active = 1;
    }

    // М3.1: ждём, пока все потоки раунда получат BITFIELD, и download()
    // посчитает по ним редкость кусков. Ждать обязаны все, даже неудачные:
    // download() считает пришедших
    pthread_mutex_lock(&d->lock);
    d->ready++;
    pthread_cond_broadcast(&d->cond);
    while (!d->order_ready) pthread_cond_wait(&d->cond, &d->lock);
    w->cursor = 0;
    w->seen_returned = d->returned;
    pthread_mutex_unlock(&d->lock);

    if (fd < 0) {
        free(buf);
        return NULL;
    }

    for (;;) {
        int64_t idx = take_piece(d, w);
        if (idx < 0) break;                 // подходящих свободных кусков больше нет

        int rc = fetch_piece(fd, d, (uint64_t)idx, buf);
        if (rc == -2) {
            // М2.1: соединение в порядке, но кусок испорчен. Отдаём его другим
            // пирам, а этому больше не доверяем именно этот кусок
            log_warn("[!] кусок %" PRId64 " от %s:%hu испорчен (хеш куска не совпал), возьмём у другого пира",
                     idx, w->peer.ip, w->peer.port);
            w->skip[idx] = 1;
            finish_piece(d, (uint64_t)idx, 0);
            continue;
        }
        if (rc < 0) {
            log_warn("[!] %s:%hu сбой на куске %" PRId64 ", кусок вернулся в очередь",
                    w->peer.ip, w->peer.port, idx);
            finish_piece(d, (uint64_t)idx, 0);
            break;                          // с этим пиром в этом раунде больше не работаем
        }
        finish_piece(d, (uint64_t)idx, 1);
        w->got++;
        log_debug("кусок %" PRId64 " (есть у %u пиров) от %s:%hu",
                  idx, d->avail[idx], w->peer.ip, w->peer.port);
    }

    close(fd);
    free(buf);
    return NULL;
}

// М2.3: открывает name.part и карту name.part.map. Если они остались от
// прошлого запуска того же файла - продолжаем с места обрыва: куски,
// отмеченные в карте, перепроверяем по хешам (М2.1), испорченные качаем заново.
// Иначе начинаем с нуля. Возврат: 0 - ок, -1 - ошибка.
static int open_part(struct dl *d, const char *part, const char *map, const char *file_hash) {
    // Первая строка карты привязывает её к конкретному файлу:
    // от другого файла или другого размера куска карта не подойдёт
    char hdr[200];
    int hl = snprintf(hdr, sizeof hdr, "P2PMAP %" PRIu64 " %" PRIu64 " %s\n", d->size, d->piece, file_hash);
    d->map_hdr = hl;
    size_t map_len = (size_t)hl + d->npieces;     // строка + по байту '0'/'1' на кусок

    d->fd = open(part, O_RDWR);
    d->map_fd = open(map, O_RDWR);
    char *m = malloc(map_len);
    char *buf = malloc(d->piece);
    struct stat st;
    if (m && buf && d->fd >= 0 && d->map_fd >= 0 && fstat(d->fd, &st) == 0 &&
        (uint64_t)st.st_size == d->size && pread_all(d->map_fd, m, map_len, 0) == 0 &&
        memcmp(m, hdr, (size_t)hl) == 0) {
        uint64_t bad = 0;
        for (uint64_t i = 0; i < d->npieces; i++) {
            if (m[hl + i] != '1') continue;
            size_t len = piece_len(d, i);
            if (pread_all(d->fd, buf, len, i * d->piece) == 0 && piece_ok(d, i, buf, len)) {
                d->state[i] = PIECE_DONE;
                d->done++;
                d->bytes_done += len;
            } else {
                log_warn("кусок %" PRIu64 " в %s испорчен, скачаем его заново", i, part);
                if (pwrite(d->map_fd, "0", 1, (off_t)(hl + (long)i)) != 1) log_error("pwrite: %m");
                bad++;
            }
        }
        log_info("Докачка: уже есть %" PRIu64 " из %" PRIu64 " кусков (испорченных: %" PRIu64 ")",
                 d->done, d->npieces, bad);
        free(m);
        free(buf);
        return 0;
    }
    free(buf);

    // Начинаем с нуля
    if (d->fd >= 0) close(d->fd);
    if (d->map_fd >= 0) close(d->map_fd);
    d->fd = open(part, O_RDWR | O_CREAT | O_TRUNC, 0644);
    d->map_fd = open(map, O_RDWR | O_CREAT | O_TRUNC, 0644);
    int rc = -1;
    if (d->fd < 0 || d->map_fd < 0) log_error("%s / %s: %m", part, map);
    // Сразу задаём итоговый размер: куски можно писать в любом порядке
    else if (ftruncate(d->fd, (off_t)d->size) < 0) log_error("ftruncate: %m");
    else if (m) {
        memcpy(m, hdr, (size_t)hl);
        memset(m + hl, '0', d->npieces);
        if (write_all(d->map_fd, m, map_len) < 0) log_error("%s: %m", map);
        else rc = 0;
    }
    free(m);
    return rc;
}

// Записывает файл целиком через временный файл и rename: файл либо старый,
// либо новый целиком, но никогда не наполовину записанный.
static int save_file(const char *path, const char *data, size_t len) {
    char tmp[NAME_MAX_LEN + 16];
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { log_error("%s: %m", tmp); return -1; }
    int rc = write_all(fd, data, len);
    if (close(fd) < 0) rc = -1;
    if (rc == 0 && rename(tmp, path) < 0) rc = -1;
    if (rc < 0) { log_error("%s: %m", path); unlink(tmp); }
    return rc;
}

// ---------- Прогресс загрузки (М1.2) ----------

#define PROGRESS_TICK_MS 500    // как часто обновлять прогресс
#define MB (1024.0 * 1024.0)

// Монотонное время в секундах: не прыгает при переводе системных часов
static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

// Поток прогресса: раз в PROGRESS_TICK_MS считает проценты, текущую скорость
// и оставшееся время. В терминале - одна строка, обновляемая на месте;
// если вывод перенаправлен в файл - отдельные строки журнала.
static void *progress_thread(void *arg) {
    struct dl *d = arg;
    double prev_t = d->t_start;
    uint64_t prev_b = d->bytes_start;       // М2.3: при докачке часть уже была

    for (;;) {
        // Спим порциями по 100 мс, чтобы быстро заметить конец загрузки
        int finished = 0;
        for (int i = 0; i < PROGRESS_TICK_MS / 100 && !finished; i++) {
            usleep(100 * 1000);
            pthread_mutex_lock(&d->lock);
            finished = d->finished;
            pthread_mutex_unlock(&d->lock);
        }
        if (finished) break;

        pthread_mutex_lock(&d->lock);
        uint64_t b = d->bytes_done;
        pthread_mutex_unlock(&d->lock);

        double t = now_sec();
        double speed = (double)(b - prev_b) / (t - prev_t);          // за последний интервал
        double avg = (double)(b - d->bytes_start) / (t - d->t_start); // за весь этот запуск
        double pct = d->size ? 100.0 * (double)b / (double)d->size : 100.0;
        prev_t = t;
        prev_b = b;

        // Оставшееся время считаем по средней скорости: она стабильнее текущей
        char eta[32];
        if (avg > 0) {
            long sec = (long)((double)(d->size - b) / avg + 0.5);
            snprintf(eta, sizeof eta, "%ld:%02ld", sec / 60, sec % 60);
        } else {
            snprintf(eta, sizeof eta, "--:--");
        }

        char text[200];
        snprintf(text, sizeof text, "%s: %5.1f%%  %.1f/%.1f МБ  %.1f МБ/с  осталось %s",
                 d->name, pct, (double)b / MB, (double)d->size / MB, speed / MB, eta);
        if (log_is_tty()) log_status(text);
        else log_info("Прогресс %s", text);
    }
    log_status(NULL);                       // стереть строку прогресса
    return NULL;
}

// Скачивает файл: GET у трекера, метафайл, куски параллельно у всех пиров
// с проверкой каждого (М2.1), докачка (М2.3), проверка общего хеша,
// переименование name.part -> name. В *piece_out - размер куска файла.
// С my_port != 0 сразу начинает раздавать скачанные куски (М3.2) и ставит *seeding = 1.
// Возврат: 0 - ок; -1 - ошибка; -2 - файл не докачан, но скачанные куски
// продолжают раздаваться (М3.2).
static int download(const char *tip, unsigned short tport, const char *name,
                    unsigned short my_port, uint64_t *piece_out, int *seeding) {
    struct peer_addr peers[MAX_PEERS];
    char hash[HASH_HEX_LEN + 1], meta_hash[HASH_HEX_LEN + 1];
    uint64_t size, piece;

    int npeers = tracker_get(tip, tport, name, &size, hash, &piece, meta_hash, peers);
    if (npeers == 0) { log_error("Трекер: файла %s нет (NOFILE)", name); return -1; }
    if (npeers < 0) return -1;
    log_info("Файл %s: %" PRIu64 " байт, кусок %" PRIu64 " байт, раздающих: %d",
             name, size, piece, npeers);
    *piece_out = piece;

    // Качаем во временный name.part, а в name переименуем только после
    // проверки хеша (ФТ-14): недокачанный файл не выдаст себя за готовый
    char part[NAME_MAX_LEN + 8], map[NAME_MAX_LEN + 16], meta_path[NAME_MAX_LEN + 8];
    snprintf(part, sizeof part, "%s.part", name);
    snprintf(map, sizeof map, "%s.part.map", name);
    snprintf(meta_path, sizeof meta_path, "%s.meta", name);

    // static: при раздаче во время загрузки (М3.2) на d смотрят потоки
    // раздающего, и d должна жить дольше этой функции. download вызывается
    // один раз за запуск программы, так что static здесь безопасен
    static struct dl d;
    memset(&d, 0, sizeof d);
    *seeding = 0;
    d.size = size;
    d.piece = piece;
    d.npieces = (size + piece - 1) / piece;             // у пустого файла 0 кусков
    d.name = name;
    d.fd = d.map_fd = -1;
    pthread_mutex_init(&d.lock, NULL);
    pthread_cond_init(&d.cond, NULL);
    int keep = 0;                           // М2.3: сохранить .part и карту для докачки
    char *meta = NULL;
    size_t meta_len = 0;
    struct worker workers[MAX_PEERS] = {0};

    // М2.1: хеши кусков
    if (strcmp(meta_hash, "-") != 0) {
        meta = fetch_meta(peers, npeers, &d, meta_hash, hash, &meta_len);
        if (meta == NULL) { log_error("Ни один раздающий не отдал правильный метафайл"); goto fail; }
        d.meta = meta;
        log_info("Метафайл получен, его хеш совпал с хешем от трекера");
    } else {
        log_warn("У трекера нет хеша метафайла: куски проверим только общим хешем файла");
    }

    size_t np = d.npieces ? d.npieces : 1;
    d.state = calloc(np, 1);                // calloc -> все PIECE_TODO
    d.avail = calloc(np, sizeof *d.avail);  // М3.1
    d.order = calloc(np, sizeof *d.order);
    if (!d.state || !d.avail || !d.order) { log_error("calloc: %m"); goto fail; }
    if (open_part(&d, part, map, hash) < 0) goto fail;
    d.bytes_start = d.bytes_done;

    for (int i = 0; i < npeers; i++) {
        workers[i].skip = calloc(np, 1);
        workers[i].have = calloc(np, 1);    // М3.1
        if (!workers[i].skip || !workers[i].have) { log_error("calloc: %m"); goto fail; }
    }

    // М3.2: раздаём уже скачанные куски, не дожидаясь конца загрузки:
    // открываем порт и сразу объявляемся трекеру
    if (my_port) {
        int srv = tcp_listen(my_port, BACKLOG);
        if (srv < 0) goto fail;
        pthread_mutex_lock(&seed_lock);
        seed_name = name;
        seed_piece = piece;
        seed_meta = meta;
        seed_meta_len = meta_len;
        snprintf(seed_part, sizeof seed_part, "%s", part);
        seed_dl = &d;
        pthread_mutex_unlock(&seed_lock);

        pthread_t st;
        if (tracker_announce(tip, tport, name, size, hash, my_port, piece, meta_hash) < 0 ||
            pthread_create(&st, NULL, seed_thread, (void *)(intptr_t)srv) != 0) {
            pthread_mutex_lock(&seed_lock);
            seed_dl = NULL;
            pthread_mutex_unlock(&seed_lock);
            close(srv);
            goto fail;
        }
        pthread_detach(st);
        *seeding = 1;
        log_info("Раздаю уже скачанные куски на порту %hu, не дожидаясь конца загрузки", my_port);
    }

    // М1.2: поток прогресса работает, пока идут раунды загрузки.
    // Запускаем его последним: после этого goto fail уже не бывает
    d.t_start = now_sec();
    pthread_t progress_tid;
    int progress_on = (d.npieces > d.done &&
                       pthread_create(&progress_tid, NULL, progress_thread, &d) == 0);

    for (int round = 1; round <= MAX_ROUNDS && d.done < d.npieces; round++) {
        log_info("Раунд %d: осталось %" PRIu64 " из %" PRIu64 " кусков",
               round, d.npieces - d.done, d.npieces);

        pthread_t tids[MAX_PEERS];
        int started[MAX_PEERS] = {0};
        int nstarted = 0;
        d.ready = 0;
        d.order_ready = 0;
        for (int i = 0; i < npeers; i++) {
            workers[i].d = &d;
            workers[i].peer = peers[i];
            workers[i].got = 0;
            workers[i].active = 0;
            int rc = pthread_create(&tids[i], NULL, worker_thread, &workers[i]);
            if (rc != 0) log_error("pthread_create: %s", strerror(rc));
            else { started[i] = 1; nstarted++; }
        }

        // М3.1: когда все потоки получили BITFIELD, считаем редкость кусков
        // и порядок, и отпускаем потоки качать
        pthread_mutex_lock(&d.lock);
        while (d.ready < nstarted) pthread_cond_wait(&d.cond, &d.lock);
        compute_order(&d, workers, npeers);
        d.order_ready = 1;
        pthread_cond_broadcast(&d.cond);
        pthread_mutex_unlock(&d.lock);

        // Здесь нужен join, а не detach: ждём окончания раунда
        for (int i = 0; i < npeers; i++) {
            if (!started[i]) continue;
            pthread_join(tids[i], NULL);
            if (workers[i].got > 0)
                log_info("от %s:%hu получено кусков: %d", peers[i].ip, peers[i].port, workers[i].got);
        }
        if (d.done < d.npieces && round < MAX_ROUNDS) sleep(1);   // пауза перед следующей попыткой
    }

    if (progress_on) {
        pthread_mutex_lock(&d.lock);
        d.finished = 1;
        pthread_mutex_unlock(&d.lock);
        pthread_join(progress_tid, NULL);
    }
    double elapsed = now_sec() - d.t_start;
    if (d.done == d.npieces && d.bytes_done > d.bytes_start)
        log_info("Скачано %.1f МБ за %.2f с, в среднем %.1f МБ/с",
                 (double)(d.bytes_done - d.bytes_start) / MB, elapsed,
                 (double)(d.bytes_done - d.bytes_start) / MB / elapsed);

    if (d.done < d.npieces) {
        log_error("Не удалось скачать %" PRIu64 " кусков за %d раунда",
                d.npieces - d.done, MAX_ROUNDS);
        // М2.3: всё, что скачано и проверено, остаётся - следующий запуск докачает
        log_info("Скачанное сохранено в %s, при повторном запуске загрузка продолжится", part);
        keep = 1;
        goto fail;
    }
    if (close(d.fd) < 0) { log_error("close: %m"); d.fd = -1; goto fail; }
    d.fd = -1;

    // Проверка целостности: хеш всего файла должен совпасть с объявленным
    char got_hash[HASH_HEX_LEN + 1];
    if (sha256_file(part, got_hash) < 0) goto fail;
    if (strcmp(got_hash, hash) != 0) {
        log_error("Хеш не совпал (ждали %s, получили %s): файл испорчен и удалён", hash, got_hash);
        goto fail;
    }
    // Переименовываем под seed_lock: раздающий (М3.2) в этот момент
    // переключается с готовых кусков .part на целый файл
    pthread_mutex_lock(&seed_lock);
    int rc = rename(part, name);
    if (rc == 0) seed_dl = NULL;
    pthread_mutex_unlock(&seed_lock);
    if (rc < 0) { log_error("rename: %m"); goto fail; }
    close(d.map_fd);
    d.map_fd = -1;
    unlink(map);                            // загрузка закончена - карта больше не нужна

    // Метафайл сохраняем рядом с файлом: после загрузки мы станем
    // раздающим и не будем строить его заново (start_seeding возьмёт готовый)
    if (meta) save_file(meta_path, meta, meta_len);

    log_info("Готово: %s скачан, хеш совпал", name);
    for (int i = 0; i < npeers; i++) { free(workers[i].skip); free(workers[i].have); }
    if (!*seeding) free(meta);              // при раздаче метафайл нужен раздающему
    free(d.state);
    free(d.avail);
    free(d.order);
    return 0;

fail:
    if (d.fd >= 0) close(d.fd);
    if (d.map_fd >= 0) close(d.map_fd);
    for (int i = 0; i < npeers; i++) { free(workers[i].skip); free(workers[i].have); }
    if (*seeding && keep) {
        // М3.2: файл не докачан, но проверенные куски полезны другим -
        // продолжаем их раздавать. Раздающий смотрит на d.state и метафайл,
        // поэтому их не освобождаем (d - static)
        log_info("Продолжаю раздавать скачанные куски: %" PRIu64 " из %" PRIu64, d.done, d.npieces);
        return -2;
    }
    if (*seeding) {                         // раздавать нечего - отключаем раздачу
        pthread_mutex_lock(&seed_lock);
        seed_dl = NULL;
        pthread_mutex_unlock(&seed_lock);
    }
    if (!keep) {                            // испорченный файл не оставляем
        unlink(part);
        unlink(map);
    }
    if (!*seeding) free(meta);
    free(d.state);
    free(d.avail);
    free(d.order);
    return -1;
}

// =====================================================================
//                     Объявление трекеру и main
// =====================================================================

// Сообщает трекеру, что мы раздаём файл. Возврат: 0 - ок, -1 - ошибка.
static int tracker_announce(const char *tip, unsigned short tport, const char *name,
                            uint64_t size, const char *hash, unsigned short my_port,
                            uint64_t piece, const char *meta_hash) {
    int fd = tcp_connect(tip, tport, NET_TIMEOUT_SEC);
    if (fd < 0) return -1;

    char msg[LINE_MAX_LEN];
    // Хеш метафайла "-" (у трекера его не было) не отправляем: трекер его не примет
    if (strcmp(meta_hash, "-") == 0)
        snprintf(msg, sizeof msg, "ANNOUNCE %s %" PRIu64 " %s %hu %" PRIu64 "\n",
                 name, size, hash, my_port, piece);
    else
        snprintf(msg, sizeof msg, "ANNOUNCE %s %" PRIu64 " %s %hu %" PRIu64 " %s\n",
                 name, size, hash, my_port, piece, meta_hash);

    char reply[LINE_MAX_LEN];
    int rc = -1;
    if (write_all(fd, msg, strlen(msg)) < 0) log_error("write: %m");
    else if (read_line(fd, reply, sizeof reply) <= 0) log_error("Трекер не ответил");
    else if (strcmp(reply, "OK") != 0) log_error("Трекер отказал: %s", reply);
    else rc = 0;

    close(fd);
    return rc;
}

// М2.1: метафайл раздаваемого файла. Если рядом лежит name.meta для того же
// размера куска и он не старее самого файла - берём его, иначе строим заново
// (это одно чтение файла) и сохраняем. Заодно получаем хеш всего файла.
static int load_meta(const char *name, uint64_t piece, const struct stat *st,
                     char **meta, size_t *len, char hash[HASH_HEX_LEN + 1]) {
    char path[NAME_MAX_LEN + 8];
    snprintf(path, sizeof path, "%s.meta", name);

    struct stat ms;
    if (stat(path, &ms) == 0 && S_ISREG(ms.st_mode) &&
        (ms.st_mtim.tv_sec > st->st_mtim.tv_sec ||
         (ms.st_mtim.tv_sec == st->st_mtim.tv_sec && ms.st_mtim.tv_nsec >= st->st_mtim.tv_nsec)) &&
        (uint64_t)ms.st_size <= 200 + ((uint64_t)st->st_size / piece + 1) * META_LINE) {
        int fd = open(path, O_RDONLY);
        char *buf = malloc((size_t)ms.st_size + 1);
        if (fd >= 0 && buf && pread_all(fd, buf, (size_t)ms.st_size, 0) == 0 &&
            meta_check(buf, (size_t)ms.st_size, (uint64_t)st->st_size, piece, NULL, hash) > 0) {
            close(fd);
            *meta = buf;
            *len = (size_t)ms.st_size;
            log_info("Метафайл %s взят готовый", path);
            return 0;
        }
        if (fd >= 0) close(fd);
        free(buf);
    }

    if (build_meta(name, piece, meta, len, hash) < 0) return -1;
    save_file(path, *meta, *len);
    log_info("Построен метафайл %s", path);
    return 0;
}

// Проверяет файл, слушает порт, объявляется трекеру и раздаёт. Возвращается только при ошибке.
static int start_seeding(const char *name, unsigned short my_port,
                         const char *tip, unsigned short tport, uint64_t piece) {
    struct stat st;
    if (lstat(name, &st) < 0) { log_error("%s: %m", name); return 1; }
    if (!S_ISREG(st.st_mode)) { log_error("%s: не обычный файл", name); return 1; }

    // М2.1: метафайл и хеш файла. Хеш метафайла сообщаем трекеру - по нему
    // качающие проверят метафайл, полученный от любого раздающего
    char hash[HASH_HEX_LEN + 1], meta_hash[HASH_HEX_LEN + 1];
    if (load_meta(name, piece, &st, &seed_meta, &seed_meta_len, hash) < 0) return 1;
    if (sha256_buf(seed_meta, seed_meta_len, meta_hash) < 0) return 1;
    seed_name = name;
    seed_piece = piece;

    // Сначала слушаем порт, потом объявляемся (ФТ-7): иначе качающий может
    // прийти раньше, чем мы готовы принимать соединения
    int srv = tcp_listen(my_port, BACKLOG);
    if (srv < 0) return 1;

    if (tracker_announce(tip, tport, name, (uint64_t)st.st_size, hash, my_port, piece, meta_hash) < 0) {
        close(srv);
        return 1;
    }
    log_info("Раздаю %s (%" PRIu64 " байт, кусок %" PRIu64 ", sha256 %s) на порту %hu",
             name, (uint64_t)st.st_size, piece, hash, my_port);

    seed_run(srv);                          // не возвращается
    return 0;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Использование: %s [опции] seed|get <файл>\n"
            "  seed <файл>   раздавать файл (нужен -p)\n"
            "  get  <файл>   скачать файл; с -p после загрузки раздавать его\n"
            "Опции (М1.1):\n"
            "  -p <порт>         свой порт для раздачи (у get по умолчанию 0 - только скачать)\n"
            "  -t <ip>[:<порт>]  адрес трекера (по умолчанию %s:%d)\n"
            "  -s <байт>         размер куска для seed, %d..%d (по умолчанию %d)\n"
            "  -d <каталог>      каталог раздачи/загрузки (по умолчанию текущий)\n"
            "  -l <файл>         файл журнала (по умолчанию %s в каталоге раздачи)\n",
            prog, DEFAULT_TRACKER_IP, DEFAULT_TRACKER_PORT,
            PIECE_SIZE_MIN, PIECE_SIZE_MAX, PIECE_SIZE_DEFAULT, LOG_FILE);
    exit(1);
}

// Разбирает "ip" или "ip:порт" для -t. Возврат: 0 - ок, -1 - неверно.
static int parse_tracker(char *arg, char *ip, size_t ip_max, unsigned short *port) {
    char *colon = strchr(arg, ':');
    if (colon) {
        *colon = '\0';
        if (parse_port(colon + 1, port) < 0) return -1;
    }
    struct in_addr tmp;
    if (inet_pton(AF_INET, arg, &tmp) != 1) return -1;
    snprintf(ip, ip_max, "%s", arg);
    return 0;
}

int main(int argc, char *argv[]) {
    unsigned short my_port = 0, tport = DEFAULT_TRACKER_PORT;
    char tip[INET_ADDRSTRLEN] = DEFAULT_TRACKER_IP;
    uint64_t piece = PIECE_SIZE_DEFAULT;
    const char *dir = NULL;
    const char *log_path = LOG_FILE;

    // Опции (М1.1). getopt в glibc переставляет аргументы, поэтому опции
    // можно писать и до, и после "seed <файл>"
    int opt;
    while ((opt = getopt(argc, argv, "p:t:s:d:l:")) != -1) {
        switch (opt) {
        case 'p':
            if (strcmp(optarg, "0") != 0 && parse_port(optarg, &my_port) < 0) usage(argv[0]);
            break;
        case 't':
            if (parse_tracker(optarg, tip, sizeof tip, &tport) < 0) usage(argv[0]);
            break;
        case 's':
            if (parse_u64(optarg, &piece) < 0 || !valid_piece_size(piece)) {
                fprintf(stderr, "Размер куска должен быть от %d до %d байт\n", PIECE_SIZE_MIN, PIECE_SIZE_MAX);
                return 1;
            }
            break;
        case 'd': dir = optarg; break;
        case 'l': log_path = optarg; break;
        default:  usage(argv[0]);
        }
    }
    if (argc - optind != 2) usage(argv[0]);
    const char *mode = argv[optind];
    const char *name = argv[optind + 1];

    int is_get = (strcmp(mode, "get") == 0);
    if (!is_get && strcmp(mode, "seed") != 0) usage(argv[0]);
    if (!is_get && my_port == 0) {
        fprintf(stderr, "Для seed нужен свой порт: -p <порт>\n");
        return 1;
    }
    if (!valid_name(name)) {
        fprintf(stderr, "Недопустимое имя файла: %s (буквы, цифры, . _ -, без / и ведущей точки)\n", name);
        return 1;
    }

    // Каталог раздачи (М1.1): переходим в него, и дальше все имена файлов,
    // включая журнал, - относительно него. Раздаём по-прежнему только файлы
    // из этого каталога: имя без '/' не даст выйти за его пределы.
    if (dir && chdir(dir) < 0) { perror(dir); return 1; }

    signal(SIGPIPE, SIG_IGN);               // запись в закрытый сокет -> EPIPE, а не смерть процесса

    // Журнал (М1.5): в терминал и в файл. В метке - порт, чтобы различать
    // несколько пиров, пишущих в один журнал.
    char tag[32];
    if (my_port) snprintf(tag, sizeof tag, "peer:%hu", my_port);
    else snprintf(tag, sizeof tag, "peer:get");
    if (log_init(log_path, tag) < 0) return 1;

    if (is_get) {
        // Размер куска при загрузке - тот, что сообщил трекер, а не наш -s:
        // так пиры с разными -s не ломают друг друга
        int seeding = 0;
        int rc = download(tip, tport, name, my_port, &piece, &seeding);
        if (rc == -1) return 1;
        // М3.2: раздача уже идёт в фоновых потоках с начала загрузки - и
        // после неё мы так и остаёмся раздающим (ФТ-15). Просто ждём
        if (seeding) for (;;) pause();
        if (my_port == 0) return 0;         // только скачать
    }
    return start_seeding(name, my_port, tip, tport, piece);
}
