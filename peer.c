// Пир: раздаёт и качает файлы.
// Сборка: make
// Запуск:
//   ./peer seed <файл> <порт> [ip_трекера] [порт_трекера]   - раздавать файл
//   ./peer get  <файл> <порт> [ip_трекера] [порт_трекера]   - скачать и потом раздавать
//                                                            (порт 0 - только скачать)
//   по умолчанию трекер 127.0.0.1:9000
//
// Файл разделён на две части:
//   РАЗДАЮЩИЙ - отдаёт куски по команде PIECE (каркас - server.c с занятий);
//   КАЧАЮЩИЙ  - качает куски параллельно у нескольких пиров.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common.h"

#define BACKLOG 16
#define CLIENT_TIMEOUT 30       // сек. без запросов - раздающий отключает клиента
#define DEFAULT_TRACKER_IP "127.0.0.1"
#define DEFAULT_TRACKER_PORT 9000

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

// Разбирает строку "PIECE <имя> <номер>" и готовит ответ.
// В hdr пишется заголовок ("DATA <длина>\n" или "ERR <причина>\n"),
// в data - сами байты куска, в *data_len - их число (0 при ошибке).
static void prepare_piece(char *line, char *hdr, size_t hdr_max,
                          char *data, size_t *data_len) {
    *data_len = 0;

    char *save;
    char *cmd = strtok_r(line, " ", &save);
    char *name = strtok_r(NULL, " ", &save);
    char *idx_s = strtok_r(NULL, " ", &save);
    uint64_t idx;

    if (!cmd || strcmp(cmd, "PIECE") != 0) { snprintf(hdr, hdr_max, "ERR unknown\n"); return; }
    if (!name || !idx_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }

    // Имя проверяем здесь, хотя трекер его уже проверял: запрос PIECE может
    // прислать кто угодно, а не только честный пир (вопрос 3 на защите)
    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; }
    if (parse_u64(idx_s, &idx) < 0) { snprintf(hdr, hdr_max, "ERR index\n"); return; }

    // O_NOFOLLOW - не идём по символической ссылке (она могла бы вести за
    // пределы каталога). Открываем имя без пути, т.е. только в текущем каталоге.
    int fd = open(name, O_RDONLY | O_NOFOLLOW);
    if (fd < 0) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }

    struct stat st;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) {    // только обычные файлы (ФТ-10)
        snprintf(hdr, hdr_max, "ERR nofile\n");
        close(fd);
        return;
    }

    uint64_t size = (uint64_t)st.st_size;
    uint64_t npieces = (size + PIECE_SIZE - 1) / PIECE_SIZE;   // у пустого файла 0 кусков
    if (idx >= npieces) {
        snprintf(hdr, hdr_max, "ERR range\n");
        close(fd);
        return;
    }

    // Последний кусок может быть короче
    uint64_t off = idx * PIECE_SIZE;
    size_t want = (size - off < PIECE_SIZE) ? (size_t)(size - off) : PIECE_SIZE;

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
    char *data = malloc(PIECE_SIZE);        // 16 КБ - в куче, а не на стеке потока
    char *out = malloc(sizeof hdr + PIECE_SIZE);   // заголовок + данные одним куском

    printf("[+] %s:%hu подключился\n", c->ip, c->port);
    if (data == NULL || out == NULL) goto done;
    if (set_timeout(c->fd, CLIENT_TIMEOUT) < 0) perror("setsockopt");

    // По одному соединению - много запросов подряд (ФТ-9)
    for (;;) {
        ssize_t n = read_line(c->fd, line, sizeof line);
        if (n <= 0) break;                  // закрыли соединение, ошибка или таймаут

        char req[LINE_MAX_LEN];             // копия для журнала: strtok_r портит line
        snprintf(req, sizeof req, "%s", line);

        size_t data_len;
        prepare_piece(line, hdr, sizeof hdr, data, &data_len);
        printf("    %s:%hu %s -> %s", c->ip, c->port, req, hdr);

        // Заголовок и данные отправляем ОДНИМ write. Если отправить их двумя,
        // сработает алгоритм Нейгла: второй пакет ждёт подтверждения первого,
        // а получатель шлёт подтверждение с задержкой ~40 мс (delayed ACK).
        // Итог - 40 мс простоя на каждый кусок, загрузка в десятки раз медленнее.
        size_t hdr_len = strlen(hdr);
        memcpy(out, hdr, hdr_len);
        memcpy(out + hdr_len, data, data_len);
        if (write_all(c->fd, out, hdr_len + data_len) < 0) {
            perror("write");
            break;
        }
    }

done:
    printf("[-] %s:%hu отключился\n", c->ip, c->port);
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
            perror("accept");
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
            fprintf(stderr, "pthread_create: %s\n", strerror(rc));
            close(fd);
            free(c);
            continue;
        }
        pthread_detach(tid);
    }
}

// =====================================================================
//                              КАЧАЮЩИЙ
// =====================================================================
// На каждого раздающего - свой поток и одно соединение (ФТ-12).
// Потоки берут куски из общей очереди: кто быстрее, тот и берёт следующий,
// поэтому быстрый пир сам собой отдаёт больше кусков. Если пир сломался,
// его кусок возвращается в очередь (ФТ-13), а недокачанное добирается
// повторными раундами, не больше MAX_ROUNDS.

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

// Общее состояние загрузки. state и done - только под lock.
struct dl {
    uint64_t size;
    uint64_t npieces;
    const char *name;
    int fd;                     // файл name.part
    char *state;                // state[i] - PIECE_TODO / BUSY / DONE
    uint64_t done;
    pthread_mutex_t lock;
};

struct worker {
    struct dl *d;
    struct peer_addr peer;
    int got;                    // сколько кусков скачано у этого пира (для журнала)
};

// Спрашивает у трекера параметры файла и список раздающих.
// Возврат: число пиров (>0), 0 - файла нет, -1 - ошибка.
static int tracker_get(const char *tip, unsigned short tport, const char *name,
                       uint64_t *size, char hash[HASH_HEX_LEN + 1],
                       struct peer_addr *peers) {
    int fd = tcp_connect(tip, tport, NET_TIMEOUT_SEC);
    if (fd < 0) return -1;

    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "GET %s\n", name);
    if (write_all(fd, line, strlen(line)) < 0) { perror("write"); close(fd); return -1; }

    if (read_line(fd, line, sizeof line) <= 0) {
        fprintf(stderr, "Трекер не ответил\n");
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
    uint64_t n;
    if (!tag || strcmp(tag, "FILE") != 0 || !size_s || !hash_s || !n_s ||
        parse_u64(size_s, size) < 0 || !valid_hash(hash_s) ||
        parse_u64(n_s, &n) < 0 || n == 0 || n > MAX_PEERS) {
        fprintf(stderr, "Неверный ответ трекера\n");
        close(fd);
        return -1;
    }
    snprintf(hash, HASH_HEX_LEN + 1, "%s", hash_s);

    int count = 0;
    for (uint64_t i = 0; i < n; i++) {
        if (read_line(fd, line, sizeof line) <= 0) break;
        char *ip = strtok_r(line, " ", &save);
        char *port_s = strtok_r(NULL, " ", &save);
        struct in_addr tmp;
        unsigned short port;
        if (!ip || !port_s || inet_pton(AF_INET, ip, &tmp) != 1 || parse_port(port_s, &port) < 0) {
            fprintf(stderr, "Пропускаю неверную строку пира\n");
            continue;
        }
        snprintf(peers[count].ip, sizeof peers[count].ip, "%s", ip);
        peers[count].port = port;
        count++;
    }
    close(fd);
    return count > 0 ? count : -1;
}

// Берёт следующий свободный кусок. Возврат: номер или -1, если свободных нет.
static int64_t take_piece(struct dl *d) {
    int64_t idx = -1;
    pthread_mutex_lock(&d->lock);
    for (uint64_t i = 0; i < d->npieces; i++) {
        if (d->state[i] == PIECE_TODO) {
            d->state[i] = PIECE_BUSY;
            idx = (int64_t)i;
            break;
        }
    }
    pthread_mutex_unlock(&d->lock);
    return idx;
}

static void finish_piece(struct dl *d, uint64_t idx, int ok) {
    pthread_mutex_lock(&d->lock);
    if (ok) {
        d->state[idx] = PIECE_DONE;
        d->done++;
    } else {
        d->state[idx] = PIECE_TODO;         // вернуть в очередь - достанется другому пиру
    }
    pthread_mutex_unlock(&d->lock);
}

// Запрашивает у пира один кусок и пишет его в .part. Возврат: 0 - ок, -1 - сбой.
static int fetch_piece(int fd, struct dl *d, uint64_t idx, char *buf) {
    uint64_t off = idx * PIECE_SIZE;
    size_t want = (d->size - off < PIECE_SIZE) ? (size_t)(d->size - off) : PIECE_SIZE;

    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "PIECE %s %" PRIu64 "\n", d->name, idx);
    if (write_all(fd, line, strlen(line)) < 0) return -1;

    if (read_line(fd, line, sizeof line) <= 0) return -1;
    uint64_t len;
    if (strncmp(line, "DATA ", 5) != 0 || parse_u64(line + 5, &len) < 0) {
        fprintf(stderr, "    кусок %" PRIu64 ": ответ \"%s\"\n", idx, line);
        return -1;
    }
    // Длину сверяем с ожидаемой: иначе чужой пир заставит нас прочитать
    // сколько угодно байт или записать кусок не того размера
    if (len != want) {
        fprintf(stderr, "    кусок %" PRIu64 ": длина %" PRIu64 ", ждали %zu\n", idx, len, want);
        return -1;
    }
    if (read_all(fd, buf, want) < 0) return -1;

    // pwrite пишет по смещению и не трогает общую позицию в файле,
    // поэтому разные потоки могут писать в один fd одновременно
    size_t put = 0;
    while (put < want) {
        ssize_t n = pwrite(d->fd, buf + put, want - put, (off_t)(off + put));
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("pwrite");
            return -1;
        }
        put += (size_t)n;
    }
    return 0;
}

// Поток на одного раздающего: берёт куски из очереди, пока они есть.
static void *worker_thread(void *arg) {
    struct worker *w = arg;
    struct dl *d = w->d;

    char *buf = malloc(PIECE_SIZE);
    if (buf == NULL) return NULL;

    int fd = tcp_connect(w->peer.ip, w->peer.port, NET_TIMEOUT_SEC);
    if (fd < 0) {
        fprintf(stderr, "[!] %s:%hu недоступен\n", w->peer.ip, w->peer.port);
        free(buf);
        return NULL;
    }

    for (;;) {
        int64_t idx = take_piece(d);
        if (idx < 0) break;                 // свободных кусков больше нет

        if (fetch_piece(fd, d, (uint64_t)idx, buf) < 0) {
            fprintf(stderr, "[!] %s:%hu сбой на куске %" PRId64 ", кусок вернулся в очередь\n",
                    w->peer.ip, w->peer.port, idx);
            finish_piece(d, (uint64_t)idx, 0);
            break;                          // с этим пиром в этом раунде больше не работаем
        }
        finish_piece(d, (uint64_t)idx, 1);
        w->got++;
        printf("    кусок %" PRId64 " от %s:%hu\n", idx, w->peer.ip, w->peer.port);
    }

    close(fd);
    free(buf);
    return NULL;
}

// Скачивает файл: GET у трекера, куски параллельно у всех пиров, проверка
// хеша, переименование name.part -> name. Возврат: 0 - ок, -1 - ошибка.
static int download(const char *tip, unsigned short tport, const char *name) {
    struct peer_addr peers[MAX_PEERS];
    char hash[HASH_HEX_LEN + 1];
    uint64_t size;

    int npeers = tracker_get(tip, tport, name, &size, hash, peers);
    if (npeers == 0) { fprintf(stderr, "Трекер: файла %s нет (NOFILE)\n", name); return -1; }
    if (npeers < 0) return -1;
    printf("Файл %s: %" PRIu64 " байт, раздающих: %d\n", name, size, npeers);

    // Качаем во временный name.part, а в name переименуем только после
    // проверки хеша (ФТ-14): недокачанный файл не выдаст себя за готовый
    char part[NAME_MAX_LEN + 8];
    snprintf(part, sizeof part, "%s.part", name);

    struct dl d = {0};
    d.size = size;
    d.npieces = (size + PIECE_SIZE - 1) / PIECE_SIZE;   // у пустого файла 0 кусков
    d.name = name;
    pthread_mutex_init(&d.lock, NULL);

    d.fd = open(part, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (d.fd < 0) { perror(part); pthread_mutex_destroy(&d.lock); return -1; }
    // Сразу задаём итоговый размер: куски можно писать в любом порядке
    if (ftruncate(d.fd, (off_t)size) < 0) { perror("ftruncate"); goto fail; }

    d.state = calloc(d.npieces ? d.npieces : 1, 1);       // calloc -> все PIECE_TODO
    if (d.state == NULL) { perror("calloc"); goto fail; }

    struct worker workers[MAX_PEERS];
    for (int round = 1; round <= MAX_ROUNDS && d.done < d.npieces; round++) {
        printf("Раунд %d: осталось %" PRIu64 " из %" PRIu64 " кусков\n",
               round, d.npieces - d.done, d.npieces);

        pthread_t tids[MAX_PEERS];
        int started[MAX_PEERS] = {0};
        for (int i = 0; i < npeers; i++) {
            workers[i] = (struct worker){ .d = &d, .peer = peers[i], .got = 0 };
            int rc = pthread_create(&tids[i], NULL, worker_thread, &workers[i]);
            if (rc != 0) fprintf(stderr, "pthread_create: %s\n", strerror(rc));
            else started[i] = 1;
        }
        // Здесь нужен join, а не detach: ждём окончания раунда
        for (int i = 0; i < npeers; i++) {
            if (!started[i]) continue;
            pthread_join(tids[i], NULL);
            if (workers[i].got > 0)
                printf("  от %s:%hu получено кусков: %d\n", peers[i].ip, peers[i].port, workers[i].got);
        }
        if (d.done < d.npieces && round < MAX_ROUNDS) sleep(1);   // пауза перед следующей попыткой
    }

    if (d.done < d.npieces) {
        fprintf(stderr, "Не удалось скачать %" PRIu64 " кусков за %d раунда\n",
                d.npieces - d.done, MAX_ROUNDS);
        goto fail;
    }
    if (close(d.fd) < 0) { perror("close"); d.fd = -1; goto fail; }
    d.fd = -1;

    // Проверка целостности: хеш всего файла должен совпасть с объявленным
    char got_hash[HASH_HEX_LEN + 1];
    if (sha256_file(part, got_hash) < 0) goto fail;
    if (strcmp(got_hash, hash) != 0) {
        fprintf(stderr, "Хеш не совпал: файл испорчен и удалён\n  ждали %s\n  получили %s\n", hash, got_hash);
        goto fail;
    }
    if (rename(part, name) < 0) { perror("rename"); goto fail; }

    printf("Готово: %s скачан, хеш совпал\n", name);
    free(d.state);
    pthread_mutex_destroy(&d.lock);
    return 0;

fail:
    if (d.fd >= 0) close(d.fd);
    unlink(part);                           // недокачанный или испорченный файл не оставляем
    free(d.state);
    pthread_mutex_destroy(&d.lock);
    return -1;
}

// =====================================================================
//                     Объявление трекеру и main
// =====================================================================

// Сообщает трекеру, что мы раздаём файл. Возврат: 0 - ок, -1 - ошибка.
static int tracker_announce(const char *tip, unsigned short tport, const char *name,
                            uint64_t size, const char *hash, unsigned short my_port) {
    int fd = tcp_connect(tip, tport, NET_TIMEOUT_SEC);
    if (fd < 0) return -1;

    char msg[LINE_MAX_LEN];
    snprintf(msg, sizeof msg, "ANNOUNCE %s %" PRIu64 " %s %hu\n", name, size, hash, my_port);

    char reply[LINE_MAX_LEN];
    int rc = -1;
    if (write_all(fd, msg, strlen(msg)) < 0) perror("write");
    else if (read_line(fd, reply, sizeof reply) <= 0) fprintf(stderr, "Трекер не ответил\n");
    else if (strcmp(reply, "OK") != 0) fprintf(stderr, "Трекер отказал: %s\n", reply);
    else rc = 0;

    close(fd);
    return rc;
}

// Проверяет файл, слушает порт, объявляется трекеру и раздаёт. Возвращается только при ошибке.
static int start_seeding(const char *name, unsigned short my_port,
                         const char *tip, unsigned short tport) {
    struct stat st;
    if (lstat(name, &st) < 0) { perror(name); return 1; }
    if (!S_ISREG(st.st_mode)) { fprintf(stderr, "%s: не обычный файл\n", name); return 1; }

    char hash[HASH_HEX_LEN + 1];
    if (sha256_file(name, hash) < 0) return 1;

    // Сначала слушаем порт, потом объявляемся (ФТ-7): иначе качающий может
    // прийти раньше, чем мы готовы принимать соединения
    int srv = tcp_listen(my_port, BACKLOG);
    if (srv < 0) return 1;

    if (tracker_announce(tip, tport, name, (uint64_t)st.st_size, hash, my_port) < 0) {
        close(srv);
        return 1;
    }
    printf("Раздаю %s (%" PRIu64 " байт, sha256 %s) на порту %hu\n",
           name, (uint64_t)st.st_size, hash, my_port);

    seed_run(srv);                          // не возвращается
    return 0;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Использование:\n"
            "  %s seed <файл> <порт> [ip_трекера] [порт_трекера]\n"
            "  %s get  <файл> <порт> [ip_трекера] [порт_трекера]   (порт 0 - не раздавать после загрузки)\n",
            prog, prog);
    exit(1);
}

int main(int argc, char *argv[]) {
    if (argc < 4 || argc > 6) usage(argv[0]);

    int is_get = (strcmp(argv[1], "get") == 0);
    if (!is_get && strcmp(argv[1], "seed") != 0) usage(argv[0]);

    const char *name = argv[2];
    unsigned short my_port = 0, tport = DEFAULT_TRACKER_PORT;
    const char *tip = (argc >= 5) ? argv[4] : DEFAULT_TRACKER_IP;

    // Порт 0 допустим только для get: "скачать и не раздавать"
    if (!(is_get && strcmp(argv[3], "0") == 0) && parse_port(argv[3], &my_port) < 0) usage(argv[0]);
    if (argc == 6 && parse_port(argv[5], &tport) < 0) usage(argv[0]);

    if (!valid_name(name)) {
        fprintf(stderr, "Недопустимое имя файла: %s (буквы, цифры, . _ -, без / и ведущей точки)\n", name);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);               // запись в закрытый сокет -> EPIPE, а не смерть процесса
    setvbuf(stdout, NULL, _IOLBF, 0);       // построчный вывод, даже если stdout перенаправлен в файл

    if (is_get) {
        if (download(tip, tport, name) < 0) return 1;
        if (my_port == 0) return 0;         // только скачать
        // После загрузки сами становимся раздающим (ФТ-15)
    }
    return start_seeding(name, my_port, tip, tport);
}
