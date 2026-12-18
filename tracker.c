#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "common.h"

#define DEFAULT_PORT 9000
#define BACKLOG 16
#define MAX_FILES 64 // ограничение таблицы (ФТ-5)
#define MAX_PEERS 32 // раздающих на один файл
#define CLIENT_TIMEOUT 30 // сек. без команд - отключаем клиента
#define LOG_FILE "tracker.log"
#define REPLY_MAX 16384 // хватает на LIST при полной таблице
#define DEFAULT_TTL 60 // М2.2: сек. без ANNOUNCE - пир считается пропавшим

static int ttl = DEFAULT_TTL; // задаётся -e до запуска потоков

struct peer_addr {
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
    time_t last_seen; // М2.2: когда пир последний раз объявлялся
};

struct file_entry {
    int used;
    char name[NAME_MAX_LEN + 1];
    unsigned long size;
    unsigned long piece; // размер куска (М1.1) - от первого объявившего
    char meta_hash[HASH_HEX_LEN + 1]; // хеш метафайла (М2.1), "-" - нет
    char hash[HASH_HEX_LEN + 1];
    struct peer_addr peers[MAX_PEERS];
    int npeers;
};

static struct file_entry table[MAX_FILES]; // только под table_lock (ФТ-4)
static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;

struct client {
    int fd;
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
};

static time_t now_sec(void) { // монотонное время: не прыгает при смене часов
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec;
}

// удаляет пира i (на его место - последний); файл без пиров удаляется
static void remove_peer(struct file_entry *f, int i) {
    f->peers[i] = f->peers[f->npeers - 1];
    f->npeers--;
    if (f->npeers == 0) f->used = 0;
}

// М2.2: удаляет пиров без ANNOUNCE дольше TTL; зовётся в начале каждой операции
static void expire_peers(void) {
    time_t now = now_sec();
    for (int k = 0; k < MAX_FILES; k++) {
        struct file_entry *f = &table[k];
        if (!f->used) continue;
        for (int i = f->npeers - 1; i >= 0; i--) { // с конца: remove_peer переставляет последнего
            if (now - f->peers[i].last_seen > ttl) {
                log_info("[E] %s:%hu не объявлялся %ld с - удалён из раздающих %s",
                         f->peers[i].ip, f->peers[i].port,
                         (long)(now - f->peers[i].last_seen), f->name);
                remove_peer(f, i);
                if (!f->used) break;
            }
        }
    }
}

static struct file_entry *find_file(const char *name) { // под table_lock
    for (int i = 0; i < MAX_FILES; i++) {
        if (table[i].used && strcmp(table[i].name, name) == 0) return &table[i];
    }
    return NULL;
}

// добавляет "пир ip:port раздаёт файл"; возврат - строка ответа
static const char *table_announce(const char *name, unsigned long size, const char *hash,
                                  unsigned long piece, const char *meta_hash,
                                  const char *ip, unsigned short port) {
    const char *reply = "OK\n";
    pthread_mutex_lock(&table_lock);
    expire_peers();

    struct file_entry *f = find_file(name);
    if (f == NULL) {
        for (int i = 0; i < MAX_FILES; i++) { // новый файл - свободная строка таблицы
            if (!table[i].used) { f = &table[i]; break; }
        }
        if (f == NULL) { reply = "ERR full\n"; goto out; }
        memset(f, 0, sizeof *f);
        f->used = 1;
        snprintf(f->name, sizeof f->name, "%s", name);
        f->size = size;
        f->piece = piece; // размер куска - от первого объявившего (М1.1)
        snprintf(f->meta_hash, sizeof f->meta_hash, "%s", meta_hash); // хеш метафайла - тоже от первого (М2.1)
        snprintf(f->hash, sizeof f->hash, "%s", hash);
    } else if (f->size != size || strcmp(f->hash, hash) != 0) {
        reply = "ERR conflict\n"; // то же имя, другой файл (ФТ-6)
        goto out;
    }

    for (int i = 0; i < f->npeers; i++) { // повтор не дублирует, а продлевает запись (ФТ-2, М2.2)
        if (strcmp(f->peers[i].ip, ip) == 0 && f->peers[i].port == port) {
            f->peers[i].last_seen = now_sec();
            goto out;
        }
    }
    if (f->npeers == MAX_PEERS) { reply = "ERR full\n"; goto out; }
    snprintf(f->peers[f->npeers].ip, sizeof f->peers[0].ip, "%s", ip);
    f->peers[f->npeers].port = port;
    f->peers[f->npeers].last_seen = now_sec();
    f->npeers++;

out:
    pthread_mutex_unlock(&table_lock);
    return reply;
}

// ответ на GET; отправка после unlock - медленный клиент не держит мьютекс
static void table_get(const char *name, char *buf, size_t max) {
    pthread_mutex_lock(&table_lock);
    expire_peers();
    struct file_entry *f = find_file(name);
    if (f == NULL) {
        snprintf(buf, max, "NOFILE\n");
    } else {
        size_t len = (size_t)snprintf(buf, max, "FILE %lu %s %d %lu %s\n",
                                      f->size, f->hash, f->npeers, f->piece, f->meta_hash);
        for (int i = 0; i < f->npeers && len < max; i++) {
            len += (size_t)snprintf(buf + len, max - len, "%s %hu\n",
                                    f->peers[i].ip, f->peers[i].port);
        }
    }
    pthread_mutex_unlock(&table_lock);
}

static void table_list(char *buf, size_t max) { // М1.3
    pthread_mutex_lock(&table_lock);
    expire_peers();
    int n = 0;
    for (int i = 0; i < MAX_FILES; i++) if (table[i].used) n++;

    size_t len = (size_t)snprintf(buf, max, "FILES %d\n", n);
    for (int i = 0; i < MAX_FILES && len < max; i++) {
        if (!table[i].used) continue;
        len += (size_t)snprintf(buf + len, max - len, "%s %lu %d\n",
                                table[i].name, table[i].size, table[i].npeers);
    }
    pthread_mutex_unlock(&table_lock);
}

static const char *table_unregister(const char *name, const char *ip, unsigned short port) { // М2.2
    const char *reply = "ERR nopeer\n";
    pthread_mutex_lock(&table_lock);
    expire_peers();
    struct file_entry *f = find_file(name);
    for (int i = 0; f && i < f->npeers; i++) {
        if (strcmp(f->peers[i].ip, ip) == 0 && f->peers[i].port == port) {
            remove_peer(f, i);
            reply = "OK\n";
            break;
        }
    }
    pthread_mutex_unlock(&table_lock);
    return reply;
}

static void handle_command(struct client *c, char *line, char *reply, size_t max) {
    char *save; // strtok_r: у strtok общее состояние, а у нас потоки
    char *cmd = strtok_r(line, " ", &save);
    if (cmd == NULL) { snprintf(reply, max, "ERR empty\n"); return; }

    if (strcmp(cmd, "ANNOUNCE") == 0) {
        char *name = strtok_r(NULL, " ", &save);
        char *size_s = strtok_r(NULL, " ", &save);
        char *hash = strtok_r(NULL, " ", &save);
        char *port_s = strtok_r(NULL, " ", &save);
        char *piece_s = strtok_r(NULL, " ", &save); // М1.1, необязательный
        char *meta_s = piece_s ? strtok_r(NULL, " ", &save) : NULL; // М2.1, необязательный
        unsigned long size, piece = PIECE_SIZE_DEFAULT;
        unsigned short port;
        if (!name || !size_s || !hash || !port_s || strtok_r(NULL, " ", &save)) {
            snprintf(reply, max, "ERR syntax\n");
        } else if (!valid_name(name)) {
            snprintf(reply, max, "ERR name\n");
        } else if (parse_num(size_s, &size) < 0) {
            snprintf(reply, max, "ERR size\n");
        } else if (!valid_hash(hash)) {
            snprintf(reply, max, "ERR hash\n");
        } else if (parse_port(port_s, &port) < 0) {
            snprintf(reply, max, "ERR port\n");
        } else if (piece_s && (parse_num(piece_s, &piece) < 0 || !valid_piece_size(piece))) {
            snprintf(reply, max, "ERR piece\n");
        } else if (meta_s && !valid_hash(meta_s)) {
            snprintf(reply, max, "ERR meta\n");
        } else {
            snprintf(reply, max, "%s", table_announce(name, size, hash, piece, meta_s ? meta_s : "-", c->ip, port)); // IP из соединения: чужой адрес не объявить
            log_info("[A] %s:%hu раздаёт %s -> %s", c->ip, port, name, reply);
        }
    } else if (strcmp(cmd, "GET") == 0) {
        char *name = strtok_r(NULL, " ", &save);
        if (!name || strtok_r(NULL, " ", &save)) snprintf(reply, max, "ERR syntax\n");
        else if (!valid_name(name)) snprintf(reply, max, "ERR name\n");
        else table_get(name, reply, max);
    } else if (strcmp(cmd, "LIST") == 0) {
        table_list(reply, max);
    } else if (strcmp(cmd, "UNREGISTER") == 0) {
        char *name = strtok_r(NULL, " ", &save);
        char *port_s = strtok_r(NULL, " ", &save);
        unsigned short port;
        if (!name || !port_s || strtok_r(NULL, " ", &save)) snprintf(reply, max, "ERR syntax\n");
        else if (!valid_name(name)) snprintf(reply, max, "ERR name\n");
        else if (parse_port(port_s, &port) < 0) snprintf(reply, max, "ERR port\n");
        else {
            snprintf(reply, max, "%s", table_unregister(name, c->ip, port)); // снять можно только себя
            log_info("[U] %s:%hu больше не раздаёт %s -> %s", c->ip, port, name, reply);
        }
    } else {
        snprintf(reply, max, "ERR unknown\n");
    }
}

static void *client_thread(void *arg) {
    struct client *c = arg;
    char line[LINE_MAX_LEN];
    char reply[REPLY_MAX];

    log_info("[+] %s:%hu подключился", c->ip, c->port);
    if (set_timeout(c->fd, CLIENT_TIMEOUT) < 0) log_error("setsockopt: %m");

    for (;;) { // много команд по одному соединению
        ssize_t n = read_line(c->fd, line, sizeof line);
        if (n == 0) break; // клиент закрыл соединение
        if (n < 0) {
            static const char msg[] = "ERR line\n"; // ошибка, таймаут или слишком длинная строка
            write_all(c->fd, msg, sizeof msg - 1);
            break;
        }
        handle_command(c, line, reply, sizeof reply);
        if (write_all(c->fd, reply, strlen(reply)) < 0) {
            log_error("write: %m");
            break;
        }
    }

    log_info("[-] %s:%hu отключился", c->ip, c->port);
    close(c->fd);
    free(c);
    return NULL;
}

static void usage(const char *prog) {
    fprintf(stderr, "Использование: %s [-p порт] [-l журнал] [-e сек]\n"
                    "  -p <порт>   порт трекера (по умолчанию %d)\n"
                    "  -l <файл>   файл журнала (по умолчанию %s)\n"
                    "  -e <сек>    через сколько секунд без ANNOUNCE пир удаляется (по умолчанию %d)\n",
            prog, DEFAULT_PORT, LOG_FILE, DEFAULT_TTL);
    exit(1);
}

int main(int argc, char *argv[]) {
    unsigned short port = DEFAULT_PORT;
    const char *log_path = LOG_FILE;

    int opt; // М1.1
    while ((opt = getopt(argc, argv, "p:l:e:")) != -1) {
        unsigned long v;
        switch (opt) {
        case 'p': if (parse_port(optarg, &port) < 0) usage(argv[0]); break;
        case 'l': log_path = optarg; break;
        case 'e':
            if (parse_num(optarg, &v) < 0 || v < 1 || v > 86400) usage(argv[0]);
            ttl = (int)v;
            break;
        default:  usage(argv[0]);
        }
    }
    if (optind != argc) usage(argv[0]);

    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) { perror("signal"); return 1; } // запись в закрытый сокет -> EPIPE, а не смерть процесса

    char tag[32]; // М1.5
    snprintf(tag, sizeof tag, "tracker:%hu", port);
    if (log_init(log_path, tag) < 0) return 1;

    int srv = tcp_listen(port, BACKLOG);
    if (srv < 0) return 1;
    log_info("Трекер слушает порт %hu, TTL записей %d с", port, ttl);

    for (;;) {
        struct sockaddr_in peer;
        socklen_t plen = sizeof peer;
        int fd = accept(srv, (struct sockaddr *)&peer, &plen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            log_error("accept: %m");
            continue;
        }

        struct client *c = malloc(sizeof *c); // своя структура в куче, не на стеке main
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
        pthread_detach(tid); // join не нужен, ресурсы освободятся сами
    }
}