// Трекер: хранит таблицу "файл -> кто его раздаёт". Сами файлы не хранит.
// Многопоточный: один поток на клиента (как server.c с занятий).
// Сборка: make
// Запуск: ./tracker [-p порт] [-l журнал]   (по умолчанию 9000 и tracker.log)
//
// Протокол (одна команда - одна строка, конец строки '\n'):
//   ANNOUNCE <имя> <размер> <хеш> <порт> [<кусок> [<хеш_метафайла>]] -> OK | ERR <причина>
//   GET <имя>  -> FILE <размер> <хеш> <N> <кусок> <хеш_метафайла или ->, затем N строк "ip порт" | NOFILE
//   LIST                                  -> FILES <N>, затем N строк "имя размер число_раздающих"
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "common.h"

#define DEFAULT_PORT 9000
#define BACKLOG 16
#define MAX_FILES 64            // ограничение таблицы (ФТ-5)
#define MAX_PEERS 32            // раздающих на один файл
#define CLIENT_TIMEOUT 30       // сек. без команд - отключаем клиента
#define LOG_FILE "tracker.log"
#define REPLY_MAX 16384        // хватает на LIST при полной таблице

struct peer_addr {
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
};

struct file_entry {
    int used;
    char name[NAME_MAX_LEN + 1];
    uint64_t size;
    uint64_t piece;             // размер куска (М1.1) - от первого объявившего
    char meta_hash[HASH_HEX_LEN + 1];   // хеш метафайла (М2.1), "-" - нет
    char hash[HASH_HEX_LEN + 1];
    struct peer_addr peers[MAX_PEERS];
    int npeers;
};

// Общая таблица. Все обращения - только под table_lock (ФТ-4).
static struct file_entry table[MAX_FILES];
static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;

struct client {
    int fd;
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
};

// Ищет файл по имени. Вызывать под table_lock.
static struct file_entry *find_file(const char *name) {
    for (int i = 0; i < MAX_FILES; i++) {
        if (table[i].used && strcmp(table[i].name, name) == 0) return &table[i];
    }
    return NULL;
}

// Добавляет запись "пир ip:port раздаёт файл". Возврат: строка ответа.
static const char *table_announce(const char *name, uint64_t size, const char *hash,
                                  uint64_t piece, const char *meta_hash,
                                  const char *ip, unsigned short port) {
    const char *reply = "OK\n";
    pthread_mutex_lock(&table_lock);

    struct file_entry *f = find_file(name);
    if (f == NULL) {
        // Новый файл - ищем свободную строку таблицы
        for (int i = 0; i < MAX_FILES; i++) {
            if (!table[i].used) { f = &table[i]; break; }
        }
        if (f == NULL) { reply = "ERR full\n"; goto out; }
        memset(f, 0, sizeof *f);
        f->used = 1;
        snprintf(f->name, sizeof f->name, "%s", name);
        f->size = size;
        // Размер куска запоминаем от первого объявившего. Другие раздающие
        // могут объявить другой -s - это не конфликт: качающий всё равно
        // просит куски того размера, что выдал трекер, а раздающий умеет
        // отдавать куски любого размера
        f->piece = piece;
        // Хеш метафайла - тоже от первого: по нему качающий проверит
        // метафайл, полученный от любого раздающего (М2.1)
        snprintf(f->meta_hash, sizeof f->meta_hash, "%s", meta_hash);
        snprintf(f->hash, sizeof f->hash, "%s", hash);
    } else if (f->size != size || strcmp(f->hash, hash) != 0) {
        // То же имя, но другой файл (ФТ-6)
        reply = "ERR conflict\n";
        goto out;
    }

    // Повторное объявление того же пира не создаёт дубликат (ФТ-2)
    for (int i = 0; i < f->npeers; i++) {
        if (strcmp(f->peers[i].ip, ip) == 0 && f->peers[i].port == port) goto out;
    }
    if (f->npeers == MAX_PEERS) { reply = "ERR full\n"; goto out; }
    snprintf(f->peers[f->npeers].ip, sizeof f->peers[0].ip, "%s", ip);
    f->peers[f->npeers].port = port;
    f->npeers++;

out:
    pthread_mutex_unlock(&table_lock);
    return reply;
}

// Готовит ответ на GET в buf. Под замком только копируем данные в буфер,
// а отправляем уже после unlock: медленный клиент не должен держать мьютекс.
static void table_get(const char *name, char *buf, size_t max) {
    pthread_mutex_lock(&table_lock);
    struct file_entry *f = find_file(name);
    if (f == NULL) {
        snprintf(buf, max, "NOFILE\n");
    } else {
        size_t len = (size_t)snprintf(buf, max, "FILE %" PRIu64 " %s %d %" PRIu64 " %s\n",
                                      f->size, f->hash, f->npeers, f->piece, f->meta_hash);
        for (int i = 0; i < f->npeers && len < max; i++) {
            len += (size_t)snprintf(buf + len, max - len, "%s %hu\n",
                                    f->peers[i].ip, f->peers[i].port);
        }
    }
    pthread_mutex_unlock(&table_lock);
}

// М1.3: список всех файлов с числом раздающих.
static void table_list(char *buf, size_t max) {
    pthread_mutex_lock(&table_lock);
    int n = 0;
    for (int i = 0; i < MAX_FILES; i++) if (table[i].used) n++;

    size_t len = (size_t)snprintf(buf, max, "FILES %d\n", n);
    for (int i = 0; i < MAX_FILES && len < max; i++) {
        if (!table[i].used) continue;
        len += (size_t)snprintf(buf + len, max - len, "%s %" PRIu64 " %d\n",
                                table[i].name, table[i].size, table[i].npeers);
    }
    pthread_mutex_unlock(&table_lock);
}

// Разбирает одну команду и пишет ответ в reply.
static void handle_command(struct client *c, char *line, char *reply, size_t max) {
    // strtok_r, а не strtok: strtok хранит состояние в глобальной переменной,
    // а у нас много потоков
    char *save;
    char *cmd = strtok_r(line, " ", &save);
    if (cmd == NULL) { snprintf(reply, max, "ERR empty\n"); return; }

    if (strcmp(cmd, "ANNOUNCE") == 0) {
        char *name = strtok_r(NULL, " ", &save);
        char *size_s = strtok_r(NULL, " ", &save);
        char *hash = strtok_r(NULL, " ", &save);
        char *port_s = strtok_r(NULL, " ", &save);
        char *piece_s = strtok_r(NULL, " ", &save);     // М1.1, необязательный
        char *meta_s = piece_s ? strtok_r(NULL, " ", &save) : NULL;   // М2.1, необязательный
        uint64_t size, piece = PIECE_SIZE_DEFAULT;
        unsigned short port;
        if (!name || !size_s || !hash || !port_s || strtok_r(NULL, " ", &save)) {
            snprintf(reply, max, "ERR syntax\n");
        } else if (!valid_name(name)) {
            snprintf(reply, max, "ERR name\n");
        } else if (parse_u64(size_s, &size) < 0) {
            snprintf(reply, max, "ERR size\n");
        } else if (!valid_hash(hash)) {
            snprintf(reply, max, "ERR hash\n");
        } else if (parse_port(port_s, &port) < 0) {
            snprintf(reply, max, "ERR port\n");
        } else if (piece_s && (parse_u64(piece_s, &piece) < 0 || !valid_piece_size(piece))) {
            snprintf(reply, max, "ERR piece\n");
        } else if (meta_s && !valid_hash(meta_s)) {
            snprintf(reply, max, "ERR meta\n");
        } else {
            // IP берём из соединения, а не из сообщения: так пир не может
            // объявить чужой адрес
            snprintf(reply, max, "%s", table_announce(name, size, hash, piece, meta_s ? meta_s : "-", c->ip, port));
            log_info("[A] %s:%hu раздаёт %s -> %s", c->ip, port, name, reply);
        }
    } else if (strcmp(cmd, "GET") == 0) {
        char *name = strtok_r(NULL, " ", &save);
        if (!name || strtok_r(NULL, " ", &save)) snprintf(reply, max, "ERR syntax\n");
        else if (!valid_name(name)) snprintf(reply, max, "ERR name\n");
        else table_get(name, reply, max);
    } else if (strcmp(cmd, "LIST") == 0) {
        table_list(reply, max);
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

    // По одному соединению можно прислать много команд подряд
    for (;;) {
        ssize_t n = read_line(c->fd, line, sizeof line);
        if (n == 0) break;                  // клиент закрыл соединение
        if (n < 0) {
            static const char msg[] = "ERR line\n";   // ошибка, таймаут или слишком длинная строка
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
    fprintf(stderr, "Использование: %s [-p порт] [-l журнал]\n"
                    "  -p <порт>   порт трекера (по умолчанию %d)\n"
                    "  -l <файл>   файл журнала (по умолчанию %s)\n",
            prog, DEFAULT_PORT, LOG_FILE);
    exit(1);
}

int main(int argc, char *argv[]) {
    unsigned short port = DEFAULT_PORT;
    const char *log_path = LOG_FILE;

    // Опции (М1.1)
    int opt;
    while ((opt = getopt(argc, argv, "p:l:")) != -1) {
        switch (opt) {
        case 'p': if (parse_port(optarg, &port) < 0) usage(argv[0]); break;
        case 'l': log_path = optarg; break;
        default:  usage(argv[0]);
        }
    }
    if (optind != argc) usage(argv[0]);

    signal(SIGPIPE, SIG_IGN);               // запись в закрытый сокет -> EPIPE, а не смерть процесса

    // Журнал (М1.5): в терминал и в файл (по умолчанию tracker.log)
    char tag[32];
    snprintf(tag, sizeof tag, "tracker:%hu", port);
    if (log_init(log_path, tag) < 0) return 1;

    int srv = tcp_listen(port, BACKLOG);
    if (srv < 0) return 1;
    log_info("Трекер слушает порт %hu", port);

    for (;;) {
        struct sockaddr_in peer;
        socklen_t plen = sizeof peer;
        int fd = accept(srv, (struct sockaddr *)&peer, &plen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            log_error("accept: %m");
            continue;
        }

        // Каждому потоку - своя структура в куче (не указатель на стек main!)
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
        pthread_detach(tid);                // join не нужен, ресурсы освободятся сами
    }
}
