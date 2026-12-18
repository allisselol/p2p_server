#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "common.h"

#define BACKLOG 128 // очередь accept: М3.3 - сотни соединений сразу
#define MAX_EVENTS 64
#define RECHOKE_SEC 2 // М3.4: пересмотр choke
#define OPTIMISTIC_EVERY 3 // М3.4: оптимистичный unchoke меняется раз в столько пересмотров
#define CHOKE_WAIT_MS 300 // М3.4: качающий после ERR choked ждёт и пробует снова
#define CLIENT_TIMEOUT 30 // сек. без запросов - раздающий отключает клиента
#define LOG_FILE "peer.log"
#define DEFAULT_TRACKER_IP "127.0.0.1"
#define DEFAULT_TRACKER_PORT 9000
#define DEFAULT_REANNOUNCE 20 // М2.2: раз в сколько секунд повторять ANNOUNCE

// общее для раздающего и качающего 

#define MAX_PEERS 32
#define MAX_ROUNDS 3

#define PIECE_TODO  0 // ещё не взят
#define PIECE_BUSY  1 // качается сейчас
#define PIECE_DONE  2 // скачан и записан

struct peer_addr {
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
};

struct dl { // state, done, bytes_done - под lock
    unsigned long size;
    unsigned long piece; // размер куска - тот, что сообщил трекер (М1.1)
    unsigned long npieces;
    const char *name;
    int fd; // файл name.part
    int map_fd; // М2.3: карта готовых кусков name.part.map
    long map_hdr; // М2.3: длина первой строки карты
    const char *meta; // М2.1: метафайл с хешами кусков (NULL - нет)
    long meta_hdr; // М2.1: длина первой строки метафайла
    char *state; // state[i] - PIECE_TODO / BUSY / DONE
    unsigned long done;
    unsigned long bytes_done; // М1.2: сколько байт уже скачано
    unsigned long bytes_start; // М2.3: сколько было скачано до этого запуска
    double t_start; // М1.2: время начала загрузки, сек
    unsigned *avail; // avail[i] - у скольких пиров есть кусок i
    unsigned int *order; // номера кусков от редких к частым (на текущий раунд)
    unsigned long returned; // сколько раз куски возвращали в очередь
    int ready; // М3.5: сколько задач подключения раунда закончились
    int running; // М3.5: сколько пиров раунда ещё качают
    double prev_t; // М1.2: для скорости за последний интервал
    unsigned long prev_b;
    pthread_cond_t cond;
    pthread_mutex_t lock;
};

struct worker {
    struct dl *d;
    struct peer_addr peer;
    int got; // сколько кусков скачано у этого пира (для журнала)
    char *skip; // М2.1: куски, которые этот пир прислал испорченными
    char *have; // М3.1: какие куски есть у пира ('0'/'1', из BITFIELD)
    int active; // М3.1: подключились и получили BITFIELD
    unsigned long cursor; // М3.1: где мы в d->order
    unsigned long seen_returned; // М3.1: если куски возвращали - начать order сначала
    int choked; // М3.4: пир сейчас не отдаёт нам куски
    int fd; // М3.5: соединение с пиром живёт между задачами пула
    char *buf;
    void (*task)(struct worker *); // М3.5: что сделать, когда дойдёт очередь
    struct worker *qnext; // М3.5: следующий в очереди пула
};

// М3.4: сколько мы получили от каждого пира (по его адресу раздачи) - для tit-for-tat:
// раздающий открывает места тем, кто отдаёт ему самому
#define MAX_GIVERS 64
static struct giver { char ip[INET_ADDRSTRLEN]; unsigned short port; unsigned long bytes; } givers[MAX_GIVERS];
static int ngivers;
static pthread_mutex_t givers_lock = PTHREAD_MUTEX_INITIALIZER;
static unsigned short my_listen_port; // свой порт раздачи - качающий сообщает его командой PEER

static void giver_add(const char *ip, unsigned short port, unsigned long n) {
    pthread_mutex_lock(&givers_lock);
    int i;
    for (i = 0; i < ngivers; i++)
        if (givers[i].port == port && strcmp(givers[i].ip, ip) == 0) break;
    if (i == ngivers && ngivers < MAX_GIVERS) {
        snprintf(givers[i].ip, sizeof givers[i].ip, "%s", ip);
        givers[i].port = port;
        givers[i].bytes = 0;
        ngivers++;
    }
    if (i < ngivers) givers[i].bytes += n;
    pthread_mutex_unlock(&givers_lock);
}

static unsigned long giver_bytes(const char *ip, unsigned short port) {
    unsigned long n = 0;
    pthread_mutex_lock(&givers_lock);
    for (int i = 0; i < ngivers; i++)
        if (givers[i].port == port && strcmp(givers[i].ip, ip) == 0) n = givers[i].bytes;
    pthread_mutex_unlock(&givers_lock);
    return n;
}

// РАЗДАЮЩИЙ 


// раздаваемые файлы (М2.5); заполняется до запуска потоков, потом только читается
#define MAX_SEED_FILES 64 // столько же, сколько строк в таблице трекера
struct seed_file {
    char name[NAME_MAX_LEN + 1];
    unsigned long piece;
    char *meta;
    size_t meta_len;
    unsigned long size; // для ANNOUNCE
    char hash[HASH_HEX_LEN + 1];
    char meta_hash[HASH_HEX_LEN + 1];
};
static struct seed_file seed_files[MAX_SEED_FILES];
static int nseed_files;

// М3.2: пока файл качается, отдаём готовые куски из .part; seed_lock - для seed_dl и rename
static struct dl *seed_dl;
static char seed_part[NAME_MAX_LEN + 8];
static pthread_mutex_t seed_lock = PTHREAD_MUTEX_INITIALIZER;

static int pread_all(int fd, void *buf, size_t len, unsigned long off) { // ровно len байт по смещению off
    char *p = buf;
    while (len > 0) {
        ssize_t n = pread(fd, p, len, (off_t)off);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        p += n;
        off += (unsigned long)n;
        len -= (size_t)n;
    }
    return 0;
}

// META <имя> <кусок> (М2.1): готовый метафайл или строим на лету
static void prepare_meta(char *line, char *hdr, size_t hdr_max,
                         char **data, size_t *data_len, int *must_free) {
    *data = NULL;
    *data_len = 0;
    *must_free = 0;

    char *save;
    strtok_r(line, " ", &save); // "META"
    char *name = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    unsigned long piece;
    if (!name || !piece_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }
    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; }
    if (parse_num(piece_s, &piece) < 0 || !valid_piece_size(piece)) { snprintf(hdr, hdr_max, "ERR piece\n"); return; }

    struct seed_file *sf = NULL;
    for (int i = 0; i < nseed_files; i++)
        if (strcmp(seed_files[i].name, name) == 0 && seed_files[i].piece == piece) sf = &seed_files[i];
    if (sf && sf->meta) {
        *data = sf->meta;
        *data_len = sf->meta_len;
    } else {
        struct stat st; // только обычный файл, не ссылка
        char file_hash[HASH_HEX_LEN + 1];
        if (lstat(name, &st) < 0 || !S_ISREG(st.st_mode)) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }
        if (build_meta(name, piece, data, data_len, file_hash) < 0) { snprintf(hdr, hdr_max, "ERR meta\n"); return; }
        *must_free = 1;
    }
    snprintf(hdr, hdr_max, "DATA %zu\n", *data_len);
}

// BITFIELD <имя> <кусок> (М3.1): строка 0/1, по символу на кусок
static void prepare_bitfield(char *line, char *hdr, size_t hdr_max,
                             char **data, size_t *data_len, int *must_free) {
    *data = NULL;
    *data_len = 0;
    *must_free = 0;

    char *save;
    strtok_r(line, " ", &save); // "BITFIELD"
    char *name = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    unsigned long piece;
    if (!name || !piece_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }
    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; }
    if (parse_num(piece_s, &piece) < 0 || !valid_piece_size(piece)) { snprintf(hdr, hdr_max, "ERR piece\n"); return; }

    char *bits = NULL;
    unsigned long n = 0;
    pthread_mutex_lock(&seed_lock);
    if (seed_dl && strcmp(name, seed_dl->name) == 0) {
        if (piece != seed_dl->piece) {
            pthread_mutex_unlock(&seed_lock);
            snprintf(hdr, hdr_max, "ERR piece\n");
            return;
        }
        n = seed_dl->npieces;
        bits = malloc(n ? n : 1);
        if (bits) {
            pthread_mutex_lock(&seed_dl->lock);
            for (unsigned long i = 0; i < n; i++) bits[i] = (seed_dl->state[i] == PIECE_DONE) ? '1' : '0';
            pthread_mutex_unlock(&seed_dl->lock);
        }
        pthread_mutex_unlock(&seed_lock);
    } else {
        pthread_mutex_unlock(&seed_lock);
        struct stat st;
        if (lstat(name, &st) < 0 || !S_ISREG(st.st_mode)) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }
        n = ((unsigned long)st.st_size + piece - 1) / piece;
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

// PIECE <имя> <номер> [<кусок>]: размер куска задаёт качающий (М1.1)
static void prepare_piece(char *line, char *hdr, size_t hdr_max,
                          char *data, size_t *data_len) {
    *data_len = 0;

    char *save;
    char *cmd = strtok_r(line, " ", &save);
    char *name = strtok_r(NULL, " ", &save);
    char *idx_s = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save);
    unsigned long idx, piece = PIECE_SIZE_DEFAULT;

    if (!cmd || strcmp(cmd, "PIECE") != 0) { snprintf(hdr, hdr_max, "ERR unknown\n"); return; }
    if (!name || !idx_s || strtok_r(NULL, " ", &save)) { snprintf(hdr, hdr_max, "ERR syntax\n"); return; }
    if (piece_s && (parse_num(piece_s, &piece) < 0 || !valid_piece_size(piece))) {
        snprintf(hdr, hdr_max, "ERR piece\n");
        return;
    }

    if (!valid_name(name)) { snprintf(hdr, hdr_max, "ERR name\n"); return; } // PIECE может прислать не только честный пир
    if (parse_num(idx_s, &idx) < 0) { snprintf(hdr, hdr_max, "ERR index\n"); return; }

    const char *path = name; // М3.2: идёт загрузка - только готовые куски из .part
    pthread_mutex_lock(&seed_lock);
    if (seed_dl && strcmp(name, seed_dl->name) == 0) {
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
    int fd = open(path, O_RDONLY | O_NOFOLLOW); // O_NOFOLLOW: не идём по ссылке
    pthread_mutex_unlock(&seed_lock);
    if (fd < 0) { snprintf(hdr, hdr_max, "ERR nofile\n"); return; }

    struct stat st;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode)) { // только обычные файлы (ФТ-10)
        snprintf(hdr, hdr_max, "ERR nofile\n");
        close(fd);
        return;
    }

    unsigned long size = (unsigned long)st.st_size;
    unsigned long npieces = (size + piece - 1) / piece; // у пустого файла 0 кусков
    if (idx >= npieces) {
        snprintf(hdr, hdr_max, "ERR range\n");
        close(fd);
        return;
    }

    unsigned long off = idx * piece; // переполнения нет: idx < npieces
    size_t want = (size - off < piece) ? (size_t)(size - off) : (size_t)piece;

    size_t got = 0; // pread может вернуть меньше
    while (got < want) {
        ssize_t n = pread(fd, data + got, want - got, (off_t)(off + got));
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) break; // файл укоротили прямо во время чтения
        got += (size_t)n;
    }
    close(fd);

    if (got != want) { snprintf(hdr, hdr_max, "ERR read\n"); return; }
    *data_len = got;
    snprintf(hdr, hdr_max, "DATA %zu\n", got);
}

// М3.3: одно соединение раздающего (как struct conn в server_epoll.c)
// М3.3: автомат состояний соединения. Переходы - только через conn_set_state:
//   CS_READ -(запрос разобран, ответ не ушёл целиком)-> CS_WRITE -(ушёл)-> CS_READ
//   CS_READ/CS_WRITE -(кончились токены, М2.4)-> CS_WAIT_TOKENS -(токены есть)-> дописываем ответ
// closing - после отправки ответа закрыть (ERR busy, ERR line)
enum conn_state { CS_READ, CS_WRITE, CS_WAIT_TOKENS };

struct conn {
    int fd;
    char ip[INET_ADDRSTRLEN];
    unsigned short port;
    char in[LINE_MAX_LEN]; // принятые, ещё не разобранные байты
    size_t in_len;
    char *out; // неотправленный ответ: заголовок + данные
    size_t out_len, out_off;
    int closing; // отправить out и закрыть
    int busy; // М1.4: сверх лимита - на первый запрос ответим ERR busy
    time_t last; // последняя активность - для таймаута
    enum conn_state state; // М3.3
    int choked; // М3.4: на PIECE отвечаем ERR choked
    int interested; // М3.4: просил куски за этот интервал
    int pick; // М3.4: временная отметка в rechoke
    unsigned long sent; // М3.4: отдано байт за этот интервал
    unsigned short peer_port; // М3.4: порт раздачи клиента из PEER (0 - не представился)
    unsigned long given, given_mark; // М3.4: получено нами от него за интервал / всего на начало интервала
    struct conn *prev, *next; // список всех соединений
};

static int epfd;
static struct conn *conns; // голова списка
static int max_clients; // М1.4: -u, 0 - без ограничения
static int nclients; // обслуживаемые соединения (без busy); поток раздачи один - мьютекс не нужен
static char *piece_buf; // буфер куска: поток раздачи один, поэтому общий

static double now_sec(void);

// М2.4: token bucket на отдачу. Токены (байты) копятся со скоростью up_rate,
// но не больше чем на 0.1 с вперёд; писать в сокет можно не больше, чем есть токенов
static double up_rate; // -U, байт/с; 0 - без ограничения
static double up_tokens, up_last;
static double up_share; // при раздаче отложенным - доля каждого (чтобы никто не голодал)
static int nthrottled; // сколько соединений ждут токенов

// М3.4: choking. Отдаём куски не больше чем choke_slots клиентам сразу
static int choke_slots; // -k, 0 - отдаём всем
static int nunchoked;
static struct conn *optimistic; // оптимистичный unchoke - случайный клиент, меняется раз в OPTIMISTIC_EVERY пересмотров
static int rechoke_round;
static unsigned rechoke_seed;

static void up_refill(void) {
    double now = now_sec();
    if (up_last == 0) up_last = now;
    up_tokens += (now - up_last) * up_rate;
    if (up_tokens > up_rate / 10) up_tokens = up_rate / 10;
    up_last = now;
}

static void conn_close(struct conn *c) {
    if (!c->busy) nclients--;
    if (c->state == CS_WAIT_TOKENS) nthrottled--;
    if (choke_slots && !c->choked) nunchoked--;
    if (optimistic == c) optimistic = NULL;
    log_info("[-] %s:%hu отключился", c->ip, c->port);
    if (epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL) < 0) log_error("epoll_ctl DEL: %m");
    close(c->fd);
    if (c->prev) c->prev->next = c->next;
    else conns = c->next;
    if (c->next) c->next->prev = c->prev;
    free(c->out);
    free(c);
}

// М3.3: переход в новое состояние; события epoll - по состоянию. 0 - ок, -1 - ошибка epoll_ctl
static int conn_set_state(struct conn *c, enum conn_state st) {
    if (c->state == st) return 0;
    if (c->state == CS_WAIT_TOKENS) nthrottled--;
    if (st == CS_WAIT_TOKENS) nthrottled++;
    c->state = st;
    struct epoll_event ev = { .data.ptr = c };
    ev.events = st == CS_READ ? EPOLLIN : st == CS_WRITE ? EPOLLOUT : 0; // ждём токенов - сокет не слушаем вовсе
    return epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &ev);
}

static int set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL);
    if (fl < 0 || fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0) return -1;
    return 0;
}

// М3.4: клиент хочет кусок; если он заглушён, но есть свободное место - открываем сразу. 1 - можно отдавать
static int unchoke_if_free(struct conn *c) {
    c->interested = 1;
    if (!c->choked) return 1;
    if (nunchoked >= choke_slots) return 0;
    c->choked = 0;
    nunchoked++;
    log_info("[unchoke] %s:%hu - есть свободное место (%d из %d)", c->ip, c->port, nunchoked, choke_slots);
    return 1;
}

// ответ на одну строку запроса - в c->out (заголовок и данные одним куском: так нет задержки Нейгла)
static void build_reply(struct conn *c, char *line) {
    char req[LINE_MAX_LEN]; // копия для журнала: strtok_r портит line
    snprintf(req, sizeof req, "%s", line);
    char hdr[64];
    char *data = NULL;
    size_t len = 0;
    int must_free = 0;
    if (strncmp(line, "PEER ", 5) == 0) { // М3.4: клиент сообщает свой порт раздачи - чтобы учесть, сколько он отдал нам
        if (parse_port(line + 5, &c->peer_port) == 0) {
            c->given_mark = giver_bytes(c->ip, c->peer_port);
            snprintf(hdr, sizeof hdr, "OK\n");
        } else {
            snprintf(hdr, sizeof hdr, "ERR port\n");
        }
    } else if (c->busy) { // М1.4: отвечаем после чтения запроса - иначе закрытие с непрочитанными данными даст RST
        snprintf(hdr, sizeof hdr, "ERR busy\n");
        c->closing = 1;
    } else if (strncmp(line, "META ", 5) == 0) prepare_meta(line, hdr, sizeof hdr, &data, &len, &must_free);
    else if (strncmp(line, "BITFIELD ", 9) == 0) prepare_bitfield(line, hdr, sizeof hdr, &data, &len, &must_free);
    else if (choke_slots && !unchoke_if_free(c)) snprintf(hdr, sizeof hdr, "ERR choked\n"); // М3.4
    else { prepare_piece(line, hdr, sizeof hdr, piece_buf, &len); data = piece_buf; }
    if (strcmp(hdr, "ERR choked\n") == 0) log_debug("%s:%hu %s -> %s", c->ip, c->port, req, hdr); // их много - только в файл
    else log_info("%s:%hu %s -> %s", c->ip, c->port, req, hdr);

    size_t hl = strlen(hdr);
    c->out = malloc(hl + len);
    if (c->out) {
        memcpy(c->out, hdr, hl);
        if (len) memcpy(c->out + hl, data, len);
        c->out_len = hl + len; c->out_off = 0;
    } else { c->closing = 1; // нет памяти - отключаем клиента
    }
    if (must_free) free(data);
}
// 0 - всё ушло, 1 - сокет полон (ждать EPOLLOUT), 2 - кончились токены (М2.4), -1 - ошибка
static int conn_flush(struct conn *c) {
    while (c->out_off < c->out_len) {
        size_t want = c->out_len - c->out_off;
        if (up_rate > 0) {
            up_refill();
            double cap = (up_share > 0 && up_share < up_tokens) ? up_share : up_tokens;
            if (cap < 1) return 2;
            if (want > cap) want = (size_t)cap;
        }
        ssize_t n = write(c->fd, c->out + c->out_off, want);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 1;
            return -1;
        }
        c->out_off += (size_t)n;
        c->sent += (unsigned long)n; // М3.4
        if (up_rate > 0) {
            up_tokens -= (double)n;
            if (up_share > 0) return 2; // свою долю на этот раз отправили - дальше другие
        }
    }
    free(c->out);
    c->out = NULL; c->out_len = c->out_off = 0;
    return 0;
}
// отправляет ответ и разбирает следующие строки, пока сокет принимает данные
static void conn_work(struct conn *c) {
    for (;;) {
        if (c->out) {
            int rc = conn_flush(c);
            if (rc < 0) { conn_close(c); return; }
            if (rc == 1) { // клиент не успевает читать: новые запросы пока не берём (обратное давление)
                if (conn_set_state(c, CS_WRITE) < 0) conn_close(c);
                return;
            }
            if (rc == 2) { // М2.4: ждём токенов - соединение пока не слушаем вовсе
                if (conn_set_state(c, CS_WAIT_TOKENS) < 0) conn_close(c);
                return;
            }
        } if (c->closing) { conn_close(c); return; }
        char *nl = memchr(c->in, '\n', c->in_len);
        if (nl == NULL) {
            if (c->in_len == sizeof c->in) { // строка длиннее LINE_MAX_LEN - не доверяем
                c->out = malloc(9);
                if (c->out) { memcpy(c->out, "ERR line\n", 9); c->out_len = 9; }
                c->closing = 1;
                continue;
            }
            if (conn_set_state(c, CS_READ) < 0) conn_close(c); // ждём остаток строки
            return;
        }
        *nl = '\0';
        if (nl > c->in && nl[-1] == '\r') nl[-1] = '\0'; // на случай nc / telnet
        size_t used = (size_t)(nl - c->in) + 1;
        char line[LINE_MAX_LEN];
        memcpy(line, c->in, used);
        memmove(c->in, c->in + used, c->in_len - used); // остаток - следующие запросы
        c->in_len -= used;
        build_reply(c, line);
    }
}
static void on_readable(struct conn *c) {
    ssize_t n = read(c->fd, c->in + c->in_len, sizeof c->in - c->in_len);
    if (n < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) return;
        conn_close(c);
        return;
    }
    if (n == 0) { conn_close(c); return; } // клиент закрыл соединение
    c->in_len += (size_t)n;
    c->last = time(NULL);
    conn_work(c);
}

static void on_accept(int srv) {
    for (;;) { // забираем всю очередь соединений
        struct sockaddr_in peer;
        socklen_t plen = sizeof peer;
        int fd = accept(srv, (struct sockaddr *)&peer, &plen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) log_error("accept: %m");
            return;
        }
        if (set_nonblock(fd) < 0) { log_error("fcntl: %m"); close(fd); continue; }
        struct conn *c = calloc(1, sizeof *c);
        if (!c) { close(fd); continue; }
        c->fd = fd;
        c->choked = (choke_slots > 0); // М3.4: новичок заглушён, пока нет свободного места
        inet_ntop(AF_INET, &peer.sin_addr, c->ip, sizeof c->ip);
        c->port = ntohs(peer.sin_port);
        c->last = time(NULL);
        if (max_clients && nclients >= max_clients) c->busy = 1; // М1.4
        else nclients++;
        struct epoll_event ev = { .events = EPOLLIN, .data.ptr = c };
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
            log_error("epoll_ctl ADD: %m");
            if (!c->busy) nclients--;
            close(fd);
            free(c);
            continue;
        }
        c->next = conns;
        if (conns) conns->prev = c;
        conns = c;
        if (c->busy) log_info("[!] %s:%hu: занято %d из %d - ответим ERR busy", c->ip, c->port, nclients, max_clients);
        else log_info("[+] %s:%hu подключился", c->ip, c->port);
    }
}

// М3.4: порядок мест - сначала кто больше отдал нам (tit-for-tat), при равенстве - кому мы больше отдали
static int cmp_choke(const void *a, const void *b) {
    const struct conn *x = *(struct conn *const *)a, *y = *(struct conn *const *)b;
    if (x->given != y->given) return (x->given < y->given) - (x->given > y->given);
    return (x->sent < y->sent) - (x->sent > y->sent);
}
// М3.4: пересмотр раз в RECHOKE_SEC. Открыты (unchoke) choke_slots-1 клиентов, которые за интервал
// больше всех отдали нам, и один случайный - оптимистичный; остальным ERR choked.
// Тот, кто только качает и ничего не отдаёт, попадает только на оптимистичное место
static void rechoke(void) {
    int n = 0, total = 0;
    for (struct conn *c = conns; c; c = c->next) total++;
    struct conn **cand = malloc((size_t)(total ? total : 1) * sizeof *cand);
    struct conn **all = malloc((size_t)(total ? total : 1) * sizeof *all);
    if (cand == NULL || all == NULL) { free(cand); free(all); return; }
    for (struct conn *c = conns; c; c = c->next) {
        c->pick = 0;
        c->given = 0;
        if (c->peer_port) { // сколько он отдал нам за интервал
            unsigned long g = giver_bytes(c->ip, c->peer_port);
            c->given = g - c->given_mark;
            c->given_mark = g;
        }
        if (!c->busy && (c->interested || c->out)) cand[n++] = c; // желающие получать куски
    }
    qsort(cand, (size_t)n, sizeof *cand, cmp_choke);
    memcpy(all, cand, (size_t)n * sizeof *cand);
    rechoke_round++;
    if (optimistic && (!optimistic->interested || rechoke_round % OPTIMISTIC_EVERY == 0)) optimistic = NULL;
    int regular = choke_slots > 1 ? choke_slots - 1 : choke_slots; // одно место - оптимистичному
    for (int i = 0, k = 0; i < n && k < regular; i++)
        if (cand[i] != optimistic) { cand[i]->pick = 1; k++; }
    if (choke_slots > 1 && optimistic == NULL) {
        int rest = 0; // случайный из оставшихся желающих
        for (int i = 0; i < n; i++) if (!cand[i]->pick) cand[rest++] = cand[i];
        if (rest) {
            if (rechoke_seed == 0) rechoke_seed = (unsigned)time(NULL) ^ (unsigned)getpid();
            optimistic = cand[rand_r(&rechoke_seed) % rest];
        }
    }
    if (optimistic) optimistic->pick = 1;

    for (struct conn *c = conns; c; c = c->next) {
        if (c->pick && c->choked) { c->choked = 0; nunchoked++; }
        if (!c->pick && !c->choked && !c->busy) { c->choked = 1; nunchoked--; }
    }
    // журнал: все желающие; + открыт, * оптимистичный, - заглушён; [порт] - представился через PEER
    char list[1024];
    size_t len = 0;
    list[0] = '\0';
    for (int i = 0; i < n && len < sizeof list; i++) {
        struct conn *c = all[i];
        char who[16] = "-";
        if (c->peer_port) snprintf(who, sizeof who, "%hu", c->peer_port);
        len += (size_t)snprintf(list + len, sizeof list - len, " %s:%hu[%s]%s(нам %lu КБ, мы %lu КБ)",
                                c->ip, c->port, who, c == optimistic ? "*" : c->pick ? "+" : "-",
                                c->given / 1024, c->sent / 1024);
    }
    if (n) log_info("Rechoke: открыто %d из %d желающих:%s", nunchoked, n, list);
    for (struct conn *c = conns; c; c = c->next) { // новый интервал
        c->sent = 0;
        c->interested = (c->out != NULL);
    }
    free(cand);
    free(all);
}

// М3.3: раздача одним потоком на epoll; не возвращается
static void seed_run(int srv) {
    piece_buf = malloc(PIECE_SIZE_MAX);
    epfd = epoll_create1(0);
    if (piece_buf == NULL || epfd < 0) { log_error("epoll_create1: %m"); exit(1); }
    if (set_nonblock(srv) < 0) { log_error("fcntl: %m"); exit(1); }
    struct epoll_event ev = { .events = EPOLLIN, .data.ptr = NULL }; // слушающий сокет: data.ptr == NULL
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, srv, &ev) < 0) { log_error("epoll_ctl ADD: %m"); exit(1); }

    struct epoll_event events[MAX_EVENTS];
    time_t last_check = time(NULL), last_rechoke = time(NULL);
    for (;;) {
        int n = epoll_wait(epfd, events, MAX_EVENTS, nthrottled ? 10 : 1000); // таймауты раз в 1 с, токены - раз в 10 мс
        if (n < 0) {
            if (errno == EINTR) continue;
            log_error("epoll_wait: %m");
            exit(1);
        }
        for (int i = 0; i < n; i++) {
            struct conn *c = events[i].data.ptr;
            unsigned re = events[i].events;
            if (c == NULL) { on_accept(srv); continue; }
            if (re & (EPOLLERR | EPOLLHUP)) { conn_close(c); continue; }
            if (re & EPOLLIN) on_readable(c);
            else if (re & EPOLLOUT) { c->last = time(NULL); conn_work(c); }
        }
        if (nthrottled) { // М2.4: пополняем токены и делим их поровну между ждущими
            up_refill();
            if (up_tokens >= 1) {
                up_share = up_tokens / nthrottled;
                for (struct conn *c = conns, *next; c; c = next) {
                    next = c->next;
                    if (c->state != CS_WAIT_TOKENS) continue;
                    c->last = time(NULL);
                    conn_work(c); // может снова отложить или закрыть c
                }
                up_share = 0;
            }
        }

        time_t now = time(NULL);
        if (choke_slots && now - last_rechoke >= RECHOKE_SEC) { // М3.4
            rechoke();
            last_rechoke = now;
        }
        if (now != last_check) { // таймауты: без запросов дольше CLIENT_TIMEOUT - отключаем
            last_check = now;
            for (struct conn *c = conns, *next; c; c = next) {
                next = c->next;
                if (now - c->last > CLIENT_TIMEOUT) {
                    log_info("%s:%hu молчит дольше %d с - отключаю", c->ip, c->port, CLIENT_TIMEOUT);
                    conn_close(c);
                }
            }
        }
    }
}

static int tracker_announce(const char *tip, unsigned short tport, const char *name,
                            unsigned long size, const char *hash, unsigned short my_port,
                            unsigned long piece, const char *meta_hash);
static void start_reannounce(const char *tip, unsigned short tport, const char *name,
                             unsigned long size, const char *hash, unsigned short my_port,
                             unsigned long piece, const char *meta_hash);

static void *seed_thread(void *arg) { // М3.2: раздача в фоне во время загрузки
    seed_run((int)(long)arg);
    return NULL;
}

//КАЧАЮЩИЙ: пиры обслуживаются задачами общего пула (М3.5), куски из общей очереди

#define PROGRESS_TICK_MS 500 // как часто обновлять прогресс
#define MB (1024.0 * 1024.0)

// GET у трекера: размер, хеш, кусок, хеш метафайла и список пиров
static int tracker_get(const char *tip, unsigned short tport, const char *name,
                       unsigned long *size, char hash[HASH_HEX_LEN + 1], unsigned long *piece,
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

    char *save; // ответу трекера тоже не доверяем
    char *tag = strtok_r(line, " ", &save);
    char *size_s = strtok_r(NULL, " ", &save);
    char *hash_s = strtok_r(NULL, " ", &save);
    char *n_s = strtok_r(NULL, " ", &save);
    char *piece_s = strtok_r(NULL, " ", &save); // М1.1; у старого трекера его нет
    char *meta_s = strtok_r(NULL, " ", &save); // М2.1; "-" - метафайла нет
    unsigned long n;
    *piece = PIECE_SIZE_DEFAULT;
    if (!tag || strcmp(tag, "FILE") != 0 || !size_s || !hash_s || !n_s ||
        parse_num(size_s, size) < 0 || !valid_hash(hash_s) ||
        parse_num(n_s, &n) < 0 || n == 0 || n > MAX_PEERS ||
        (piece_s && (parse_num(piece_s, piece) < 0 || !valid_piece_size(*piece))) ||
        (meta_s && strcmp(meta_s, "-") != 0 && !valid_hash(meta_s))) {
        log_error("Неверный ответ трекера");
        close(fd);
        return -1;
    }
    snprintf(hash, HASH_HEX_LEN + 1, "%s", hash_s);
    snprintf(meta_hash, HASH_HEX_LEN + 1, "%s", meta_s ? meta_s : "-");

    int count = 0;
    for (unsigned long i = 0; i < n; i++) {
        if (read_line(fd, line, sizeof line) <= 0) break;
        char *ip = strtok_r(line, " ", &save);
        char *port_s = strtok_r(NULL, " ", &save);
        struct in_addr tmp;
        unsigned short port;
        if (!ip || !port_s || inet_pton(AF_INET, ip, &tmp) != 1 || parse_port(port_s, &port) < 0) {
            log_warn("Пропускаю неверную строку пира"); continue;
        }
        snprintf(peers[count].ip, sizeof peers[count].ip, "%s", ip);
        peers[count].port = port;
        count++;
    }
    close(fd);
    return count > 0 ? count : -1;
}

// М2.1: метафайл у первого пира, чей метафайл совпал по хешу с трекером
static char *fetch_meta(struct peer_addr *peers, int npeers, struct dl *d,
                        const char *meta_hash, const char *file_hash, size_t *len_out) {
    size_t max = 200 + d->npieces * META_LINE; // больше этого метафайл быть не может
    for (int i = 0; i < npeers; i++) {
        int fd = tcp_connect(peers[i].ip, peers[i].port, NET_TIMEOUT_SEC);
        if (fd < 0) continue;

        char line[LINE_MAX_LEN];
        snprintf(line, sizeof line, "META %s %lu\n", d->name, d->piece);
        unsigned long len;
        char *meta = NULL;
        char h[HASH_HEX_LEN + 1];
        if (write_all(fd, line, strlen(line)) == 0 && read_line(fd, line, sizeof line) > 0 &&
            strncmp(line, "DATA ", 5) == 0 && parse_num(line + 5, &len) == 0 && len <= max &&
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

// М2.4: ограничение скорости скачивания, общее на все потоки качающего.
// Поток "платит" размером куска; ушли в минус - спит, пока долг не погасится
static double down_rate; // -D, байт/с; 0 - без ограничения
static double down_tokens, down_last;
static pthread_mutex_t down_lock = PTHREAD_MUTEX_INITIALIZER;

static void down_throttle(size_t n) {
    if (down_rate <= 0) return;
    pthread_mutex_lock(&down_lock);
    double now = now_sec();
    if (down_last == 0) down_last = now;
    down_tokens += (now - down_last) * down_rate;
    if (down_tokens > down_rate / 10) down_tokens = down_rate / 10; // запас - не больше 0.1 с
    down_last = now;
    down_tokens -= (double)n;
    double wait = down_tokens < 0 ? -down_tokens / down_rate : 0;
    pthread_mutex_unlock(&down_lock);
    if (wait > 0) usleep((useconds_t)(wait * 1e6)); // спим без мьютекса
}

// М2.1: name.meta рядом с файлом подходит, если его хеш совпал с хешем от трекера
static char *read_local_meta(const char *path, struct dl *d, const char *meta_hash,
                             const char *file_hash, size_t *len_out) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) return NULL;
    struct stat st;
    char *meta = NULL;
    char h[HASH_HEX_LEN + 1];
    size_t max = 200 + d->npieces * META_LINE;
    if (fstat(fd, &st) == 0 && (size_t)st.st_size <= max && (meta = malloc((size_t)st.st_size + 1)) &&
        pread_all(fd, meta, (size_t)st.st_size, 0) == 0 && sha256_buf(meta, (size_t)st.st_size, h) == 0 &&
        strcmp(h, meta_hash) == 0 &&
        (d->meta_hdr = meta_check(meta, (size_t)st.st_size, d->size, d->piece, file_hash, NULL)) > 0) {
        close(fd);
        *len_out = (size_t)st.st_size;
        log_info("Метафайл %s взят локальный, его хеш совпал с хешем от трекера", path);
        return meta;
    }
    close(fd); free(meta); return NULL;
}
static int piece_ok(struct dl *d, unsigned long idx, const char *buf, size_t len) { // М2.1: 1 - кусок целый
    if (d->meta == NULL) return 1; // хешей кусков нет - проверит только общий хеш
    char h[HASH_HEX_LEN + 1];
    if (sha256_buf(buf, len, h) < 0) return 0;
    return memcmp(h, d->meta + d->meta_hdr + idx * META_LINE, HASH_HEX_LEN) == 0;
}
static size_t piece_len(struct dl *d, unsigned long idx) {
    unsigned long off = idx * d->piece;
    return (d->size - off < d->piece) ? (size_t)(d->size - off) : (size_t)d->piece;
}
// М3.1: take_piece берёт следующий по редкости кусок, который есть у пира
static int cmp_ulong(const void *a, const void *b) {
    unsigned long x = *(const unsigned long *)a, y = *(const unsigned long *)b;
    return (x > y) - (x < y);
}
static long take_piece(struct dl *d, struct worker *w) {
    long idx = -1;
    pthread_mutex_lock(&d->lock);
    if (w->seen_returned != d->returned) {
        w->cursor = 0;
        w->seen_returned = d->returned;
    }
    while (w->cursor < d->npieces) {
        unsigned int i = d->order[w->cursor++];
        if (d->state[i] == PIECE_TODO && w->have[i] == '1' && !w->skip[i]) {
            d->state[i] = PIECE_BUSY;
            idx = i;
            break;
        }
    }
    pthread_mutex_unlock(&d->lock);
    return idx;
}
static void finish_piece(struct dl *d, unsigned long idx, int ok) {
    if (ok) {
        if (pwrite(d->map_fd, "1", 1, (off_t)(d->map_hdr + (long)idx)) != 1) // М2.3: отметка - после записи данных
            log_error("запись в карту кусков: %m");
    }
    pthread_mutex_lock(&d->lock);
    if (ok) {
        d->state[idx] = PIECE_DONE;
        d->done++;
        d->bytes_done += piece_len(d, idx);
    } else {
        d->state[idx] = PIECE_TODO; // вернуть в очередь - достанется другому пиру
        d->returned++; // М3.1: потоки начнут свой order сначала
    }
    pthread_mutex_unlock(&d->lock);
}

// кусок у пира -> проверка хеша -> .part; -1 - сбой, -2 - испорчен (М2.1), -3 - заглушён (М3.4)
static int fetch_piece(int fd, struct dl *d, unsigned long idx, char *buf) {
    unsigned long off = idx * d->piece;
    size_t want = piece_len(d, idx);

    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "PIECE %s %lu %lu\n", d->name, idx, d->piece);
    if (write_all(fd, line, strlen(line)) < 0) return -1;

    if (read_line(fd, line, sizeof line) <= 0) return -1;
    unsigned long len;
    if (strcmp(line, "ERR choked") == 0) return -3;
    if (strncmp(line, "DATA ", 5) != 0 || parse_num(line + 5, &len) < 0) {
        log_warn("кусок %lu: ответ \"%s\"", idx, line);
        return -1;
    }
    if (len != want) { // чужой пир не заставит читать лишнее
        log_warn("кусок %lu: длина %lu, ждали %zu", idx, len, want);
        return -1;
    }
    if (read_all(fd, buf, want) < 0) return -1;
    down_throttle(want); // М2.4

    if (!piece_ok(d, idx, buf, want)) return -2; // М2.1: испорченный в файл не пишем

    size_t put = 0; // pwrite: потоки пишут в один fd одновременно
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

// М3.1: BITFIELD у пира; у старого пира без него - всё есть; -2 - пир занят (М1.4)
static int get_bitfield(int fd, struct dl *d, char *have) {
    char line[LINE_MAX_LEN];
    snprintf(line, sizeof line, "BITFIELD %s %lu\n", d->name, d->piece);
    if (write_all(fd, line, strlen(line)) < 0 || read_line(fd, line, sizeof line) <= 0) return -1;
    if (strcmp(line, "ERR busy") == 0) return -2;
    if (strcmp(line, "ERR unknown") == 0) {
        memset(have, '1', d->npieces);
        return 0;
    }
    unsigned long n;
    if (strncmp(line, "DATA ", 5) != 0 || parse_num(line + 5, &n) < 0 || n != d->npieces) return -1;
    if (n > 0 && read_all(fd, have, n) < 0) return -1;
    for (unsigned long i = 0; i < n; i++)
        if (have[i] != '0' && have[i] != '1') return -1;
    return 0;
}
// М3.1: редкость кусков и порядок от редких к частым (под d->lock)
static void compute_order(struct dl *d, struct worker *workers, int n) {
    unsigned hist[MAX_PEERS + 1] = {0};
    for (unsigned long i = 0; i < d->npieces; i++) {
        d->avail[i] = 0;
        for (int k = 0; k < n; k++)
            if (workers[k].active && workers[k].have[i] == '1') d->avail[i]++;
        if (d->state[i] == PIECE_TODO) hist[d->avail[i]]++;
    }

    unsigned long *keys = malloc((d->npieces ? d->npieces : 1) * sizeof *keys); // ключ редкость|случайное|номер - один qsort
    static unsigned seed;
    if (seed == 0) seed = (unsigned)time(NULL) ^ (unsigned)getpid();
    for (unsigned long i = 0; i < d->npieces; i++) {
        unsigned long rnd = (unsigned long)rand_r(&seed) & 0x3FFFFFF;
        if (keys) keys[i] = ((unsigned long)d->avail[i] << 46) | (rnd << 20) | i;
    }
    if (keys) {
        qsort(keys, d->npieces, sizeof *keys, cmp_ulong);
        for (unsigned long i = 0; i < d->npieces; i++) d->order[i] = (unsigned int)(keys[i] & 0xFFFFF);
    } else {
        for (unsigned long i = 0; i < d->npieces; i++) d->order[i] = (unsigned int)i; // без памяти - по порядку
    }
    free(keys);

    char text[256]; // сводка в журнал
    size_t len = (size_t)snprintf(text, sizeof text, "Rarest first, осталось кусков по числу владельцев:");
    for (int a = 0; a <= MAX_PEERS && len < sizeof text; a++)
        if (hist[a]) len += (size_t)snprintf(text + len, sizeof text - len, " у %d - %u;", a, hist[a]);
    log_info("%s", text);
}

// пул потоков (М3.5) 
// Все загрузки работают на общем пуле из pool_size потоков. Задача - "подключиться
// к пиру" или "скачать у пира порцию кусков"; после порции задача встаёт в конец
// очереди, поэтому потоки пула по очереди обслуживают все загрузки
#define DEFAULT_POOL 4
#define SLICE_PIECES 16 // кусков за одну задачу

static int pool_size = DEFAULT_POOL; // -j
static struct worker *q_head, *q_tail;
static pthread_mutex_t q_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t q_cond = PTHREAD_COND_INITIALIZER;

static void pool_submit(void (*task)(struct worker *), struct worker *w) {
    w->task = task;
    w->qnext = NULL;
    pthread_mutex_lock(&q_lock);
    if (q_tail) q_tail->qnext = w;
    else q_head = w;
    q_tail = w;
    pthread_cond_signal(&q_cond);
    pthread_mutex_unlock(&q_lock);
}

static void *pool_thread(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&q_lock);
        while (q_head == NULL) pthread_cond_wait(&q_cond, &q_lock);
        struct worker *w = q_head;
        q_head = w->qnext;
        if (q_head == NULL) q_tail = NULL;
        pthread_mutex_unlock(&q_lock);
        w->task(w); // без мьютекса очереди
    }
    return NULL;
}

static void pool_start(void) { // один раз (pthread_once)
    int ok = 0;
    for (int i = 0; i < pool_size; i++) {
        pthread_t t;
        if (pthread_create(&t, NULL, pool_thread, NULL) == 0) { pthread_detach(t); ok++; }
    }
    if (ok == 0) { log_error("не удалось запустить ни одного потока пула"); exit(1); }
    log_info("Пул потоков: %d", ok);
}

// задача 1: подключиться к пиру и взять BITFIELD (М3.1); ни от кого не ждёт
static void task_connect(struct worker *w) {
    struct dl *d = w->d;
    int rc;
    w->active = 0;
    w->buf = malloc(d->piece);
    w->fd = w->buf ? tcp_connect(w->peer.ip, w->peer.port, NET_TIMEOUT_SEC) : -1;
    if (w->fd >= 0 && my_listen_port) { // М3.4: представляемся - раздающий учтёт, что мы ему отдаём
        char line[LINE_MAX_LEN];
        snprintf(line, sizeof line, "PEER %hu\n", my_listen_port);
        if (write_all(w->fd, line, strlen(line)) < 0 || read_line(w->fd, line, sizeof line) <= 0) {
            close(w->fd);
            w->fd = -1;
        } // ответ OK; старый пир ответит ERR unknown - тоже не страшно
    }
    if (w->fd < 0) {
        log_warn("[!] %s:%hu недоступен", w->peer.ip, w->peer.port);
    } else if ((rc = get_bitfield(w->fd, d, w->have)) < 0) {
        if (rc == -2) log_warn("[!] %s:%hu занят (ERR busy), попробуем в следующем раунде", w->peer.ip, w->peer.port);
        else log_warn("[!] %s:%hu не прислал BITFIELD", w->peer.ip, w->peer.port);
        close(w->fd);
        w->fd = -1;
    } else {
        w->active = 1;
    }
    if (!w->active) { free(w->buf); w->buf = NULL; }
    pthread_mutex_lock(&d->lock);
    d->ready++;
    pthread_cond_broadcast(&d->cond);
    pthread_mutex_unlock(&d->lock);
}

// задача 2: скачать у пира до SLICE_PIECES кусков и встать в очередь снова
static void task_fetch(struct worker *w) {
    struct dl *d = w->d;
    int finished = 0;
    for (int k = 0; k < SLICE_PIECES; k++) {
        long idx = take_piece(d, w);
        if (idx < 0) { finished = 1; break; } // подходящих свободных кусков больше нет

        int rc = fetch_piece(w->fd, d, (unsigned long)idx, w->buf);
        if (rc == -3) { // М3.4: не сбой - пир просто пока отдаёт другим; кусок в очередь, ждём и снова
            finish_piece(d, (unsigned long)idx, 0);
            if (!w->choked) log_info("[choke] %s:%hu пока не отдаёт нам (ERR choked), ждём", w->peer.ip, w->peer.port);
            w->choked = 1;
            usleep(CHOKE_WAIT_MS * 1000);
            break; // поток пула - другим задачам
        }
        if (w->choked) {
            log_info("[unchoke] %s:%hu снова отдаёт нам куски", w->peer.ip, w->peer.port);
            w->choked = 0;
        }
        if (rc == -2) {
            log_warn("[!] кусок %ld от %s:%hu испорчен (хеш куска не совпал), возьмём у другого пира", // М2.1: этот кусок возьмёт другой пир
                     idx, w->peer.ip, w->peer.port);
            w->skip[idx] = 1;
            finish_piece(d, (unsigned long)idx, 0);
            continue;
        }
        if (rc < 0) {
            log_warn("[!] %s:%hu сбой на куске %ld, кусок вернулся в очередь",
                    w->peer.ip, w->peer.port, idx);
            finish_piece(d, (unsigned long)idx, 0);
            finished = 1; // с этим пиром в этом раунде больше не работаем
            break;
        }
        finish_piece(d, (unsigned long)idx, 1);
        giver_add(w->peer.ip, w->peer.port, piece_len(d, (unsigned long)idx)); // М3.4
        w->got++;
        log_debug("кусок %ld (есть у %u пиров) от %s:%hu",
                  idx, d->avail[idx], w->peer.ip, w->peer.port);
    }
    if (!finished) { pool_submit(task_fetch, w); return; } // в конец очереди - потоки по очереди обслуживают все загрузки

    close(w->fd);
    w->fd = -1;
    free(w->buf);
    w->buf = NULL;
    pthread_mutex_lock(&d->lock);
    d->running--;
    pthread_cond_broadcast(&d->cond);
    pthread_mutex_unlock(&d->lock);
}

// М2.3: продолжаем по .part.map (готовые куски перепроверяем) или начинаем заново
static int open_part(struct dl *d, const char *part, const char *map, const char *file_hash) {
    char hdr[200]; // карта привязана к файлу и размеру куска
    int hl = snprintf(hdr, sizeof hdr, "P2PMAP %lu %lu %s\n", d->size, d->piece, file_hash);
    d->map_hdr = hl;
    size_t map_len = (size_t)hl + d->npieces; // строка + по байту '0'/'1' на кусок

    d->fd = open(part, O_RDWR);
    d->map_fd = open(map, O_RDWR);
    char *m = malloc(map_len);
    char *buf = malloc(d->piece);
    struct stat st;
    if (m && buf && d->fd >= 0 && d->map_fd >= 0 && fstat(d->fd, &st) == 0 &&
        (unsigned long)st.st_size == d->size && pread_all(d->map_fd, m, map_len, 0) == 0 &&
        memcmp(m, hdr, (size_t)hl) == 0) {
        unsigned long bad = 0;
        for (unsigned long i = 0; i < d->npieces; i++) {
            if (m[hl + i] != '1') continue;
            size_t len = piece_len(d, i);
            if (pread_all(d->fd, buf, len, i * d->piece) == 0 && piece_ok(d, i, buf, len)) {
                d->state[i] = PIECE_DONE;
                d->done++;
                d->bytes_done += len;
            } else {
                log_warn("кусок %lu в %s испорчен, скачаем его заново", i, part);
                if (pwrite(d->map_fd, "0", 1, (off_t)(hl + (long)i)) != 1) log_error("pwrite: %m");
                bad++;
            }
        }
        log_info("Докачка: уже есть %lu из %lu кусков (испорченных: %lu)",
                 d->done, d->npieces, bad);
        free(m);
        free(buf);
        return 0;
    }
    free(buf);

    if (d->fd >= 0) close(d->fd); // начинаем с нуля
    if (d->map_fd >= 0) close(d->map_fd);
    d->fd = open(part, O_RDWR | O_CREAT | O_TRUNC, 0644);
    d->map_fd = open(map, O_RDWR | O_CREAT | O_TRUNC, 0644);
    int rc = -1;
    if (d->fd < 0 || d->map_fd < 0) log_error("%s / %s: %m", part, map);
    else if (ftruncate(d->fd, (off_t)d->size) < 0) log_error("ftruncate: %m"); // итоговый размер сразу
    else if (m) {
        memcpy(m, hdr, (size_t)hl);
        memset(m + hl, '0', d->npieces);
        if (write_all(d->map_fd, m, map_len) < 0) log_error("%s: %m", map);
        else rc = 0;
    }
    free(m);
    return rc;
}

// через tmp + rename: файл не бывает записан наполовину
static int save_file(const char *path, const char *data, size_t len) {
    char tmp[NAME_MAX_LEN + 16];
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { log_error("%s: %m", tmp); return -1; }
    int rc = write_all(fd, data, len);
    if (close(fd) < 0) rc = -1;
    if (rc == 0 && rename(tmp, path) < 0) rc = -1;
    if (rc < 0) {
        log_error("%s: %m", path);
        if (unlink(tmp) < 0 && errno != ENOENT) log_error("%s: %m", tmp);
    }
    return rc;
}
// прогресс (М1.2) 
static double now_sec(void) { // монотонное время
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

// М1.2: один поток прогресса на все загрузки (М3.5); загрузки регистрируются в active_dl
#define MAX_DOWNLOADS 16
static struct dl *active_dl[MAX_DOWNLOADS];
static int nactive_dl;
static pthread_mutex_t prog_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_once_t start_once = PTHREAD_ONCE_INIT;

static void progress_register(struct dl *d) {
    pthread_mutex_lock(&prog_lock);
    d->prev_t = d->t_start;
    d->prev_b = d->bytes_start; // М2.3: при докачке часть уже была
    if (nactive_dl < MAX_DOWNLOADS) active_dl[nactive_dl++] = d;
    pthread_mutex_unlock(&prog_lock);
}

static void progress_unregister(struct dl *d) {
    pthread_mutex_lock(&prog_lock);
    for (int i = 0; i < nactive_dl; i++)
        if (active_dl[i] == d) { active_dl[i] = active_dl[--nactive_dl]; break; }
    if (nactive_dl == 0) log_status(NULL); // стереть строку прогресса
    pthread_mutex_unlock(&prog_lock);
}

// строка прогресса одной загрузки: проценты, скорость, оставшееся время
static void progress_text(struct dl *d, char *text, size_t max) {
    pthread_mutex_lock(&d->lock);
    unsigned long b = d->bytes_done;
    pthread_mutex_unlock(&d->lock);

    double t = now_sec();
    double speed = (double)(b - d->prev_b) / (t - d->prev_t); // за последний интервал
    double avg = (double)(b - d->bytes_start) / (t - d->t_start); // за весь этот запуск
    double pct = d->size ? 100.0 * (double)b / (double)d->size : 100.0;
    d->prev_t = t;
    d->prev_b = b;

    char eta[32]; // по средней скорости - стабильнее
    if (avg > 0) {
        long sec = (long)((double)(d->size - b) / avg + 0.5);
        snprintf(eta, sizeof eta, "%ld:%02ld", sec / 60, sec % 60);
    } else {
        snprintf(eta, sizeof eta, "--:--");
    }
    snprintf(text, max, "%s: %5.1f%%  %.1f/%.1f МБ  %.1f МБ/с  осталось %s",
             d->name, pct, (double)b / MB, (double)d->size / MB, speed / MB, eta);
}

static void *progress_thread(void *arg) {
    (void)arg;
    for (;;) {
        usleep(PROGRESS_TICK_MS * 1000);
        pthread_mutex_lock(&prog_lock);
        char line[256] = "", text[200];
        size_t len = 0;
        for (int i = 0; i < nactive_dl; i++) {
            progress_text(active_dl[i], text, sizeof text);
            if (!log_is_tty()) log_info("Прогресс %s", text); // в файл - строкой на каждую загрузку
            else if (len < sizeof line)
                len += (size_t)snprintf(line + len, sizeof line - len, "%s%s", i ? " | " : "", text);
        }
        if (nactive_dl && log_is_tty()) log_status(line); // в терминал - одна строка на все загрузки
        pthread_mutex_unlock(&prog_lock);
    }
    return NULL;
}

static void start_threads(void) { // пул и прогресс - один раз на процесс
    pool_start();
    pthread_t t;
    if (pthread_create(&t, NULL, progress_thread, NULL) == 0) pthread_detach(t);
}

// перед новым раундом заново спрашиваем у трекера список пиров - видны и те, кто
// появился после старта (например, качающие с -p, М3.2). Отметки испорченных
// кусков (skip) переходят к тому же пиру
static void refresh_peers(const char *tip, unsigned short tport, struct dl *d, const char *hash,
                          struct peer_addr *peers, int *npeers, struct worker *workers) {
    struct peer_addr np[MAX_PEERS];
    char h[HASH_HEX_LEN + 1], mh[HASH_HEX_LEN + 1];
    unsigned long size, piece;
    int n = tracker_get(tip, tport, d->name, &size, h, &piece, mh, np);
    if (n <= 0 || size != d->size || piece != d->piece || strcmp(h, hash) != 0) return; // оставляем старый список
    size_t sz = d->npieces ? d->npieces : 1;
    struct worker old[MAX_PEERS];
    memcpy(old, workers, sizeof old);
    for (int i = 0; i < n; i++) {
        int k;
        for (k = 0; k < *npeers; k++)
            if (old[k].skip && old[k].peer.port == np[i].port && strcmp(old[k].peer.ip, np[i].ip) == 0) break;
        memset(&workers[i], 0, sizeof workers[i]);
        if (k < *npeers) {
            workers[i].skip = old[k].skip;
            workers[i].have = old[k].have;
            old[k].skip = old[k].have = NULL;
        } else {
            workers[i].skip = calloc(sz, 1);
            workers[i].have = calloc(sz, 1);
        }
    }
    for (int k = 0; k < *npeers; k++) { free(old[k].skip); free(old[k].have); } // пропавшие пиры
    for (int i = n; i < MAX_PEERS; i++) memset(&workers[i], 0, sizeof workers[i]);
    memcpy(peers, np, (size_t)n * sizeof *np);
    *npeers = n;
}

// загрузка; 0 - ок, -1 - ошибка, -2 - не докачан, но раздаём (М3.2)
static int download(const char *tip, unsigned short tport, const char *name,
                    unsigned short my_port, unsigned long *piece_out, int *seeding) {
    struct peer_addr peers[MAX_PEERS];
    char hash[HASH_HEX_LEN + 1], meta_hash[HASH_HEX_LEN + 1];
    unsigned long size, piece;

    int npeers = tracker_get(tip, tport, name, &size, hash, &piece, meta_hash, peers);
    if (npeers == 0) { log_error("Трекер: файла %s нет (NOFILE)", name); return -1; }
    if (npeers < 0) return -1;
    log_info("Файл %s: %lu байт, кусок %lu байт, раздающих: %d",
             name, size, piece, npeers);
    *piece_out = piece;

    char part[NAME_MAX_LEN + 8], map[NAME_MAX_LEN + 16], meta_path[NAME_MAX_LEN + 8]; // до проверки хеша - в .part (ФТ-14)
    snprintf(part, sizeof part, "%s.part", name);
    snprintf(map, sizeof map, "%s.part.map", name);
    snprintf(meta_path, sizeof meta_path, "%s.meta", name);

    struct dl *d = calloc(1, sizeof *d); // в куче: при раздаче во время загрузки (М3.2) живёт дольше функции
    if (d == NULL) { log_error("calloc: %m"); return -1; }
    *seeding = 0;
    d->size = size;
    d->piece = piece;
    d->npieces = (size + piece - 1) / piece; // у пустого файла 0 кусков
    d->name = name;
    d->fd = d->map_fd = -1;
    pthread_mutex_init(&d->lock, NULL);
    pthread_cond_init(&d->cond, NULL);
    int keep = 0; // М2.3: сохранить .part и карту для докачки
    char *meta = NULL;
    size_t meta_len = 0;
    struct worker workers[MAX_PEERS] = {0};

    if (strcmp(meta_hash, "-") != 0) { // М2.1
        meta = read_local_meta(meta_path, d, meta_hash, hash, &meta_len); // уже лежит рядом (докачка) - не качаем
        if (meta == NULL) meta = fetch_meta(peers, npeers, d, meta_hash, hash, &meta_len);
        if (meta == NULL) { log_error("Ни один раздающий не отдал правильный метафайл"); goto fail; }
        d->meta = meta;
        log_info("Метафайл получен, его хеш совпал с хешем от трекера");
    } else {
        log_warn("У трекера нет хеша метафайла: куски проверим только общим хешем файла");
    }

    size_t np = d->npieces ? d->npieces : 1;
    d->state = calloc(np, 1); // calloc -> все PIECE_TODO
    d->avail = calloc(np, sizeof *d->avail); // М3.1
    d->order = calloc(np, sizeof *d->order);
    if (!d->state || !d->avail || !d->order) { log_error("calloc: %m"); goto fail; }
    if (open_part(d, part, map, hash) < 0) goto fail;
    d->bytes_start = d->bytes_done;

    for (int i = 0; i < npeers; i++) {
        workers[i].skip = calloc(np, 1);
        workers[i].have = calloc(np, 1); // М3.1
        if (!workers[i].skip || !workers[i].have) { log_error("calloc: %m"); goto fail; }
    }

    if (my_port) { // М3.2: раздаём, не дожидаясь конца загрузки
        int srv = tcp_listen(my_port, BACKLOG);
        if (srv < 0) goto fail;
        pthread_mutex_lock(&seed_lock);
        struct seed_file *sf = &seed_files[nseed_files++];
        snprintf(sf->name, sizeof sf->name, "%s", name);
        sf->piece = piece;
        sf->meta = meta;
        sf->meta_len = meta_len;
        snprintf(seed_part, sizeof seed_part, "%s", part);
        seed_dl = d;
        pthread_mutex_unlock(&seed_lock);

        pthread_t st;
        if (tracker_announce(tip, tport, name, size, hash, my_port, piece, meta_hash) < 0 ||
            pthread_create(&st, NULL, seed_thread, (void *)(long)srv) != 0) {
            pthread_mutex_lock(&seed_lock);
            seed_dl = NULL;
            pthread_mutex_unlock(&seed_lock);
            close(srv);
            goto fail;
        }
        pthread_detach(st);
        start_reannounce(tip, tport, name, size, hash, my_port, piece, meta_hash); // М2.2
        *seeding = 1;
        log_info("Раздаю уже скачанные куски на порту %hu, не дожидаясь конца загрузки", my_port);
    }

    pthread_once(&start_once, start_threads); // М3.5: общий пул и прогресс
    d->t_start = now_sec(); // М1.2
    progress_register(d);

    for (int round = 1; round <= MAX_ROUNDS && d->done < d->npieces; round++) {
        if (round > 1) refresh_peers(tip, tport, d, hash, peers, &npeers, workers);
        log_info("%s: раунд %d, осталось %lu из %lu кусков, пиров %d",
                 name, round, d->npieces - d->done, d->npieces, npeers);
        d->ready = 0;
        for (int i = 0; i < npeers; i++) { // М3.5: задачи в общий пул, а не свои потоки
            workers[i].d = d;
            workers[i].peer = peers[i];
            workers[i].got = 0;
            workers[i].fd = -1;
            pool_submit(task_connect, &workers[i]);
        }

        pthread_mutex_lock(&d->lock); // М3.1: BITFIELD у всех - считаем порядок
        while (d->ready < npeers) pthread_cond_wait(&d->cond, &d->lock);
        compute_order(d, workers, npeers);
        d->running = 0;
        for (int i = 0; i < npeers; i++) {
            if (!workers[i].active) continue;
            workers[i].cursor = 0;
            workers[i].seen_returned = d->returned;
            d->running++;
        }
        pthread_mutex_unlock(&d->lock);
        for (int i = 0; i < npeers; i++)
            if (workers[i].active) pool_submit(task_fetch, &workers[i]);

        pthread_mutex_lock(&d->lock); // ждём конца раунда
        while (d->running > 0) pthread_cond_wait(&d->cond, &d->lock);
        pthread_mutex_unlock(&d->lock);
        for (int i = 0; i < npeers; i++)
            if (workers[i].got > 0)
                log_info("%s: от %s:%hu получено кусков: %d", name, peers[i].ip, peers[i].port, workers[i].got);
        if (d->done < d->npieces && round < MAX_ROUNDS) sleep(1); // пауза перед следующей попыткой
    }
    progress_unregister(d);

    double elapsed = now_sec() - d->t_start;
    if (d->done == d->npieces && d->bytes_done > d->bytes_start)
        log_info("Скачано %.1f МБ за %.2f с, в среднем %.1f МБ/с (%s)",
                 (double)(d->bytes_done - d->bytes_start) / MB, elapsed,
                 (double)(d->bytes_done - d->bytes_start) / MB / elapsed, name);

    if (d->done < d->npieces) {
        log_error("Не удалось скачать %lu кусков за %d раунда",
                d->npieces - d->done, MAX_ROUNDS);
        log_info("Скачанное сохранено в %s, при повторном запуске загрузка продолжится", part); // М2.3: следующий запуск докачает
        keep = 1;
        goto fail;
    }
    if (close(d->fd) < 0) { log_error("close: %m"); d->fd = -1; goto fail; }
    d->fd = -1;

    char got_hash[HASH_HEX_LEN + 1]; // хеш всего файла
    if (sha256_file(part, got_hash) < 0) goto fail;
    if (strcmp(got_hash, hash) != 0) {
        log_error("Хеш не совпал (ждали %s, получили %s): файл испорчен и удалён", hash, got_hash);
        goto fail;
    }
    pthread_mutex_lock(&seed_lock); // под seed_lock: раздача переключается на целый файл
    int rc = rename(part, name);
    if (rc == 0) seed_dl = NULL;
    pthread_mutex_unlock(&seed_lock);
    if (rc < 0) { log_error("rename: %m"); goto fail; }
    close(d->map_fd);
    d->map_fd = -1;
    if (unlink(map) < 0 && errno != ENOENT) log_error("%s: %m", map); // загрузка закончена - карта больше не нужна

    if (meta) save_file(meta_path, meta, meta_len); // раздающий возьмёт готовый

    log_info("Готово: %s скачан, хеш совпал", name);
    for (int i = 0; i < npeers; i++) { free(workers[i].skip); free(workers[i].have); }
    if (!*seeding) free(meta); // при раздаче метафайл нужен раздающему
    free(d->state);
    free(d->avail);
    free(d->order);
    free(d); // seed_dl уже NULL - раздающий на d больше не смотрит
    return 0;

fail:
    if (d->fd >= 0) close(d->fd);
    if (d->map_fd >= 0) close(d->map_fd);
    for (int i = 0; i < npeers; i++) { free(workers[i].skip); free(workers[i].have); }
    if (*seeding && keep) {
        log_info("Продолжаю раздавать скачанные куски: %lu из %lu", d->done, d->npieces); // М3.2: d и state нужны раздающему - не освобождаем
        return -2;
    }
    if (*seeding) { // раздавать нечего - отключаем раздачу
        pthread_mutex_lock(&seed_lock);
        seed_dl = NULL;
        pthread_mutex_unlock(&seed_lock);
    }
    if (!keep) { // испорченный файл не оставляем
        if (unlink(part) < 0 && errno != ENOENT) log_error("%s: %m", part);
        if (unlink(map) < 0 && errno != ENOENT) log_error("%s: %m", map);
    }
    if (!*seeding) free(meta);
    free(d->state);
    free(d->avail);
    free(d->order);
    free(d);
    return -1;
}

//трекер, живость, раздача, main

static int tracker_announce(const char *tip, unsigned short tport, const char *name, // 0 - ок, -1 - ошибка
                            unsigned long size, const char *hash, unsigned short my_port,
                            unsigned long piece, const char *meta_hash) {
    int fd = tcp_connect(tip, tport, NET_TIMEOUT_SEC);
    if (fd < 0) return -1;

    char msg[LINE_MAX_LEN];
    if (strcmp(meta_hash, "-") == 0) // "-" трекер не примет
        snprintf(msg, sizeof msg, "ANNOUNCE %s %lu %s %hu %lu\n",
                 name, size, hash, my_port, piece);
    else
        snprintf(msg, sizeof msg, "ANNOUNCE %s %lu %s %hu %lu %s\n",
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

// М2.2: что объявлено трекеру - для повторов ANNOUNCE и UNREGISTER при выходе
struct ann_info {
    char tip[INET_ADDRSTRLEN];
    unsigned short tport;
    char name[NAME_MAX_LEN + 1];
    unsigned long size;
    char hash[HASH_HEX_LEN + 1];
    unsigned short port;
    unsigned long piece;
    char meta_hash[HASH_HEX_LEN + 1];
};
static struct ann_info anns[MAX_SEED_FILES];
static int nanns;
static pthread_mutex_t ann_lock = PTHREAD_MUTEX_INITIALIZER;
static int reannounce_sec = DEFAULT_REANNOUNCE; // задаётся -r

static int copy_anns(struct ann_info *out) { // копия: сеть - без мьютекса
    pthread_mutex_lock(&ann_lock);
    int n = nanns;
    memcpy(out, anns, (size_t)n * sizeof *anns);
    pthread_mutex_unlock(&ann_lock);
    return n;
}

// М2.2: повторный ANNOUNCE раз в reannounce_sec
static void *reannounce_thread(void *arg) {
    (void)arg;
    static struct ann_info list[MAX_SEED_FILES]; // static: не 20 КБ на стеке потока
    for (;;) {
        sleep((unsigned)reannounce_sec);
        int n = copy_anns(list);
        for (int i = 0; i < n; i++) {
            struct ann_info *a = &list[i];
            if (tracker_announce(a->tip, a->tport, a->name, a->size, a->hash, a->port, a->piece, a->meta_hash) == 0)
                log_debug("повторный ANNOUNCE %s -> OK", a->name);
            else
                log_warn("повторный ANNOUNCE %s не удался, попробую через %d с", a->name, reannounce_sec);
        }
    }
    return NULL;
}

// запоминает файл; первый вызов запускает поток повторов
static void start_reannounce(const char *tip, unsigned short tport, const char *name,
                             unsigned long size, const char *hash, unsigned short my_port,
                             unsigned long piece, const char *meta_hash) {
    pthread_mutex_lock(&ann_lock);
    int first = (nanns == 0);
    if (nanns < MAX_SEED_FILES) {
        struct ann_info *a = &anns[nanns++];
        snprintf(a->tip, sizeof a->tip, "%s", tip);
        a->tport = tport;
        snprintf(a->name, sizeof a->name, "%s", name);
        a->size = size;
        snprintf(a->hash, sizeof a->hash, "%s", hash);
        a->port = my_port;
        a->piece = piece;
        snprintf(a->meta_hash, sizeof a->meta_hash, "%s", meta_hash);
    }
    pthread_mutex_unlock(&ann_lock);
    pthread_t t;
    if (first) {
        if (pthread_create(&t, NULL, reannounce_thread, NULL) == 0) pthread_detach(t);
        else log_error("не удалось запустить повторный ANNOUNCE");
    }
}

// М2.2: Ctrl+C/kill -> UNREGISTER; сигнал ловим sigwait в обычном потоке, тут можно сеть и журнал
static void *signal_thread(void *arg) {
    sigset_t *set = arg;
    int sig;
    if (sigwait(set, &sig) != 0) return NULL;
    log_status(NULL); // убрать строку прогресса, если есть

    static struct ann_info list[MAX_SEED_FILES];
    int n = copy_anns(list);
    // все UNREGISTER - одним соединением
    int fd = n ? tcp_connect(list[0].tip, list[0].tport, 2) : -1; // недолго: мы выходим
    for (int i = 0; i < n && fd >= 0; i++) {
        char line[LINE_MAX_LEN], reply[LINE_MAX_LEN] = "";
        snprintf(line, sizeof line, "UNREGISTER %s %hu\n", list[i].name, list[i].port);
        if (write_all(fd, line, strlen(line)) < 0 || read_line(fd, reply, sizeof reply) <= 0) break;
        log_info("Сигнал %d: UNREGISTER %s -> %s", sig, list[i].name, reply);
    }
    if (fd >= 0) close(fd);
    if (n == 0) log_info("Сигнал %d: завершаюсь", sig);
    exit(0);
}

// М2.1: готовый name.meta, если он не старее файла, иначе строим и сохраняем
static int load_meta(const char *name, unsigned long piece, const struct stat *st,
                     char **meta, size_t *len, char hash[HASH_HEX_LEN + 1]) {
    char path[NAME_MAX_LEN + 8];
    snprintf(path, sizeof path, "%s.meta", name);

    struct stat ms;
    if (stat(path, &ms) == 0 && S_ISREG(ms.st_mode) &&
        (ms.st_mtim.tv_sec > st->st_mtim.tv_sec ||
         (ms.st_mtim.tv_sec == st->st_mtim.tv_sec && ms.st_mtim.tv_nsec >= st->st_mtim.tv_nsec)) &&
        (unsigned long)ms.st_size <= 200 + ((unsigned long)st->st_size / piece + 1) * META_LINE) {
        int fd = open(path, O_RDONLY);
        char *buf = malloc((size_t)ms.st_size + 1);
        if (fd >= 0 && buf && pread_all(fd, buf, (size_t)ms.st_size, 0) == 0 &&
            meta_check(buf, (size_t)ms.st_size, (unsigned long)st->st_size, piece, NULL, hash) > 0) {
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

// метафайл - до открытия порта (это чтение всего файла)
static int prepare_seed_file(const char *name, unsigned long piece) {
    struct stat st;
    if (lstat(name, &st) < 0) { log_error("%s: %m", name); return -1; }
    if (!S_ISREG(st.st_mode)) { log_error("%s: не обычный файл", name); return -1; }
    if (nseed_files == MAX_SEED_FILES) { log_error("%s: больше %d файлов не раздаём", name, MAX_SEED_FILES); return -1; }

    struct seed_file *sf = &seed_files[nseed_files];
    if (load_meta(name, piece, &st, &sf->meta, &sf->meta_len, sf->hash) < 0) return -1;
    if (sha256_buf(sf->meta, sf->meta_len, sf->meta_hash) < 0) { // хеш метафайла - трекеру (М2.1)
        free(sf->meta);
        sf->meta = NULL;
        return -1;
    }
    snprintf(sf->name, sizeof sf->name, "%s", name);
    sf->piece = piece;
    sf->size = (unsigned long)st.st_size;
    nseed_files++;
    return 0;
}

// готовит файлы, слушает порт, объявляет их и раздаёт; не возвращается
static int start_seeding(char names[][NAME_MAX_LEN + 1], int n, unsigned short my_port,
                         const char *tip, unsigned short tport, unsigned long piece) {
    for (int i = 0; i < n; i++) prepare_seed_file(names[i], piece);
    if (nseed_files == 0) { log_error("Нечего раздавать"); return 1; }

    int srv = tcp_listen(my_port, BACKLOG); // сначала слушаем, потом объявляемся (ФТ-7)
    if (srv < 0) return 1;

    int ok = 0;
    for (int i = 0; i < nseed_files; i++) {
        struct seed_file *sf = &seed_files[i];
        if (tracker_announce(tip, tport, sf->name, sf->size, sf->hash, my_port, piece, sf->meta_hash) < 0)
            continue;
        log_info("Раздаю %s (%lu байт, кусок %lu, sha256 %s) на порту %hu",
                 sf->name, sf->size, piece, sf->hash, my_port);
        start_reannounce(tip, tport, sf->name, sf->size, sf->hash, my_port, piece, sf->meta_hash); // М2.2
        ok++;
    }
    if (ok == 0) { close(srv); return 1; }
    if (n > 1) log_info("Раздаю каталог: %d из %d файлов", ok, n);

    seed_run(srv); // не возвращается
    return 0;
}

static int ends_with(const char *s, const char *suffix) {
    size_t a = strlen(s), b = strlen(suffix);
    return a >= b && strcmp(s + a - b, suffix) == 0;
}

static int cmp_names(const void *a, const void *b) {
    return strcmp((const char *)a, (const char *)b);
}

// М2.5: обычные файлы каталога, кроме скрытых, .part, .part.map, .meta, .tmp и журнала
static int scan_dir(char names[][NAME_MAX_LEN + 1], int max, const char *log_path) {
    DIR *dir = opendir(".");
    if (dir == NULL) { log_error("opendir: %m"); return -1; }
    int n = 0;
    struct dirent *e;
    while ((e = readdir(dir)) != NULL) {
        const char *name = e->d_name;
        struct stat st;
        if (!valid_name(name)) continue; // скрытые, с пробелами и т.п.
        if (ends_with(name, ".part") || ends_with(name, ".part.map") ||
            ends_with(name, ".meta") || ends_with(name, ".tmp")) continue;
        if (strcmp(name, log_path) == 0) continue;
        if (lstat(name, &st) < 0 || !S_ISREG(st.st_mode)) continue;
        if (n == max) {
            log_warn("В каталоге больше %d файлов - остальные не раздаю", max);
            break;
        }
        memcpy(names[n++], name, strlen(name) + 1); // длину уже проверил valid_name
    }
    closedir(dir);
    qsort(names, (size_t)n, NAME_MAX_LEN + 1, cmp_names); // readdir отдаёт в случайном порядке
    return n;
}

struct job { // М3.5: одна загрузка из нескольких
    const char *tip;
    unsigned short tport;
    const char *name;
    unsigned long piece;
    int rc;
};

static void *job_thread(void *arg) {
    struct job *j = arg;
    int seeding;
    j->rc = download(j->tip, j->tport, j->name, 0, &j->piece, &seeding); // раздача - после всех загрузок
    return NULL;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Использование: %s [опции] seed <файл> | seeddir | get <файл> [<файл>...]\n"
            "  seed <файл>   раздавать файл (нужен -p)\n"
            "  seeddir       раздавать все файлы каталога (-d или текущего; нужен -p)\n"
            "  get  <файл>   скачать файл; с -p раздавать его уже во время загрузки\n"
            "  get  <ф1> <ф2> ...  скачать несколько файлов сразу на общем пуле потоков (-j)\n"
            "Опции:\n"
            "  -p <порт>         свой порт для раздачи (у get по умолчанию 0 - только скачать)\n"
            "  -t <ip>[:<порт>]  адрес трекера (по умолчанию %s:%d)\n"
            "  -s <байт>         размер куска для seed, %d..%d (по умолчанию %d)\n"
            "  -d <каталог>      каталог раздачи/загрузки (по умолчанию текущий)\n"
            "  -l <файл>         файл журнала (по умолчанию %s в каталоге раздачи)\n"
            "  -r <сек>          повторять ANNOUNCE раз в столько секунд (по умолчанию %d);\n"
            "                    должно быть меньше TTL трекера (-e)\n"
            "  -u <N>            раздавать не больше N клиентам сразу, остальным ERR busy\n"
            "                    (по умолчанию без ограничения)\n"
            "  -U <КБ/с>         ограничить скорость отдачи (по умолчанию без ограничения)\n"
            "  -D <КБ/с>         ограничить скорость скачивания\n"
            "  -j <N>            потоков в пуле загрузки (по умолчанию %d)\n"
            "  -k <N>            choking: отдавать куски не больше чем N клиентам сразу\n"
            "                    (N-1 тем, кто больше отдаёт нам, + 1 случайному), остальным ERR choked\n",
            prog, DEFAULT_TRACKER_IP, DEFAULT_TRACKER_PORT,
            PIECE_SIZE_MIN, PIECE_SIZE_MAX, PIECE_SIZE_DEFAULT, LOG_FILE, DEFAULT_REANNOUNCE, DEFAULT_POOL);
    exit(1);
}

static int parse_tracker(char *arg, char *ip, size_t ip_max, unsigned short *port) { // -t ip[:порт]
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
    unsigned long piece = PIECE_SIZE_DEFAULT;
    const char *dir = NULL;
    const char *log_path = LOG_FILE;

    int opt; // М1.1: getopt glibc переставляет аргументы
    while ((opt = getopt(argc, argv, "p:t:s:d:l:r:u:U:D:k:j:")) != -1) {
        unsigned long v;
        switch (opt) {
        case 'p':
            if (strcmp(optarg, "0") != 0 && parse_port(optarg, &my_port) < 0) usage(argv[0]);
            break;
        case 't':
            if (parse_tracker(optarg, tip, sizeof tip, &tport) < 0) usage(argv[0]);
            break;
        case 's':
            if (parse_num(optarg, &piece) < 0 || !valid_piece_size(piece)) {
                fprintf(stderr, "Размер куска должен быть от %d до %d байт\n", PIECE_SIZE_MIN, PIECE_SIZE_MAX);
                return 1;
            }
            break;
        case 'd': dir = optarg; break;
        case 'l': log_path = optarg; break;
        case 'r':
            if (parse_num(optarg, &v) < 0 || v < 1 || v > 86400) usage(argv[0]);
            reannounce_sec = (int)v;
            break;
        case 'U': // М2.4
        case 'D':
            if (parse_num(optarg, &v) < 0 || v < 1 || v > 10000000) usage(argv[0]);
            if (opt == 'U') up_rate = (double)v * 1024;
            else down_rate = (double)v * 1024;
            break;
        case 'j': // М3.5
            if (parse_num(optarg, &v) < 0 || v < 1 || v > 64) usage(argv[0]);
            pool_size = (int)v;
            break;
        case 'k': // М3.4
            if (parse_num(optarg, &v) < 0 || v < 1 || v > 1000) usage(argv[0]);
            choke_slots = (int)v;
            break;
        case 'u': // М1.4
            if (parse_num(optarg, &v) < 0 || v < 1 || v > 100000) usage(argv[0]);
            max_clients = (int)v;
            break;
        default:  usage(argv[0]);
        }
    }
    if (argc - optind < 1) usage(argv[0]);
    const char *mode = argv[optind];
    int is_get = (strcmp(mode, "get") == 0);
    int is_dir = (strcmp(mode, "seeddir") == 0); // М2.5
    if (!is_get && !is_dir && strcmp(mode, "seed") != 0) usage(argv[0]);
    int nfiles = argc - optind - 1; // М3.5: get может качать несколько файлов сразу
    if (is_dir ? nfiles != 0 : (nfiles < 1 || (!is_get && nfiles != 1))) usage(argv[0]);
    if (nfiles > MAX_DOWNLOADS) { fprintf(stderr, "Не больше %d файлов за раз\n", MAX_DOWNLOADS); return 1; }
    const char *name = is_dir ? "" : argv[optind + 1];
    for (int i = 2; i <= nfiles; i++)
        if (!valid_name(argv[optind + i])) {
            fprintf(stderr, "Недопустимое имя файла: %s\n", argv[optind + i]);
            return 1;
        }
    if (!is_get && my_port == 0) {
        fprintf(stderr, "Для раздачи нужен свой порт: -p <порт>\n");
        return 1;
    }
    if (!is_dir && !valid_name(name)) {
        fprintf(stderr, "Недопустимое имя файла: %s (буквы, цифры, . _ -, без / и ведущей точки)\n", name);
        return 1;
    }

    my_listen_port = my_port; // М3.4
    if (dir && chdir(dir) < 0) { perror(dir); return 1; } // М1.1: дальше всё относительно каталога

    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) { perror("signal"); return 1; } // запись в закрытый сокет -> EPIPE, а не смерть процесса

    static sigset_t sigs; // М2.2: до запуска потоков - сигнал получит только signal_thread
    sigemptyset(&sigs);
    sigaddset(&sigs, SIGINT);
    sigaddset(&sigs, SIGTERM);
    int rc_mask = pthread_sigmask(SIG_BLOCK, &sigs, NULL);
    if (rc_mask != 0) { fprintf(stderr, "pthread_sigmask: %s\n", strerror(rc_mask)); return 1; }
    pthread_t sig_tid;
    int rc_thr = pthread_create(&sig_tid, NULL, signal_thread, &sigs);
    if (rc_thr != 0) { fprintf(stderr, "pthread_create: %s\n", strerror(rc_thr)); return 1; }
    pthread_detach(sig_tid);

    char tag[32]; // М1.5: порт в метке - различать пиров
    if (my_port) snprintf(tag, sizeof tag, "peer:%hu", my_port);
    else snprintf(tag, sizeof tag, "peer:get");
    if (log_init(log_path, tag) < 0) return 1;

    static char names[MAX_SEED_FILES][NAME_MAX_LEN + 1];
    if (is_get && nfiles > 1) { // М3.5: каждая загрузка - лёгкий поток-координатор, вся сеть - в общем пуле
        struct job jobs[MAX_DOWNLOADS];
        pthread_t tids[MAX_DOWNLOADS];
        for (int i = 0; i < nfiles; i++) {
            jobs[i] = (struct job){ .tip = tip, .tport = tport, .name = argv[optind + 1 + i] };
            if (pthread_create(&tids[i], NULL, job_thread, &jobs[i]) != 0) { log_error("pthread_create: %m"); return 1; }
        }
        int ok = 0;
        for (int i = 0; i < nfiles; i++) {
            pthread_join(tids[i], NULL);
            if (jobs[i].rc == 0) snprintf(names[ok++], sizeof names[0], "%s", jobs[i].name);
        }
        log_info("Скачано файлов: %d из %d", ok, nfiles);
        if (my_port == 0 || ok == 0) return ok == nfiles ? 0 : 1;
        return start_seeding(names, ok, my_port, tip, tport, jobs[0].piece); // с -p - раздаём скачанные
    }

    if (is_get) {
        int seeding = 0; // кусок берём у трекера, а не -s
        int rc = download(tip, tport, name, my_port, &piece, &seeding);
        if (rc == -1) return 1;
        if (seeding) for (;;) pause(); // М3.2: раздача уже идёт - просто ждём
        return 0; // только скачать (my_port == 0)
    }

    int n = 1;
    if (is_dir) {
        n = scan_dir(names, MAX_SEED_FILES, log_path);
        if (n <= 0) { log_error("В каталоге нет файлов для раздачи"); return 1; }
    } else {
        snprintf(names[0], sizeof names[0], "%s", name);
    }
    return start_seeding(names, n, my_port, tip, tport, piece);
}