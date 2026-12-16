// Общие функции трекера и пира: сеть, проверка данных из сети, SHA-256.
#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define NET_TIMEOUT_SEC 10      // таймаут по умолчанию на чтение/запись
#define LINE_MAX_LEN    512     // максимальная длина строки протокола
#define NAME_MAX_LEN    128     // максимальная длина имени файла
#define HASH_HEX_LEN    64      // SHA-256 в hex = 64 символа
#define PIECE_SIZE_DEFAULT 16384        // размер куска по умолчанию, 16 КБ
#define PIECE_SIZE_MIN     1024         // допустимые размеры куска (М1.1)
#define PIECE_SIZE_MAX     1048576      // 1 МБ

// ---------- сеть ----------
// Записывает ровно len байт (учитывает частичную запись и EINTR).
// Возврат: 0 - всё ушло, -1 - ошибка.
int write_all(int fd, const void *buf, size_t len);

// Читает ровно len байт.
// Возврат: 0 - прочитано, -1 - ошибка, таймаут или собеседник закрыл соединение.
int read_all(int fd, void *buf, size_t len);

// Читает одну строку до '\n' (сам '\n' не сохраняется, строка завершается '\0').
// Возврат: длина строки, 0 - соединение закрыто до начала строки,
// -1 - ошибка, таймаут или строка длиннее max-1.
ssize_t read_line(int fd, char *buf, size_t max);

// Ставит таймаут на чтение и запись (SO_RCVTIMEO / SO_SNDTIMEO).
int set_timeout(int fd, int sec);

// Создаёт слушающий TCP-сокет на порту (0.0.0.0). Возврат: fd или -1.
int tcp_listen(unsigned short port, int backlog);

// Подключается к ip:port с таймаутом. Возврат: fd или -1.
int tcp_connect(const char *ip, unsigned short port, int timeout_sec);

// Разбирает строку в номер порта 1..65535. Возврат: 0 - ок, -1 - неверно.
int parse_port(const char *s, unsigned short *out);

// ---------- проверка значений из сети ----------
// Имя файла: только буквы, цифры, '.', '_', '-', без ведущей точки и без '/'.
// Возврат: 1 - допустимо, 0 - нет.
int valid_name(const char *s);

// Хеш: ровно 64 символа 0-9a-f. Возврат: 1 - допустимо, 0 - нет.
int valid_hash(const char *s);

// Размер куска в пределах PIECE_SIZE_MIN..PIECE_SIZE_MAX. Возврат: 1 - допустимо, 0 - нет.
int valid_piece_size(uint64_t v);

// Разбирает неотрицательное число (размер, номер куска). Возврат: 0 - ок, -1 - неверно.
int parse_u64(const char *s, uint64_t *out);

// ---------- SHA-256 (libcrypto) ----------
// Считает SHA-256 файла и пишет его в hex (64 символа + '\0') в out.
// Возврат: 0 - ок, -1 - ошибка.
int sha256_file(const char *path, char out[HASH_HEX_LEN + 1]);

// SHA-256 буфера в hex. Возврат: 0 - ок, -1 - ошибка.
int sha256_buf(const void *buf, size_t len, char out[HASH_HEX_LEN + 1]);

// ---------- метафайл: хеш каждого куска (М2.1) ----------
// Формат (текст):
//   P2PMETA <размер_файла> <размер_куска> <sha256_файла>\n
//   <sha256 куска 0>\n
//   <sha256 куска 1>\n ...
#define META_LINE (HASH_HEX_LEN + 1)            // строка хеша куска с '\n'
#define META_MAX_PIECES (1u << 20)              // не больше ~1 млн кусков (метафайл до 65 МБ)

// Читает файл один раз и строит его метафайл в памяти (*meta - через malloc),
// заодно считает хеш всего файла в file_hash. Возврат: 0 - ок, -1 - ошибка.
int build_meta(const char *path, uint64_t piece, char **meta, size_t *meta_len,
               char file_hash[HASH_HEX_LEN + 1]);

// Проверяет, что метафайл правильный и относится к файлу с таким размером,
// размером куска и хешем (file_hash == NULL - хеш не сверять; тогда он
// копируется в file_hash_out, если тот не NULL).
// Возврат: длина первой строки (с '\n') или -1, если метафайл неверный.
long meta_check(const char *meta, size_t len, uint64_t size, uint64_t piece,
                const char *file_hash, char *file_hash_out);

// ---------- журнал (М1.5) ----------
#define L_INFO  0
#define L_WARN  1
#define L_ERROR 2
#define L_DEBUG 3               // подробности (каждый кусок) - только в файл, не в терминал

// Открывает файл журнала (дописывание в конец) и задаёт метку программы,
// например "tracker:9000" или "peer:7001". path == NULL - только терминал.
// Возврат: 0 - ок, -1 - не удалось открыть файл.
int log_init(const char *path, const char *tag);

// Пишет строку "дата время.мс [УРОВЕНЬ] метка сообщение" в терминал и в файл.
// Формат как у printf; %m - текст ошибки из errno (как perror).
void log_msg(int level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

#define log_info(...)  log_msg(L_INFO,  __VA_ARGS__)
#define log_warn(...)  log_msg(L_WARN,  __VA_ARGS__)
#define log_error(...) log_msg(L_ERROR, __VA_ARGS__)
#define log_debug(...) log_msg(L_DEBUG, __VA_ARGS__)

// Строка состояния внизу терминала (прогресс, М1.2): перерисовывается на месте
// через '\r'. Обычные сообщения журнала печатаются над ней. text == NULL - убрать.
// Работает, только если stderr - терминал (log_is_tty).
void log_status(const char *text);
int log_is_tty(void);

#endif
