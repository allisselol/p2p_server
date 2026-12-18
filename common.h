#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <sys/types.h>

#define NET_TIMEOUT_SEC 10 // таймаут по умолчанию на чтение/запись
#define LINE_MAX_LEN    512 // максимальная длина строки протокола
#define NAME_MAX_LEN    128 // максимальная длина имени файла
#define HASH_HEX_LEN    64 // SHA-256 в hex = 64 символа
#define PIECE_SIZE_DEFAULT 16384 // размер куска по умолчанию, 16 КБ
#define PIECE_SIZE_MIN     1024 // допустимые размеры куска (М1.1)
#define PIECE_SIZE_MAX     1048576 // 1 МБ

int write_all(int fd, const void *buf, size_t len); // ровно len байт; 0 - ок, -1 - ошибка

int read_all(int fd, void *buf, size_t len); // ровно len байт; 0 - ок, -1 - ошибка, таймаут или обрыв

ssize_t read_line(int fd, char *buf, size_t max); // строка до \n; длина, 0 - соединение закрыто, -1 - ошибка

int set_timeout(int fd, int sec); // SO_RCVTIMEO и SO_SNDTIMEO

int tcp_listen(unsigned short port, int backlog); // socket + bind + listen; fd или -1

int tcp_connect(const char *ip, unsigned short port, int timeout_sec); // connect с таймаутом; fd или -1

int parse_port(const char *s, unsigned short *out); // 1..65535; 0 - ок, -1 - неверно

int valid_name(const char *s); // буквы, цифры, . _ -; без / и ведущей точки

int valid_hash(const char *s); // 64 символа 0-9a-f

int valid_piece_size(unsigned long v); // PIECE_SIZE_MIN..PIECE_SIZE_MAX

int parse_num(const char *s, unsigned long *out); // неотрицательное число; 0 - ок, -1 - неверно

int sha256_file(const char *path, char out[HASH_HEX_LEN + 1]); // SHA-256 файла в hex

int sha256_buf(const void *buf, size_t len, char out[HASH_HEX_LEN + 1]); // SHA-256 буфера в hex

// Метафайл (М2.1): строка "P2PMETA <размер> <кусок> <хеш_файла>", затем по строке хеша на кусок
#define META_LINE (HASH_HEX_LEN + 1) // строка хеша куска с '\n'
#define META_MAX_PIECES (1u << 20) // не больше ~1 млн кусков (метафайл до 65 МБ)

// строит метафайл в памяти и заодно хеш всего файла; 0 - ок, -1 - ошибка
int build_meta(const char *path, unsigned long piece, char **meta, size_t *meta_len,
               char file_hash[HASH_HEX_LEN + 1]);

// проверяет метафайл; возврат - длина первой строки или -1
long meta_check(const char *meta, size_t len, unsigned long size, unsigned long piece,
                const char *file_hash, char *file_hash_out);

// Журнал (М1.5)
#define L_INFO  0
#define L_WARN  1
#define L_ERROR 2
#define L_DEBUG 3 // подробности (каждый кусок) - только в файл, не в терминал

int log_init(const char *path, const char *tag); // открыть журнал; path == NULL - только терминал

// строка "время [УРОВЕНЬ] метка текст" в терминал и файл; %m - текст ошибки errno
void log_msg(int level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

#define log_info(...)  log_msg(L_INFO,  __VA_ARGS__)
#define log_warn(...)  log_msg(L_WARN,  __VA_ARGS__)
#define log_error(...) log_msg(L_ERROR, __VA_ARGS__)
#define log_debug(...) log_msg(L_DEBUG, __VA_ARGS__)

// строка прогресса внизу терминала (М1.2), NULL - убрать
void log_status(const char *text);
int log_is_tty(void);

#endif