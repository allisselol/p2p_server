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
#define PIECE_SIZE      16384   // размер куска, 16 КБ (последний может быть короче)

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

// Разбирает неотрицательное число (размер, номер куска). Возврат: 0 - ок, -1 - неверно.
int parse_u64(const char *s, uint64_t *out);

// ---------- SHA-256 (libcrypto) ----------
// Считает SHA-256 файла и пишет его в hex (64 символа + '\0') в out.
// Возврат: 0 - ок, -1 - ошибка.
int sha256_file(const char *path, char out[HASH_HEX_LEN + 1]);

#endif
