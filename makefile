# Сборка: make        - всё
#         make clean  - удалить собранное
CC      = gcc
CFLAGS  = -Wall -Wextra -g -pthread
LDLIBS  = -pthread -lcrypto

all: tracker peer

tracker: tracker.o common.o
	$(CC) $^ -o $@ $(LDLIBS)

peer: peer.o common.o
	$(CC) $^ -o $@ $(LDLIBS)

%.o: %.c common.h
	$(CC) $(CFLAGS) -c $< -o $@

clean:
	rm -f *.o tracker peer

.PHONY: all clean