CC = gcc
CFLAGS = -Wall -Wextra -O2
DFLAGS = -g -DDEBUG

.PHONY: all clean
all: server

server: server.c server.h
	$(CC) $(CFLAGS) server.c -o server
dbg: server.c server.h
	$(CC) $(CFLAGS) $(DFLAGS) server.c -o server
clean:
	rm -f server

