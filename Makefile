.PHONY: test bench clean

CC = cc
CFLAGS = -std=gnu11 -Wall -Wextra -Wpedantic -g -O1 \
        -fsanitize=address,undefined -fno-omit-frame-pointer
CFLAGS_RELEASE = -std=gnu11 -Wall -Wextra -Wpedantic -O2

CHANNEL_SOURCES = src/channel.c src/ringbuf.c
CHANNEL_HEADERS = src/channel.h src/ringbuf.h src/types.h

test: tests/channel_tests
	./tests/channel_tests

bench: bench/channel_bench
	./bench/channel_bench

tests/channel_tests: tests/channel_tests.c $(CHANNEL_SOURCES) $(CHANNEL_HEADERS) Makefile
	$(CC) $(CPPFLAGS) -Isrc $(CFLAGS) -pthread $(LDFLAGS) $(filter %.c,$^) $(LDLIBS) -o $@

bench/channel_bench: bench/channel_bench.c $(CHANNEL_SOURCES) $(CHANNEL_HEADERS) Makefile
	$(CC) $(CPPFLAGS) -Isrc $(CFLAGS_RELEASE) -pthread $(LDFLAGS) $(filter %.c,$^) $(LDLIBS) -o $@

clean:
	$(RM) tests/channel_tests bench/channel_bench
