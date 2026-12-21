.PHONY: runtest clean

CC = cc
CFLAGS = -std=gnu11 -Wall -Wextra -Wpedantic -g -O1 \
        -fsanitize=address,undefined -fno-omit-frame-pointer
CFLAGS_RELEASE = -std=gnu11 -Wall -Wextra -Wpedantic -O2

CHANNEL_SOURCES = src/channel.c src/ringbuf.c src/spsc_ringbuf.c
CHANNEL_HEADERS = src/channel.h src/ringbuf.h src/spsc_ringbuf.h src/types.h

runtest: bin/channel_tests
	./bin/channel_tests

bin/channel_tests: tests/channel_tests.c $(CHANNEL_SOURCES) $(CHANNEL_HEADERS) Makefile | bin
	$(CC) $(CPPFLAGS) -Isrc $(CFLAGS) -pthread $(LDFLAGS) $(filter %.c,$^) $(LDLIBS) -o $@

bin/bench: bench/benchmark.c bench/spsc_bench.c bench/mpmc_bench.c bench/benchmark.h \
           $(CHANNEL_SOURCES) $(CHANNEL_HEADERS) Makefile | bin
	$(CC) $(CPPFLAGS) -Isrc $(CFLAGS_RELEASE) -pthread $(LDFLAGS) $(filter %.c,$^) $(LDLIBS) -o $@

bin:
	mkdir -p $@

clean:
	$(RM) bin/*
