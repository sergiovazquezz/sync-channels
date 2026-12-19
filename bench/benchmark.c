#include "benchmark.h"

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DEFAULT_RUNS 5
#define DEFAULT_CAPACITY 2048
#define DEFAULT_MSG_COUNT 10000000

struct timespec time_now(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }

    return now;
}

static int compare_throughput(const void* left, const void* right)
{
    const double a = *(const double*)left;
    const double b = *(const double*)right;

    if (a < b) {
        return -1;
    }
    if (a > b) {
        return 1;
    }
    return 0;
}

static int usage(const char* program)
{
    fprintf(stderr, "Usage: %s {spsc|mpmc} [runs]\n", program);
    return EXIT_FAILURE;
}

int main(int argc, char** argv)
{
    if (argc < 2 || argc > 3) {
        return usage(argv[0]);
    }

    double (*run_once)(size_t capacity, uint64_t msg_count);
    if (strcmp(argv[1], "spsc") == 0) {
        run_once = spsc_run_once;
    } else if (strcmp(argv[1], "mpmc") == 0) {
        run_once = mpmc_run_once;
    } else {
        fprintf(stderr, "Unknown benchmark: %s\n", argv[1]);
        return usage(argv[0]);
    }

    size_t runs = DEFAULT_RUNS;
    double* throughput;

    if (argc == 3) {
        char* end;
        errno = 0;
        uintmax_t count = strtoumax(argv[2], &end, 10);
        if (argv[2][0] < '0' || argv[2][0] > '9' || *end != '\0' ||
            errno == ERANGE || count == 0 ||
            count > SIZE_MAX / sizeof(*throughput)) {
            fprintf(stderr, "Run count must be a positive integer in range\n");
            return usage(argv[0]);
        }
        runs = (size_t)count;
    }

    throughput = malloc(runs * sizeof(*throughput));
    if (!throughput) {
        fprintf(stderr, "Failed to allocate benchmark samples\n");
        return EXIT_FAILURE;
    }

    const size_t capacity = DEFAULT_CAPACITY;
    const uint64_t msg_count = DEFAULT_MSG_COUNT;
    for (size_t i = 0; i < runs; ++i) {
        throughput[i] = run_once(capacity, msg_count);
    }

    qsort(throughput, runs, sizeof(*throughput), compare_throughput);
    const size_t middle = runs / 2;
    double median = throughput[middle];
    if (runs % 2 == 0) {
        median = (throughput[middle - 1] + median) / 2.0;
    }

    printf("runs=%zu capacity=%zu messages/run=%" PRIu64
           " median=%.2f min=%.2f max=%.2f messages/s\n",
           runs, capacity, msg_count, median, throughput[0],
           throughput[runs - 1]);

    free(throughput);

    return EXIT_SUCCESS;
}
