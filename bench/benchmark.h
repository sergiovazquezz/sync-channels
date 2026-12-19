#ifndef BENCHMARK_H
#define BENCHMARK_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>

struct timespec time_now(void);
double spsc_run_once(size_t capacity, uint64_t msg_count);
double mpmc_run_once(size_t capacity, uint64_t msg_count);

#endif
