#ifndef BENCHMARK_WORKLOADS_H
#define BENCHMARK_WORKLOADS_H

unsigned long long benchmark_fib(int n);
int benchmark_file_io_roundtrip(const char* path, int iterations, int chunkSize);

#endif
