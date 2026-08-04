#include "benchmark_workloads.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

unsigned long long benchmark_fib(int n){
    if (n <= 0) {
        return 0;
    }
    if (n == 1) {
        return 1;
    }

    unsigned long long prev = 0;
    unsigned long long curr = 1;
    for (int i = 2; i <= n; i++) {
        unsigned long long next = prev + curr;
        prev = curr;
        curr = next;
    }
    return curr;
}

int benchmark_file_io_roundtrip(const char* path, int iterations, int chunkSize){
    FILE* file = NULL;
    char* buffer = NULL;
    int result = -1;

    if (path == NULL || iterations <= 0 || chunkSize <= 0) {
        return -1;
    }

    buffer = malloc((size_t)chunkSize);
    if (buffer == NULL) {
        return -1;
    }

    memset(buffer, 0x5a, (size_t)chunkSize);

    file = fopen(path, "wb");
    if (file == NULL) {
        goto cleanup;
    }

    for (int i = 0; i < iterations; i++) {
        if (fwrite(buffer, 1u, (size_t)chunkSize, file) != (size_t)chunkSize) {
            goto cleanup;
        }
    }

    if (fclose(file) != 0) {
        file = NULL;
        goto cleanup;
    }
    file = NULL;

    file = fopen(path, "rb");
    if (file == NULL) {
        goto cleanup;
    }

    for (int i = 0; i < iterations; i++) {
        size_t readCount = fread(buffer, 1u, (size_t)chunkSize, file);
        if (readCount != (size_t)chunkSize) {
            goto cleanup;
        }
    }

    result = 0;
    (void)unlink(path);

cleanup:
    if (file != NULL) {
        fclose(file);
    }
    free(buffer);
    return result;
}
