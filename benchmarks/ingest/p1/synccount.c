/*
 * Counts one process's disk-sync calls into the file named by P1_SYNC_COUNTS,
 * as four native uint64: F_FULLFSYNC, F_BARRIERFSYNC, fsync, fdatasync.
 * macOS only, loaded with DYLD_INSERT_LIBRARIES by compare.py. The file is
 * mapped, so the counts survive SIGKILL and can be read while the process runs.
 */
#include <fcntl.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <unistd.h>

extern int fdatasync(int);

static _Atomic uint64_t *counts;

__attribute__((constructor)) static void open_counts(void) {
    const char *path = getenv("P1_SYNC_COUNTS");
    if (!path) return;
    int fd = open(path, O_RDWR | O_CREAT, 0600);
    if (fd < 0) return;
    if (ftruncate(fd, 4 * sizeof(uint64_t)) == 0) {
        void *map = mmap(NULL, 4 * sizeof(uint64_t), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (map != MAP_FAILED) counts = map;
    }
    close(fd);
}

static void add(int slot) {
    if (counts) atomic_fetch_add(&counts[slot], 1);
}

static int counted_fcntl(int fd, int command, ...) {
    va_list args;
    va_start(args, command);
    void *arg = va_arg(args, void *);
    va_end(args);
    if (command == F_FULLFSYNC) add(0);
    if (command == F_BARRIERFSYNC) add(1);
    return fcntl(fd, command, arg);
}

static int counted_fsync(int fd) {
    add(2);
    return fsync(fd);
}

static int counted_fdatasync(int fd) {
    add(3);
    return fdatasync(fd);
}

#define INTERPOSE(replacement, original)                                      \
    __attribute__((used, section("__DATA,__interpose"))) static struct {      \
        const void *new_function;                                             \
        const void *old_function;                                             \
    } interpose_##original = {(const void *)replacement, (const void *)original}

INTERPOSE(counted_fcntl, fcntl);
INTERPOSE(counted_fsync, fsync);
INTERPOSE(counted_fdatasync, fdatasync);
