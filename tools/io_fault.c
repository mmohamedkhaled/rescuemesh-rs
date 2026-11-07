/* Linux-only, process-scoped storage error injection. Never fills a real disk.
 * LD_PRELOAD affects only the explicitly launched test processes. A gate file
 * enables faults for file descriptors beneath RM_IO_FAULT_ROOT whose path
 * contains RM_IO_FAULT_FILE. Raw syscall logging proves the fault was delivered.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

static int injected(int fd, const char *operation) {
    const char *root = getenv("RM_IO_FAULT_ROOT");
    const char *gate = getenv("RM_IO_FAULT_GATE");
    const char *needle = getenv("RM_IO_FAULT_FILE");
    const char *mode = getenv("RM_IO_FAULT_OP");
    if (!root || !gate || !needle || !mode || strcmp(mode, operation)) return 0;
    struct stat info;
    if (stat(gate, &info)) return 0;
    char link[64], path[4096];
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    ssize_t size = readlink(link, path, sizeof(path)-1);
    if (size < 0) return 0;
    path[size] = 0;
    size_t n = strlen(root);
    if (strncmp(path, root, n) || path[n] != '/' || !strstr(path+n+1, needle)) return 0;
    const char *error = getenv("RM_IO_FAULT_ERRNO");
    int code = error && !strcmp(error, "ENOSPC") ? ENOSPC : EIO;
    const char *log = getenv("RM_IO_FAULT_LOG");
    if (log) {
        int out = (int)syscall(SYS_openat, AT_FDCWD, log, O_WRONLY|O_CREAT|O_APPEND, 0600);
        if (out >= 0) {
            char event[512];
            int length = snprintf(event, sizeof(event), "{\"pid\":%ld,\"operation\":\"%s\",\"errno\":%d,\"fd\":%d}\n", (long)getpid(), operation, code, fd);
            if (length > 0 && length < (int)sizeof(event)) (void)syscall(SYS_write, out, event, (size_t)length);
            (void)syscall(SYS_close, out);
        }
    }
    errno = code;
    return 1;
}

ssize_t write(int fd, const void *buf, size_t count) {
    if (injected(fd, "write")) return -1;
    ssize_t (*original)(int,const void*,size_t) = dlsym(RTLD_NEXT, "write");
    return original(fd, buf, count);
}
ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset) {
    if (injected(fd, "write")) return -1;
    ssize_t (*original)(int,const void*,size_t,off_t) = dlsym(RTLD_NEXT, "pwrite");
    return original(fd, buf, count, offset);
}
int fsync(int fd) {
    if (injected(fd, "sync")) return -1;
    int (*original)(int) = dlsym(RTLD_NEXT, "fsync");
    return original(fd);
}
int fdatasync(int fd) {
    if (injected(fd, "sync")) return -1;
    int (*original)(int) = dlsym(RTLD_NEXT, "fdatasync");
    return original(fd);
}
