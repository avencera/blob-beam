// N threads read one file in PART-sized parts (claimed from a shared counter), each part into
// its own reused 4 KiB-aligned buffer, with buffered pread (+ optional per-part DONTNEED),
// RWF_DONTCACHE preadv2, or O_DIRECT; prints GB/s
#define _GNU_SOURCE
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>
#ifndef RWF_DONTCACHE
#define RWF_DONTCACHE 0x00000080
#endif
static const char *path; static int mode; static size_t part; static off_t size;
static atomic_long next;
enum { BUF, BUF_DROP, DONTCACHE, DIRECT };
static void *run(void *arg) {
  (void)arg;
  int fd = open(path, O_RDONLY | (mode == DIRECT ? O_DIRECT : 0));
  if (fd < 0) { perror("open"); exit(1); }
  void *buf; if (posix_memalign(&buf, 4096, part)) exit(1);
  memset(buf, 0, part);
  for (;;) {
    long i = atomic_fetch_add(&next, 1);
    off_t off = (off_t)i * part; if (off >= size) break;
    size_t len = part; if (off + (off_t)len > size) len = size - off;
    size_t done = 0;
    while (done < len) {
      size_t slice = len - done > (8u << 20) ? (8u << 20) : len - done;
      ssize_t n;
      if (mode == DONTCACHE) { struct iovec v = {(char *)buf + done, slice}; n = preadv2(fd, &v, 1, off + done, RWF_DONTCACHE); }
      else n = pread(fd, (char *)buf + done, slice, off + done);
      if (n <= 0) { perror("read"); exit(1); }
      done += n;
    }
    if (mode == BUF_DROP) posix_fadvise(fd, off, len, POSIX_FADV_DONTNEED);
  }
  return NULL;
}
int main(int argc, char **argv) {
  path = argv[1]; int threads = atoi(argv[2]); part = strtoul(argv[3], 0, 0) << 20;
  const char *m = argv[4];
  mode = !strcmp(m, "buf") ? BUF : !strcmp(m, "drop") ? BUF_DROP : !strcmp(m, "dontcache") ? DONTCACHE : DIRECT;
  int fd = open(path, O_RDONLY); size = lseek(fd, 0, SEEK_END); posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED); close(fd);
  struct timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
  pthread_t t[512]; for (int i = 0; i < threads; i++) pthread_create(&t[i], 0, run, 0);
  for (int i = 0; i < threads; i++) pthread_join(t[i], 0);
  clock_gettime(CLOCK_MONOTONIC, &b);
  double s = b.tv_sec - a.tv_sec + (b.tv_nsec - a.tv_nsec) / 1e9;
  printf("%-9s threads %3d part %3zu MiB: %.2f GB/s\n", m, threads, part >> 20, size / s / 1e9);
  fd = open(path, O_RDONLY); posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED); close(fd);
  return 0;
}
