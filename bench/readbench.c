// N threads read one file in PART-sized parts (claimed from a shared counter), each part into
// its own reused 4 KiB-aligned buffer, with buffered pread (+ optional per-part DONTNEED),
// RWF_DONTCACHE preadv2, or O_DIRECT; prints GB/s
//
// Linux only. Usage: readbench FILE THREADS PART_MIB buf|drop|dontcache|direct
// The file is synced and dropped from the page cache before the run; that drop is advice, so a
// file with pages another process holds dirty or mapped may not start cold. Direct reads round
// each request up to 4 KiB, which covers the logical block size of common disks.
#define _GNU_SOURCE
#include <errno.h>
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
#define ALIGN 4096
#define MAX_THREADS 512
#define SLICE (8u << 20)
static const char *path; static int mode; static size_t part; static off_t size;
static atomic_long next;
enum { BUF, BUF_DROP, DONTCACHE, DIRECT };
static const char *const modes[] = {"buf", "drop", "dontcache", "direct"};

static void die(const char *what) { perror(what); exit(1); }

static void *run(void *arg) {
  (void)arg;
  int fd = open(path, O_RDONLY | (mode == DIRECT ? O_DIRECT : 0));
  if (fd < 0) die("open");
  // a direct tail reads whole blocks past the end, so the buffer holds one more block
  size_t cap = part + ALIGN;
  void *buf; if (posix_memalign(&buf, ALIGN, cap)) { fputs("posix_memalign failed\n", stderr); exit(1); }
  memset(buf, 0, cap);
  for (;;) {
    long i = atomic_fetch_add(&next, 1);
    off_t off = (off_t)i * part; if (off >= size) break;
    size_t len = part; if (off + (off_t)len > size) len = size - off;
    size_t done = 0;
    while (done < len) {
      size_t slice = len - done > SLICE ? SLICE : len - done;
      if (mode == DIRECT) slice = (slice + ALIGN - 1) / ALIGN * ALIGN;
      ssize_t n;
      if (mode == DONTCACHE) { struct iovec v = {(char *)buf + done, slice}; n = preadv2(fd, &v, 1, off + done, RWF_DONTCACHE); }
      else n = pread(fd, (char *)buf + done, slice, off + done);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) die("read");
      done += n;
      // a short read is the end of the file
      if ((size_t)n < slice) break;
    }
    if (done < len) { fprintf(stderr, "short read at %lld\n", (long long)off); exit(1); }
    if (mode == BUF_DROP) posix_fadvise(fd, off, len, POSIX_FADV_DONTNEED);
  }
  close(fd);
  free(buf);
  return NULL;
}

static long parse(const char *arg, long min, long max, const char *name) {
  char *end; errno = 0;
  long value = strtol(arg, &end, 10);
  if (errno || end == arg || *end || value < min || value > max) {
    fprintf(stderr, "%s must be an integer from %ld to %ld\n", name, min, max); exit(2);
  }
  return value;
}

static void drop_cache(void) {
  int fd = open(path, O_RDONLY); if (fd < 0) die("open");
  if (fsync(fd)) die("fsync");
  int err = posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
  if (err) { errno = err; die("posix_fadvise"); }
  close(fd);
}

int main(int argc, char **argv) {
  if (argc != 5) { fprintf(stderr, "usage: %s FILE THREADS PART_MIB buf|drop|dontcache|direct\n", argv[0]); return 2; }
  path = argv[1];
  int threads = (int)parse(argv[2], 1, MAX_THREADS, "THREADS");
  part = (size_t)parse(argv[3], 1, 4096, "PART_MIB") << 20;
  mode = -1;
  for (int m = 0; m < 4; m++) if (!strcmp(argv[4], modes[m])) mode = m;
  if (mode < 0) { fprintf(stderr, "unknown mode %s\n", argv[4]); return 2; }
  int fd = open(path, O_RDONLY); if (fd < 0) die("open");
  size = lseek(fd, 0, SEEK_END); if (size < 0) die("lseek");
  close(fd);
  drop_cache();
  struct timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a);
  pthread_t t[MAX_THREADS];
  for (int i = 0; i < threads; i++) {
    int err = pthread_create(&t[i], 0, run, 0);
    // a run with fewer threads than asked would be mislabeled, so none is reported
    if (err) { errno = err; die("pthread_create"); }
  }
  for (int i = 0; i < threads; i++) {
    int err = pthread_join(t[i], 0);
    if (err) { errno = err; die("pthread_join"); }
  }
  clock_gettime(CLOCK_MONOTONIC, &b);
  double s = b.tv_sec - a.tv_sec + (b.tv_nsec - a.tv_nsec) / 1e9;
  printf("%-9s threads %3d part %3zu MiB: %.2f GB/s\n", modes[mode], threads, part >> 20, size / s / 1e9);
  drop_cache();
  return 0;
}
