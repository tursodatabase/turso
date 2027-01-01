/*
 * A library that fails calls of the C library, for a process that loads it
 * with LD_PRELOAD.
 *
 * The library fails no call until the process arms it. The process finds
 * the functions `stress_faults_arm`, `stress_faults_disarm` and
 * `stress_faults_injected` with dlsym(), and it calls
 * `stress_faults_arm` with a kind of fault and a number of calls. The
 * library then fails that number of calls, and after that it fails no call
 * again. Thus a process that arms the library and then does nothing more
 * does not keep the faults.
 */

#define _GNU_SOURCE
#include <sys/uio.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdlib.h>
#include <unistd.h>
#include <dlfcn.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <stdint.h>

/* The kinds of fault. The numbers are part of the interface. */
enum fault_kind {
	/* A write that succeeds and writes only a part of its bytes. */
	FAULT_SHORT_WRITE = 0,
	/* A write, a sync or a truncate that fails with ENOSPC. */
	FAULT_NO_SPACE = 1,
	/* A write, a sync or a truncate that fails with EIO. */
	FAULT_IO_ERROR = 2,
	FAULT_KINDS,
};

/* The number of calls that the library must fail, for each kind. */
static atomic_long armed[FAULT_KINDS];

/* The number of calls that the library failed since the process started. */
static atomic_uint_fast64_t injected;

/* The state of the generator that selects the size of a short write. */
static atomic_uint_fast64_t random_state;

/* Take one armed fault of a kind. Give false if no fault is armed. */
static bool take(enum fault_kind kind)
{
	long left = atomic_load(&armed[kind]);
	while (left > 0) {
		if (atomic_compare_exchange_weak(&armed[kind], &left, left - 1)) {
			atomic_fetch_add(&injected, 1);
			return true;
		}
	}
	return false;
}

/* Give the next random number (the splitmix64 generator). */
static uint64_t next_random(void)
{
	uint64_t z = atomic_fetch_add(&random_state, 0x9E3779B97F4A7C15ULL) + 0x9E3779B97F4A7C15ULL;
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
	z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
	return z ^ (z >> 31);
}

/* Fail the call with an error, if a fault with an error is armed. */
static bool inject_error(const char *call)
{
	if (take(FAULT_NO_SPACE)) {
		fprintf(stderr, "stress-faults: %s fails with ENOSPC\n", call);
		errno = ENOSPC;
		return true;
	}
	if (take(FAULT_IO_ERROR)) {
		fprintf(stderr, "stress-faults: %s fails with EIO\n", call);
		errno = EIO;
		return true;
	}
	return false;
}

/*
 * Fail the next `count` calls with a fault of the kind `kind`. A call
 * replaces the number of an earlier call for the same kind. `seed` selects
 * the sizes of the short writes.
 */
void stress_faults_arm(int kind, uint32_t count, uint64_t seed)
{
	if (kind < 0 || kind >= FAULT_KINDS) {
		return;
	}
	atomic_store(&random_state, seed);
	atomic_store(&armed[kind], count);
}

/* Fail no more calls, until the next call of `stress_faults_arm`. */
void stress_faults_disarm(void)
{
	for (int kind = 0; kind < FAULT_KINDS; kind++) {
		atomic_store(&armed[kind], 0);
	}
}

/* Give the number of calls that the library failed. */
uint64_t stress_faults_injected(void)
{
	return atomic_load(&injected);
}

static ssize_t (*libc_pwrite) (int, const void *, size_t, off_t);

ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset)
{
	if (libc_pwrite == NULL) {
		libc_pwrite = dlsym(RTLD_NEXT, "pwrite");
	}

	if (count > 1 && take(FAULT_SHORT_WRITE)) {
		size_t short_count = 1 + (size_t)(next_random() % (count - 1));
		fprintf(stderr, "stress-faults: pwrite writes %zu of %zu bytes\n", short_count, count);
		return libc_pwrite(fd, buf, short_count, offset);
	}

	if (inject_error("pwrite")) {
		return -1;
	}
	return libc_pwrite(fd, buf, count, offset);
}

static ssize_t (*libc_pwritev) (int, const struct iovec *, int, off_t);

/* Give the number of bytes of the buffers, or SIZE_MAX if it is too large. */
static size_t total_length(const struct iovec *iov, int iovcnt)
{
	size_t total = 0;
	for (int i = 0; i < iovcnt; ++i) {
		size_t len = iov[i].iov_len;
		if (len > SIZE_MAX - total) {
			return SIZE_MAX;
		}
		total += len;
	}
	return total;
}

ssize_t pwritev(int fd, const struct iovec *iov, int iovcnt, off_t offset)
{
	if (libc_pwritev == NULL) {
		libc_pwritev = dlsym(RTLD_NEXT, "pwritev");
	}

	/* If no vectors or invalid count, forward directly. */
	if (iov == NULL || iovcnt <= 0) {
		return libc_pwritev(fd, iov, iovcnt, offset);
	}

	size_t total = total_length(iov, iovcnt);
	/* A short write has a meaning only for more than one byte. */
	if (total > 1 && take(FAULT_SHORT_WRITE)) {
		struct iovec iov_copy[iovcnt];
		memcpy(iov_copy, iov, sizeof(struct iovec) * iovcnt);

		/* Choose cutoff in [1, total-1] */
		size_t cutoff = 1 + (size_t)(next_random() % (total - 1));
		size_t remaining = cutoff;

		/*
		 * Walk iov_copy and reduce lengths to exactly match cutoff.
		 * After the cutoff is satisfied, following iov entries get a
		 * length of 0.
		 */
		for (int i = 0; i < iovcnt; ++i) {
			size_t len = iov_copy[i].iov_len;
			if (len <= remaining) {
				remaining -= len;
			} else {
				iov_copy[i].iov_len = remaining;
				remaining = 0;
			}
		}

		/* Do not pass the zero-length iovecs at the end. */
		int new_iovcnt = iovcnt;
		while (new_iovcnt > 0 && iov_copy[new_iovcnt - 1].iov_len == 0) {
			new_iovcnt--;
		}
		fprintf(stderr, "stress-faults: pwritev writes %zu of %zu bytes\n", cutoff, total);
		return libc_pwritev(fd, iov_copy, new_iovcnt, offset);
	}

	if (inject_error("pwritev")) {
		return -1;
	}
	return libc_pwritev(fd, iov, iovcnt, offset);
}

static int (*libc_fsync) (int);

int fsync(int fd)
{
	if (libc_fsync == NULL) {
		libc_fsync = dlsym(RTLD_NEXT, "fsync");
	}
	if (inject_error("fsync")) {
		return -1;
	}
	return libc_fsync(fd);
}

static int (*libc_ftruncate) (int, off_t);

int ftruncate(int fd, off_t length)
{
	if (libc_ftruncate == NULL) {
		libc_ftruncate = dlsym(RTLD_NEXT, "ftruncate");
	}
	if (inject_error("ftruncate")) {
		return -1;
	}
	return libc_ftruncate(fd, length);
}

static int (*libc_ftruncate64) (int, off64_t);

int ftruncate64(int fd, off64_t length)
{
	if (libc_ftruncate64 == NULL) {
		libc_ftruncate64 = dlsym(RTLD_NEXT, "ftruncate64");
	}
	if (inject_error("ftruncate64")) {
		return -1;
	}
	return libc_ftruncate64(fd, length);
}
