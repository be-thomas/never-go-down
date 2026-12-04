// ngd-exec: launches an unmodified workload in a checkpointable shape.
//
//   ngd-exec --pidfile <file> [--allow-io-uring] -- <cmd> [args...]
//
//  * new PID namespace (the workload is PID 1 inside it), so `criu restore` on another node can
//    never collide with PIDs already in use there;
//  * new session (setsid), no controlling terminal (no --shell-job needed);
//  * seccomp filter that makes io_uring_setup/enter/register fail with ENOSYS. CRIU cannot dump
//    io_uring, and runtimes such as libuv (Node.js) create rings unconditionally but fall back to
//    epoll when the syscall is unavailable. The filter is inherited by every child and preserved
//    by CRIU across dump/restore;
//  * writes the workload's host PID to --pidfile, then waits for it and exits with its status.

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/audit.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <sched.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#ifndef __NR_io_uring_setup
#define __NR_io_uring_setup 425
#endif
#ifndef __NR_io_uring_enter
#define __NR_io_uring_enter 426
#endif
#ifndef __NR_io_uring_register
#define __NR_io_uring_register 427
#endif

#if defined(__x86_64__)
#define NGD_AUDIT_ARCH AUDIT_ARCH_X86_64
#elif defined(__aarch64__)
#define NGD_AUDIT_ARCH AUDIT_ARCH_AARCH64
#else
#error "unsupported architecture"
#endif

static int deny_io_uring(void) {
  struct sock_filter f[] = {
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, arch)),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, NGD_AUDIT_ARCH, 1, 0),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW), // foreign ABI: leave alone
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_io_uring_setup, 3, 0),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_io_uring_enter, 2, 0),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_io_uring_register, 1, 0),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | (ENOSYS & SECCOMP_RET_DATA)),
  };
  struct sock_fprog prog = { .len = (unsigned short)(sizeof(f) / sizeof(f[0])), .filter = f };
  if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0) return -1;
  return prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &prog, 0, 0);
}

int main(int argc, char **argv) {
  const char *pidfile = NULL;
  int allow_uring = 0;
  int i = 1;
  for (; i < argc; i++) {
    if (!strcmp(argv[i], "--pidfile") && i + 1 < argc) pidfile = argv[++i];
    else if (!strcmp(argv[i], "--allow-io-uring")) allow_uring = 1;
    else if (!strcmp(argv[i], "--")) { i++; break; }
    else break;
  }
  if (i >= argc) {
    fprintf(stderr, "usage: ngd-exec --pidfile <file> [--allow-io-uring] -- <cmd> [args...]\n");
    return 64;
  }
  if (unshare(CLONE_NEWPID) < 0) { perror("ngd-exec: unshare(CLONE_NEWPID)"); return 71; }
  pid_t child = fork();
  if (child < 0) { perror("ngd-exec: fork"); return 71; }
  if (child == 0) {
    setsid();
    if (!allow_uring && deny_io_uring() < 0) { perror("ngd-exec: seccomp"); _exit(71); }
    execvp(argv[i], &argv[i]);
    perror("ngd-exec: execvp");
    _exit(127);
  }
  if (pidfile) {
    char tmp[4096];
    snprintf(tmp, sizeof(tmp), "%s.tmp", pidfile);
    FILE *f = fopen(tmp, "w");
    if (!f || fprintf(f, "%d\n", (int)child) < 0 || fclose(f) != 0 || rename(tmp, pidfile) < 0) {
      perror("ngd-exec: pidfile");
      kill(child, SIGKILL);
      return 71;
    }
  }
  int status = 0;
  while (waitpid(child, &status, 0) < 0) {
    if (errno != EINTR) return 71;
  }
  if (WIFEXITED(status)) return WEXITSTATUS(status);
  return 128 + WTERMSIG(status);
}
