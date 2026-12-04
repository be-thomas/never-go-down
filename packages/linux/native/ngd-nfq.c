// ngd-nfq: userspace NFQUEUE holder for strict T0 -> T1 output commit.
//
// Binds one NFQUEUE (one per workload, inside ngd-gw-ns) and holds every packet
// until the agent releases it. Line protocol over stdio (the agent is the only client):
//
//   stdout  R <queue>                     bound and ready
//           P <id> <mark> <len> <flags>   a packet was queued (ids increase monotonically per queue);
//                                         len = TCP payload bytes (-1: not TCP / unknown), flags = TCP flags
//           E <message>        fatal error (process exits non-zero afterwards)
//   stdin   A <id>             NF_ACCEPT every queued packet with packet id <= <id>  (acceptBatch)
//           D                  NF_DROP every queued packet                         (dropAll)
//           Q / EOF            exit; the kernel drops whatever is still queued
//
// Fail-closed: if this process dies, the kernel drops the queued packets and, because
// the nft rule has no `bypass`, new packets are dropped too (TCP retransmits later).

#include <errno.h>
// glibc networking headers must precede the kernel UAPI ones (linux/in.h redefinitions).
#include <arpa/inet.h>
#include <netinet/in.h>
#include <linux/netfilter.h>
#include <libnetfilter_queue/libnetfilter_queue.h>
#include <poll.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#ifndef SOL_NETLINK
#define SOL_NETLINK 270
#endif
#ifndef NETLINK_NO_ENOBUFS
#define NETLINK_NO_ENOBUFS 5
#endif

static uint32_t max_seen = 0;
static int have_seen = 0;

static int on_packet(struct nfq_q_handle *qh, struct nfgenmsg *msg, struct nfq_data *nfa, void *data) {
  (void)qh; (void)msg; (void)data;
  struct nfqnl_msg_packet_hdr *ph = nfq_get_msg_packet_hdr(nfa);
  if (!ph) return 0;
  uint32_t id = ntohl(ph->packet_id);
  max_seen = id;
  have_seen = 1;
  // Classify (IPv4/TCP only): the agent lets bare ACKs ride along with the next checkpoint
  // instead of triggering one (they stay held either way).
  long len = -1;
  int flags = 0;
  unsigned char *p = NULL;
  int n = nfq_get_payload(nfa, &p);
  if (n >= 20 && (p[0] >> 4) == 4) {
    int ihl = (p[0] & 0x0f) * 4;
    int tot = (p[2] << 8) | p[3];
    if (p[9] == 6 && n >= ihl + 14) {
      int doff = (p[ihl + 12] >> 4) * 4;
      flags = p[ihl + 13];
      len = tot == 0 ? 65536 : (long)tot - ihl - doff; // tot == 0: GSO super-packet, has data
      if (len < 0) len = -1;
    }
  }
  printf("P %u %u %ld %d\n", id, nfq_get_nfmark(nfa), len, flags);
  return 0;
}

static void die(const char *what) {
  printf("E %s: %s\n", what, strerror(errno));
  fflush(stdout);
  exit(2);
}

int main(int argc, char **argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: ngd-nfq <queue-num>\n");
    return 64;
  }
  setvbuf(stdout, NULL, _IOFBF, 1 << 16);
  int qnum = atoi(argv[1]);

  struct nfq_handle *h = nfq_open();
  if (!h) die("nfq_open");
  struct nfq_q_handle *qh = nfq_create_queue(h, (uint16_t)qnum, &on_packet, NULL);
  if (!qh) die("nfq_create_queue (queue already bound?)");
  // Headers only (IPv4 options + TCP header fit in 80 bytes): never the payload.
  if (nfq_set_mode(qh, NFQNL_COPY_PACKET, 80) < 0) die("nfq_set_mode");
  if (nfq_set_queue_maxlen(qh, 65536) < 0) die("nfq_set_queue_maxlen");
  // Keep GSO super-packets intact (fewer verdicts, no forced segmentation).
  nfq_set_queue_flags(qh, NFQA_CFG_F_GSO, NFQA_CFG_F_GSO);

  int fd = nfq_fd(h);
  nfnl_rcvbufsiz(nfq_nfnlh(h), 8 << 20);
  int one = 1;
  setsockopt(fd, SOL_NETLINK, NETLINK_NO_ENOBUFS, &one, sizeof(one));

  printf("R %d\n", qnum);
  fflush(stdout);

  char buf[65536] __attribute__((aligned));
  char line[128];
  size_t llen = 0;
  struct pollfd pfd[2] = { { .fd = fd, .events = POLLIN }, { .fd = 0, .events = POLLIN } };

  for (;;) {
    if (poll(pfd, 2, -1) < 0) {
      if (errno == EINTR) continue;
      die("poll");
    }
    if (pfd[0].revents & POLLIN) {
      // Drain everything that is ready, then flush once.
      for (;;) {
        ssize_t n = recv(fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n < 0) {
          if (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS) break;
          die("recv");
        }
        nfq_handle_packet(h, buf, (int)n);
      }
      fflush(stdout);
    }
    if (pfd[1].revents & (POLLIN | POLLHUP)) {
      ssize_t n = read(0, line + llen, sizeof(line) - 1 - llen);
      if (n <= 0) break; // EOF: agent gone -> exit, kernel drops queued packets
      llen += (size_t)n;
      line[llen] = 0;
      char *nl;
      while ((nl = memchr(line, '\n', llen)) != NULL) {
        *nl = 0;
        if (line[0] == 'A') {
          uint32_t id = (uint32_t)strtoul(line + 2, NULL, 10);
          if (nfq_set_verdict_batch(qh, id, NF_ACCEPT) < 0) die("verdict accept");
        } else if (line[0] == 'D') {
          if (have_seen && nfq_set_verdict_batch(qh, max_seen, NF_DROP) < 0) die("verdict drop");
        } else if (line[0] == 'Q') {
          goto out;
        }
        size_t used = (size_t)(nl - line) + 1;
        memmove(line, nl + 1, llen - used);
        llen -= used;
        line[llen] = 0;
      }
      if (llen >= sizeof(line) - 1) llen = 0; // garbage line; discard
    }
  }
out:
  nfq_destroy_queue(qh);
  nfq_close(h);
  return 0;
}
