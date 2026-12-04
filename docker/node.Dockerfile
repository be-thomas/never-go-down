# ngd dev node: everything privileged (netns, nftables, NFQUEUE, WireGuard, conntrackd)
# happens inside this container, never on the developer's machine.
FROM node:24-bookworm-slim AS node

FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      iproute2 nftables wireguard-tools conntrackd conntrack \
      libnetfilter-queue1 libnetfilter-queue-dev libnfnetlink-dev gcc libc6-dev \
      ca-certificates netbase procps iputils-ping tcpdump \
  && rm -rf /var/lib/apt/lists/*
# CRIU 4.3 built from pinned source with ngd's soccr fix (see build-criu.sh); no PPA needed.
RUN apt-get update && apt-get install -y --no-install-recommends util-linux tar zstd \
  && rm -rf /var/lib/apt/lists/*
COPY packages/linux/native/build-criu.sh packages/linux/native/criu-soccr-acked-sndq-head.patch /tmp/criu-build/
RUN apt-get update && /tmp/criu-build/build-criu.sh /usr/sbin/criu && rm -rf /var/lib/apt/lists/* /tmp/criu-build
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY packages/linux/native/ /src/
RUN gcc -O2 -Wall -Wextra -Werror -o /usr/local/bin/ngd-nfq /src/ngd-nfq.c -lnetfilter_queue -lnfnetlink \
 && gcc -O2 -Wall -Wextra -Werror -static -o /usr/local/bin/ngd-exec /src/ngd-exec.c
ENV UV_USE_IO_URING=0
WORKDIR /ngd
