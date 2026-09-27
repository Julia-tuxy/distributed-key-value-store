# Multi-stage build.
#
#   builder  compiles everything against Debian bookworm's gRPC/Protobuf
#   server   (default) kv_raft_server + kv_admin -- what the StatefulSet runs.
#            Includes iproute2 so `tc netem` can shape a pod's traffic when
#            it's granted NET_ADMIN.
#   tools    client-side binaries (kv_client, kv_benchmark, kv_chaos) plus
#            kubectl, for benchmark / chaos Jobs that run inside the cluster
#            and need to delete pods.
#
#   docker build -t kv-raft:latest .
#   docker build -t kv-raft-tools:latest --target tools .
#
# The old coordinator binaries (kv_server, kv_coordinator) are still built
# so docker-compose.legacy.yml keeps working.

FROM debian:bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential \
      cmake \
      protobuf-compiler \
      protobuf-compiler-grpc \
      libprotobuf-dev \
      libgrpc++-dev \
      libgrpc-dev \
      pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY CMakeLists.txt ./
COPY proto/ proto/
COPY include/ include/
COPY src/ src/
COPY tests/ tests/

RUN cmake -B build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build -j \
    && cd build && ctest --output-on-failure -R storage_test

FROM debian:bookworm-slim AS runtime-base
# Only the shared libraries the binaries link against. Names/versions are
# Debian bookworm-specific.
RUN apt-get update && apt-get install -y --no-install-recommends \
      libprotobuf32 \
      libgrpc++1.51 \
      iproute2 \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

FROM runtime-base AS tools
ARG KUBECTL_VERSION=v1.33.1
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && ARCH="${TARGETARCH:-$(dpkg --print-architecture)}" \
    && curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${ARCH}/kubectl" \
    && curl -fsSLo /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${ARCH}/kubectl.sha256" \
    && echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c - \
    && chmod +x /usr/local/bin/kubectl \
    && apt-get purge -y curl && apt-get autoremove -y && rm -rf /var/lib/apt/lists/* /tmp/kubectl.sha256
COPY --from=builder /src/build/kv_client /src/build/kv_benchmark /src/build/kv_chaos \
                    /src/build/kv_admin /usr/local/bin/

FROM runtime-base AS server
COPY --from=builder /src/build/kv_raft_server /src/build/kv_admin \
                    /src/build/kv_server /src/build/kv_coordinator /usr/local/bin/
EXPOSE 7000 9100
ENTRYPOINT ["kv_raft_server"]
