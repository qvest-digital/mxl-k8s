# mxl-fabrics-gateway: cgo binary linking libmxl + libmxl-fabrics
# (via github.com/qvest-digital/go-mxl/fabrics). Builds in go-mxl's
# published builder image and ships in its runtime image so libmxl,
# libmxl-fabrics, and libfabric are already in place.
# Build context: repo root.

# renovate: datasource=docker depName=ghcr.io/qvest-digital/go-mxl-builder
ARG GO_MXL_TAG=1.1.0-rc.15

FROM ghcr.io/qvest-digital/go-mxl-builder:${GO_MXL_TAG} AS builder
WORKDIR /workspace
# The api module carries the repository's LICENSE.
COPY LICENSE ./
COPY api/ api/
COPY gateway/ gateway/
COPY hack/build-libmxl-monitoring.sh hack/save-go-licenses.sh hack/
WORKDIR /workspace/gateway
ENV GOWORK=off
# libmxl-monitoring's static libraries are built from the module
# directory gateway/go.mod pins, so they match its Go binding.
RUN git config --global --add safe.directory '*' && \
    go mod download && \
    ../hack/build-libmxl-monitoring.sh /opt/libmxl-monitoring && \
    CGO_LDFLAGS="${CGO_LDFLAGS:+$CGO_LDFLAGS }-L/opt/libmxl-monitoring" go build -trimpath -ldflags="-s -w" -o /out/mxl-fabrics-gateway ./cmd/mxl-fabrics-gateway && \
    ../hack/save-go-licenses.sh /out/licenses /out/mxl-fabrics-gateway

FROM ghcr.io/qvest-digital/go-mxl-runtime:${GO_MXL_TAG}
# Changes daily so the package layer below picks up distribution security
# fixes.
ARG PKG_REFRESH
# Each check fails the build below the version that fixes a published
# CVE in that package.
ARG ZSTD_MIN=1.5.7+dfsg-1+deb13u1
ARG OPENSSL_MIN=3.5.10-1~deb13u1
ARG LIBC_MIN=2.41-12+deb13u6
ARG SHADOW_MIN=1:4.17.4-2+deb13u1
RUN apt-get update && \
    apt-get install -y --no-install-recommends --only-upgrade libzstd1 \
        openssl libssl3t64 openssl-provider-legacy libc6 libc-bin \
        passwd login.defs && \
    check() { v=$(dpkg-query -W -f='${Version}' "$1") && \
        { dpkg --compare-versions "$v" ge "$2" || \
          { echo "$1 $v is below $2" >&2; exit 1; }; }; } && \
    check libzstd1 "${ZSTD_MIN}" && \
    check openssl "${OPENSSL_MIN}" && \
    check libssl3t64 "${OPENSSL_MIN}" && \
    check openssl-provider-legacy "${OPENSSL_MIN}" && \
    check libc6 "${LIBC_MIN}" && \
    check libc-bin "${LIBC_MIN}" && \
    check passwd "${SHADOW_MIN}" && \
    check login.defs "${SHADOW_MIN}" && \
    rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/mxl-fabrics-gateway /usr/local/bin/mxl-fabrics-gateway
# libmxl-monitoring (Apache-2.0) is linked statically, with the picojson
# (BSD-2-Clause) it is built with.
COPY --from=builder /opt/libmxl-monitoring/LICENSE /usr/share/licenses/libmxl-monitoring/LICENSE
COPY --from=builder /opt/libmxl-monitoring/LICENSE.picojson /usr/share/licenses/picojson/LICENSE
COPY --from=builder /out/licenses/ /usr/share/licenses/go/
# The runtime preempts a long-running goroutine by sending its thread
# SIGURG. The gateway's long-running goroutines sit in blocking libfabric
# reads, where the signal cuts epoll_wait short with EINTR and libfabric
# logs "poll failed" for each: thousands of warnings a minute on a busy
# gateway, for preemption that buys nothing inside a cgo call.
#
# Every mirror crosses nodes, so the shared-memory endpoint the EFA
# provider opens beside each of its own carries nothing; in a container's
# 64 MiB /dev/shm it failed to open and warned at every target setup.
#
# A GODEBUG set through the chart's extraEnv replaces this value, so it
# has to repeat asyncpreemptoff=1.
ENV GODEBUG=asyncpreemptoff=1 \
    FI_EFA_ENABLE_SHM_TRANSFER=0
ENTRYPOINT ["/usr/local/bin/mxl-fabrics-gateway"]
