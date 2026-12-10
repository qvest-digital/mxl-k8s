# mxl-flow-exporter: cgo binary linking libmxl (via
# github.com/qvest-digital/go-mxl/mxl). Builds in go-mxl's published
# builder image and ships in its runtime image so libmxl is already in
# place. Unlike the gateway it does not link libmxl-fabrics: it only
# reads flow headers from the local domain.
# Build context: repo root.

# renovate: datasource=docker depName=ghcr.io/qvest-digital/go-mxl-builder
ARG GO_MXL_TAG=1.1.0-rc.15

FROM ghcr.io/qvest-digital/go-mxl-builder:${GO_MXL_TAG} AS builder
WORKDIR /workspace
# The api module carries the repository's LICENSE.
COPY LICENSE ./
COPY api/ api/
COPY exporter/ exporter/
COPY hack/save-go-licenses.sh hack/
WORKDIR /workspace/exporter
ENV GOWORK=off
RUN git config --global --add safe.directory '*' && \
    go mod download && \
    go build -trimpath -ldflags="-s -w" -o /out/mxl-flow-exporter ./cmd/mxl-flow-exporter && \
    ../hack/save-go-licenses.sh /out/licenses /out/mxl-flow-exporter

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
COPY --from=builder /out/mxl-flow-exporter /usr/local/bin/mxl-flow-exporter
COPY --from=builder /out/licenses/ /usr/share/licenses/go/
ENTRYPOINT ["/usr/local/bin/mxl-flow-exporter"]
