# demo-tools: minimal image carrying go-mxl's write-grain, read-grain,
# write-samples, and read-samples example binaries, on top of
# go-mxl-runtime.
#
# These pure-Go (cgo-to-libmxl) tools sidestep the GStreamer-plugin
# rabbit hole `mxl-gst-testsrc` runs into on Debian trixie (where
# the pango plugin shipping textoverlay/clockoverlay isn't packaged)
# while still producing a real, schema-correct flow on the local
# MXL domain.
#
# Build:
#   docker build -f docker/demo-tools.Dockerfile -t local/mxl-demo-tools:dev .

# renovate: datasource=docker depName=ghcr.io/qvest-digital/go-mxl-builder
ARG GO_MXL_TAG=1.1.0-rc.15

FROM ghcr.io/qvest-digital/go-mxl-builder:${GO_MXL_TAG} AS builder
ARG GO_MXL_TAG
ENV GOBIN=/out
RUN go install \
        github.com/qvest-digital/go-mxl/examples/write-grain@v${GO_MXL_TAG} \
        github.com/qvest-digital/go-mxl/examples/read-grain@v${GO_MXL_TAG} \
        github.com/qvest-digital/go-mxl/examples/write-samples@v${GO_MXL_TAG} \
        github.com/qvest-digital/go-mxl/examples/read-samples@v${GO_MXL_TAG}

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
COPY --from=builder /out/write-grain   /usr/local/bin/write-grain
COPY --from=builder /out/read-grain    /usr/local/bin/read-grain
COPY --from=builder /out/write-samples /usr/local/bin/write-samples
COPY --from=builder /out/read-samples  /usr/local/bin/read-samples
