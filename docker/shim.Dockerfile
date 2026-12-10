# libmxl-intent.so builder + carrier image.
#
# The runtime stage exists only to hold the compiled .so so a
# consumer pod can mount it as an initContainer and copy it onto an
# emptyDir shared with the main container.
# Build context: repo root.

# binutils carries the objdump the Makefile's glibc floor check runs. It
# arrives with gcc today, named here because the check fails the build without
# it rather than skipping quietly.
FROM docker.io/library/debian:trixie-slim AS builder
RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc libc6-dev make binutils && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY shim/libmxl-intent.c shim/Makefile ./
# make runs the floor check, so a build whose glibc symbols outrun the oldest
# supported consumer fails here rather than at that consumer's pod start.
RUN make

FROM docker.io/library/debian:trixie-slim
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
        libssl3t64 openssl-provider-legacy libc6 libc-bin \
        passwd login.defs && \
    check() { v=$(dpkg-query -W -f='${Version}' "$1") && \
        { dpkg --compare-versions "$v" ge "$2" || \
          { echo "$1 $v is below $2" >&2; exit 1; }; }; } && \
    check libzstd1 "${ZSTD_MIN}" && \
    check libssl3t64 "${OPENSSL_MIN}" && \
    check openssl-provider-legacy "${OPENSSL_MIN}" && \
    check libc6 "${LIBC_MIN}" && \
    check libc-bin "${LIBC_MIN}" && \
    check passwd "${SHADOW_MIN}" && \
    check login.defs "${SHADOW_MIN}" && \
    rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/libmxl-intent.so /opt/mxl-intent/libmxl-intent.so
# Default: copy the .so to /shared and exit. Consumer pods override
# the command if they need a different drop path.
CMD ["sh", "-c", "cp /opt/mxl-intent/libmxl-intent.so /shared/libmxl-intent.so"]
