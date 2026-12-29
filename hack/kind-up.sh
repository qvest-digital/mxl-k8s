#!/usr/bin/env bash
# kind-up.sh -- bring up a KIND cluster, build & load the mxl-k8s
# images, install the mxl-k8s Helm chart, apply the demo workload
# from examples/kind/demo, and wait for the MxlFlowMirror to reach
# Ready.
#
# Idempotent: re-running the script reuses an existing cluster,
# rebuilds the images (Docker caching keeps unchanged layers fast),
# reloads them, and re-installs the chart. Pair with
# `hack/kind-down.sh` to start clean.
#
# Requires: docker or podman, kind >= 0.20, kubectl, a Linux kernel
# >= 5.17 on the host (KIND nodes share it; the agent's fanotify needs
# FAN_REPORT_DFID_NAME).
#
# Set CONTAINER_RUNTIME=podman (or pass via the Makefile) to use
# Podman instead of Docker.
#
# Set BUILD=<tag> to skip the local image build and use CI-produced
# images instead. With BUILD unset or BUILD=local (the default) the
# script builds the five component images locally as
# ${IMAGE_REGISTRY}/<component>:dev. With BUILD=<tag> the script
# pulls ${IMAGE_REGISTRY}/<component>:<tag> for every component and
# kind-loads it. Local and tag modes produce identically-shaped
# refs; only the tag differs.
#
# Set IMAGE_REGISTRY=<prefix> to override the registry prefix.
# Default is ghcr.io/qvest-digital/mxl-k8s.
#
# Set MXLFS=1 to serve the node domains from mxlfs (mxlfs.enabled), with
# the agent's CSI volume on (agent.csi.enabled) and the demo pods taking
# their domain through it (examples/kind/demo-mxlfs). KIND nodes share the
# host kernel, so the mxlfs module has to be loaded on the host; the
# script stops before installing the chart when the nodes' kernel has no
# mxlfs. Start from a new cluster: the agent leaves a domain directory
# that already holds flows a plain directory.
#
# With MXLFS=1, MXLFS_NUMA=flow also turns flow placement on
# (mxlfs.numa.placement.mode=flow) and the exporter's NUMA counters
# (mxlfs.numa.metrics.enabled); the mxlfs module on the host needs its
# NUMA ioctls for the rings to be held.
#
# FABRIC_PORTS=2 (the default) attaches every node to a second network,
# ${KIND_CLUSTER}-fabric-b, and runs the gateways with no bind address and
# both networks as fabric CIDRs, so each node offers two tcp fabric
# interfaces in two subnets and mirrors are placed across them.
# FABRIC_PORTS=1 keeps the gateways bound to the pod IP alone.

set -euo pipefail

CLUSTER_NAME="${KIND_CLUSTER:-mxl-k8s-demo}"
CONTAINER_RUNTIME="${CONTAINER_RUNTIME:-docker}"
BUILD="${BUILD-local}"
FABRIC_PORTS="${FABRIC_PORTS:-2}"
IMAGE_REGISTRY="${IMAGE_REGISTRY:-ghcr.io/qvest-digital/mxl-k8s}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../" && pwd)"
KIND_CONFIG="${REPO_ROOT}/hack/kind-config.yaml"
KUBECTL=(kubectl --context "kind-${CLUSTER_NAME}")

# Validate BUILD before any side effects. Empty string is rejected;
# "local" enables the local-build path; anything else is treated as
# a CI image tag.
case "$BUILD" in
  "")
    echo "ERROR: BUILD must be 'local' or a non-empty image tag" >&2
    exit 2
    ;;
  local)
    BUILD_MODE=local
    TAG=dev
    ;;
  *)
    BUILD_MODE=tag
    BUILD_TAG="$BUILD"
    TAG="$BUILD_TAG"
    ;;
esac

# When using podman, tell KIND to use the podman provider.
if [[ "$CONTAINER_RUNTIME" == "podman" ]]; then
  export KIND_EXPERIMENTAL_PROVIDER=podman
fi

MXLFS="${MXLFS:-0}"
MXLFS_NUMA="${MXLFS_NUMA:-}"
MIRROR_TIMEOUT_SECS="${MIRROR_TIMEOUT_SECS:-180}"
ROLLOUT_TIMEOUT_SECS="${ROLLOUT_TIMEOUT_SECS:-300}"

# Monitoring stack. On by default so `make kind-up` alone is enough to
# look at the flow dashboard; MONITORING=0 leaves it out for a lean
# cluster.
MONITORING="${MONITORING:-1}"
MONITORING_NAMESPACE="${MONITORING_NAMESPACE:-monitoring}"
# The release name is what Prometheus selects ServiceMonitors on: the
# chart's serviceMonitorSelector defaults to release=<this>, so the
# exporter's ServiceMonitor is labelled to match.
MONITORING_RELEASE="${MONITORING_RELEASE:-kube-prometheus-stack}"
# renovate: datasource=helm depName=kube-prometheus-stack registryUrl=https://prometheus-community.github.io/helm-charts
MONITORING_CHART_VERSION="${MONITORING_CHART_VERSION:-96.11.0}"

# Parallel arrays: Dockerfile / CI component name. Kept index-aligned
# so bash 3.2 (no associative arrays) can iterate them. The image
# reference for each component is always ${IMAGE_REGISTRY}/<comp>:${TAG}.
IMAGE_DOCKERFILES=(
  docker/operator.Dockerfile
  docker/agent.Dockerfile
  docker/gateway.Dockerfile
  docker/exporter.Dockerfile
  docker/shim.Dockerfile
  docker/demo-tools.Dockerfile
)
IMAGE_COMPONENTS=(
  operator
  agent
  gateway
  exporter
  shim
  demo-tools
)

IMAGE_TAGS=()
for comp in "${IMAGE_COMPONENTS[@]}"; do
  IMAGE_TAGS+=("${IMAGE_REGISTRY}/${comp}:${TAG}")
done

log()  { printf '\n=== %s ===\n' "$*" >&2; }
need() { command -v "$1" >/dev/null 2>&1 || { echo "missing required tool: $1" >&2; exit 1; }; }

need "$CONTAINER_RUNTIME"
need kind
need kubectl
need helm

# Podman preflight: KIND requires a rootful machine with enough RAM.
if [[ "$CONTAINER_RUNTIME" == "podman" ]]; then
  if podman machine inspect 2>/dev/null | grep -q '"Rootful": false'; then
    echo "ERROR: podman machine is not rootful. KIND requires rootful mode." >&2
    echo "  Fix:  podman machine stop && podman machine set --rootful && podman machine start" >&2
    exit 1
  fi
  mem=$(podman machine inspect 2>/dev/null | sed -n 's/.*"Memory": \([0-9]*\).*/\1/p' || true)
  if [[ -n "$mem" ]] && (( mem < 4096 )); then
    echo "WARNING: podman machine has ${mem} MB RAM; 4096+ MB recommended for a 3-node KIND cluster." >&2
    echo "  Fix:  podman machine stop && podman machine set --memory 4096 && podman machine start" >&2
  fi
fi

if [[ "$BUILD_MODE" == "local" ]]; then
  log "Building images"
  cd "$REPO_ROOT"
  for i in "${!IMAGE_DOCKERFILES[@]}"; do
    dockerfile="${IMAGE_DOCKERFILES[$i]}"
    tag="${IMAGE_TAGS[$i]}"
    echo "  -> ${tag}"
    $CONTAINER_RUNTIME build -q -f "${dockerfile}" -t "${tag}" . > /dev/null
  done
else
  log "Pulling CI images (BUILD=${BUILD_TAG})"
  cd "$REPO_ROOT"
  for tag in "${IMAGE_TAGS[@]}"; do
    echo "  -> ${tag}"
    $CONTAINER_RUNTIME pull "${tag}"
  done
fi

CLUSTER_REUSED=false
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
  # Verify the existing cluster's nodes are actually running.
  if ! $CONTAINER_RUNTIME ps --filter "label=io.x-k8s.kind.cluster=$CLUSTER_NAME" --format '{{.Status}}' 2>/dev/null | grep -qi "up\|running"; then
    log "KIND cluster ${CLUSTER_NAME} exists but nodes are not running; recreating"
    kind delete cluster --name "$CLUSTER_NAME"
    kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG" --wait 60s
  else
    log "KIND cluster ${CLUSTER_NAME} already exists; reusing"
    CLUSTER_REUSED=true
  fi
else
  log "Creating KIND cluster ${CLUSTER_NAME}"
  kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG" --wait 60s
fi

load_image() {
  local tag="$1"
  if [[ "$CONTAINER_RUNTIME" == "podman" ]]; then
    # Podman stores unqualified images under localhost/, but Kubernetes
    # resolves them as docker.io/. Re-tag so containerd inside the
    # KIND nodes finds them under the name the pods actually request.
    # Skip the docker.io re-tag for already-qualified references (CI
    # images already carry a registry component).
    local canonical
    case "$tag" in
      */*/*) canonical="$tag" ;;
      *)     canonical="docker.io/${tag}" ;;
    esac
    if [[ "$canonical" != "$tag" ]]; then
      $CONTAINER_RUNTIME tag "$tag" "$canonical" 2>/dev/null || true
    fi
    local tmptar
    tmptar="$(mktemp "${TMPDIR:-/tmp}/kind-image-XXXXXX")"
    $CONTAINER_RUNTIME save -o "$tmptar" "$canonical"
    kind load image-archive --name "$CLUSTER_NAME" "$tmptar"
    rm -f "$tmptar"
  else
    kind load docker-image --name "$CLUSTER_NAME" "$tag"
  fi
}

MXLFS_SET=()
DEMO_DIR=demo
if [ "$MXLFS" = "1" ]; then
  node="${CLUSTER_NAME}-control-plane"
  if ! $CONTAINER_RUNTIME exec "$node" grep -qw mxlfs /proc/filesystems; then
    echo "ERROR: MXLFS=1 but the kernel of the KIND nodes has no mxlfs; load the module on the host" >&2
    exit 1
  fi
  MXLFS_SET=(--set mxlfs.enabled=true --set agent.csi.enabled=true)
  if [ "$MXLFS_NUMA" = "flow" ]; then
    MXLFS_SET+=(--set mxlfs.numa.placement.mode=flow --set mxlfs.numa.metrics.enabled=true)
  fi
  DEMO_DIR=demo-mxlfs
fi

log "Loading images into the cluster"
for tag in "${IMAGE_TAGS[@]}"; do
  echo "  -> ${tag}"
  load_image "$tag"
done

# The demo workload (writer/reader) and the shim init-container in
# examples/tcp-demo/ pin shim and demo-tools to :dev. In local mode
# that matches what we just loaded; in tag mode we also need a :dev
# alias so the demo pods schedule against the freshly-loaded image.
if [[ "$TAG" != "dev" ]]; then
  log "Aliasing demo images to :dev"
  for comp in shim demo-tools; do
    src="${IMAGE_REGISTRY}/${comp}:${TAG}"
    dst="${IMAGE_REGISTRY}/${comp}:dev"
    echo "  -> ${dst}"
    $CONTAINER_RUNTIME tag "$src" "$dst"
    load_image "$dst"
  done
fi

if [ "$MONITORING" = "1" ]; then
  log "Installing kube-prometheus-stack"
  # Installed before mxl-k8s: the chart renders a ServiceMonitor, and
  # its CRD arrives with this stack.
  helm repo add prometheus-community \
      https://prometheus-community.github.io/helm-charts >/dev/null
  helm repo update prometheus-community >/dev/null
  helm upgrade --install "$MONITORING_RELEASE" \
    prometheus-community/kube-prometheus-stack \
    --version "$MONITORING_CHART_VERSION" \
    --kube-context "kind-${CLUSTER_NAME}" \
    --namespace "$MONITORING_NAMESPACE" --create-namespace \
    -f "${REPO_ROOT}/examples/kind/monitoring-values.yaml" \
    --wait --timeout="${ROLLOUT_TIMEOUT_SECS}s"
fi

MONITORING_SET=()
if [ "$MONITORING" = "1" ]; then
  MONITORING_SET=(
    --set exporter.metrics.serviceMonitor.enabled=true
    # The ServiceMonitor's own interval wins over the Prometheus
    # default, and it is the resolution of every flow panel. The
    # exporter reads activity off the flow header at each scrape,
    # against the flow's own write clock rather than against the
    # previous scrape, so the interval decides how short a stall can be
    # and still land on the board, not what counts as one.
    --set exporter.metrics.serviceMonitor.interval=15s
    --set "exporter.metrics.serviceMonitor.labels.release=${MONITORING_RELEASE}"
    # The gateway carries the mirror byte counters the Node Throughput
    # panels read. They come from a different Service than the
    # exporter's flow metrics, so scraping one does not scrape the
    # other and the panels stay empty without this.
    --set gateway.metrics.serviceMonitor.enabled=true
    --set gateway.metrics.serviceMonitor.interval=15s
    --set "gateway.metrics.serviceMonitor.labels.release=${MONITORING_RELEASE}"
    # The operator carries the placement and mirror state the fabric
    # dashboard's planning panels read.
    --set operator.metrics.serviceMonitor.enabled=true
    --set operator.metrics.serviceMonitor.interval=15s
    --set "operator.metrics.serviceMonitor.labels.release=${MONITORING_RELEASE}"
    --set dashboards.enabled=true
    --set "dashboards.namespace=${MONITORING_NAMESPACE}"
  )
fi

# ipv4_subnet prints the IPv4 subnet of a container network.
ipv4_subnet() {
  local subnets s
  if [[ "$CONTAINER_RUNTIME" == "podman" ]]; then
    subnets=$($CONTAINER_RUNTIME network inspect -f '{{range .Subnets}}{{.Subnet}} {{end}}' "$1")
  else
    subnets=$($CONTAINER_RUNTIME network inspect -f '{{range .IPAM.Config}}{{.Subnet}} {{end}}' "$1")
  fi
  for s in $subnets; do
    case "$s" in
      *:*) ;;
      *) echo "$s"; return 0 ;;
    esac
  done
  return 1
}

FABRIC_SET=()
case "$FABRIC_PORTS" in
  1) ;;
  2)
    log "Attaching the nodes to a second fabric network"
    fabric_net="${CLUSTER_NAME}-fabric-b"
    if ! $CONTAINER_RUNTIME network inspect "$fabric_net" >/dev/null 2>&1; then
      $CONTAINER_RUNTIME network create "$fabric_net" >/dev/null
    fi
    for node in $(kind get nodes --name "$CLUSTER_NAME"); do
      if ! $CONTAINER_RUNTIME inspect -f '{{json .NetworkSettings.Networks}}' "$node" | grep -q "\"${fabric_net}\""; then
        $CONTAINER_RUNTIME network connect "$fabric_net" "$node"
      fi
    done
    cidr_a=$(ipv4_subnet kind) || { echo "ERROR: no IPv4 subnet on network kind" >&2; exit 1; }
    cidr_b=$(ipv4_subnet "$fabric_net") || { echo "ERROR: no IPv4 subnet on network ${fabric_net}" >&2; exit 1; }
    echo "  -> fabric CIDRs ${cidr_a} ${cidr_b}"
    # No bind address: the CIDRs select the two interfaces, and
    # placement picks one of them per mirror.
    FABRIC_SET=(--set gateway.flags.bindAddress= --set "gateway.flags.fabricCidr={${cidr_a},${cidr_b}}")
    ;;
  *) echo "ERROR: FABRIC_PORTS must be 1 or 2, got ${FABRIC_PORTS}" >&2; exit 1 ;;
esac

log "Installing the mxl-k8s Helm chart"
# Helm 3 installs charts/mxl-k8s/crds/ on first install automatically
# and leaves them in place on upgrades. No separate kubectl apply -k
# config/crd/ pass is needed.
helm upgrade --install mxl-k8s "${REPO_ROOT}/charts/mxl-k8s" \
  --kube-context "kind-${CLUSTER_NAME}" \
  --namespace mxl-system --create-namespace \
  -f "${REPO_ROOT}/examples/kind/values.yaml" \
  --set operator.image.tag="$TAG" \
  --set agent.image.tag="$TAG" \
  --set gateway.image.tag="$TAG" \
  --set exporter.image.tag="$TAG" \
  --set exporter.enabled=true \
  ${MONITORING_SET[@]+"${MONITORING_SET[@]}"} \
  ${MXLFS_SET[@]+"${MXLFS_SET[@]}"} \
  ${FABRIC_SET[@]+"${FABRIC_SET[@]}"} \
  --wait --timeout="${ROLLOUT_TIMEOUT_SECS}s"

apply_demo() {
  # --load-restrictor=LoadRestrictionsNone lets the overlay reference
  # the writer/receiver/reader manifests in ../../tcp-demo without
  # duplicating them under examples/kind/demo/.
  "${KUBECTL[@]}" kustomize --load-restrictor=LoadRestrictionsNone \
      "${REPO_ROOT}/examples/kind/${DEMO_DIR}/" \
    | "${KUBECTL[@]}" apply -f -
}

log "Waiting for CRDs to establish"
"${KUBECTL[@]}" wait --for=condition=Established --timeout=60s crd \
  mxldomains.mxl.qvest-digital.com \
  mxlflows.mxl.qvest-digital.com \
  mxlflowmirrors.mxl.qvest-digital.com \
  mxlflowmirrortargets.mxl.qvest-digital.com \
  mxlreceivers.mxl.qvest-digital.com \
  mxlnodecapabilities.mxl.qvest-digital.com

log "Applying the demo workload"
apply_demo

# On re-runs the kubelet caches images by tag, so re-loading a :dev
# image doesn't get picked up by existing demo pods. Force the bare
# pods to be recreated so they pick up the freshly-loaded images.
# The chart's --wait above already covers the operator/agent/gateway
# rollout on re-runs.
if [[ "$CLUSTER_REUSED" == "true" ]]; then
  # Wait for the deletes to complete -- re-applying while a pod is
  # still Terminating leaves the new pod in limbo (apply observes
  # the live object and treats it as a no-op).
  "${KUBECTL[@]}" -n mxl-system delete pod \
    mxl-tcp-demo-writer mxl-tcp-demo-reader \
    mxl-tcp-demo-audio-writer mxl-tcp-demo-audio-reader \
    --ignore-not-found --force --grace-period=0
  apply_demo
fi

log "Waiting for MxlFlowMirror to reach Ready (timeout ${MIRROR_TIMEOUT_SECS}s)"
deadline=$(( $(date +%s) + MIRROR_TIMEOUT_SECS ))
phase=""
while [ "$(date +%s)" -lt "$deadline" ]; do
  phase=$("${KUBECTL[@]}" -n mxl-system get mxlflowmirrors \
      -o jsonpath='{range .items[*]}{.metadata.name}={.status.phase} {end}' 2>/dev/null || true)
  if [[ "$phase" == *=Ready* ]]; then
    log "Mirror Ready: ${phase}"
    break
  fi
  sleep 2
done

if [[ "$phase" != *=Ready* ]]; then
  log "Mirror did not reach Ready in time."
  echo "Current state:"
  "${KUBECTL[@]}" -n mxl-system get mxlflowmirrors -o wide || true
  "${KUBECTL[@]}" -n mxl-system describe mxlflowmirrors || true
  echo
  echo "Recent gateway logs:"
  "${KUBECTL[@]}" -n mxl-system logs ds/mxl-k8s-gateway --tail=80 || true
  exit 1
fi

cat <<EOF

KIND cluster '${CLUSTER_NAME}' is up and the demo is converged.

  Status:    make kind-status
  Logs:      kubectl --context kind-${CLUSTER_NAME} -n mxl-system logs ds/mxl-k8s-gateway
  Reader:    kubectl --context kind-${CLUSTER_NAME} -n mxl-system logs pod/mxl-tcp-demo-reader
  Tear down: make kind-down
EOF

if [ "$MONITORING" = "1" ]; then
cat <<EOF

  Dashboard: make kind-grafana
             prints the URL and credentials, and binds every interface
             so the board is reachable from another host

The writer and reader are producing grains now, so the board has live
data. The frame-rate panels are a rate over time and stay at zero until
a few scrape intervals (15s each) have passed.
EOF
fi
