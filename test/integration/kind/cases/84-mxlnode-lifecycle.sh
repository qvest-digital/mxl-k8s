#!/usr/bin/env bash
# 84-mxlnode-lifecycle.sh -- an MxlNode lives and dies with the node it
# stands for.
#
# The operator writes one MxlNode of type Node for every Kubernetes
# Node, owned by it, and every other component judges a node's
# departure by it. Three things have to hold, because a node whose
# MxlNode lingers never departs: its flows, mirrors, Leases and domain
# entries keep it.
#
#   1. The MxlNode follows its Node: created owned by it, labels copied,
#      Ready reported, collected with it.
#   2. An MxlNode that garbage collection cannot reach is deleted by the
#      operator once its Node is gone. `kubectl delete node
#      --cascade=orphan` strips the owner reference from it, and so does
#      restoring one from a backup.
#   3. Only the operator writes a type Node, so none can be made by hand
#      for a Node that does not exist, nor relabelled away from its Node.
#      Garbage collection still reaches it, which 1 and 2 rely on.
#   4. Only a type Node is the operator's to delete. A satellite type
#      has no Node behind it to be absent and must survive without one.
#
# The Nodes here are API objects with no kubelet behind them, so no
# worker is stopped. They are tainted so no DaemonSet pod is scheduled
# onto them.
#
# bash 3.2 compatible: no associative arrays, no mapfile.

set -uo pipefail

# shellcheck source=../lib.sh
. "${KIND_TEST_LIB:?KIND_TEST_LIB not set}"

SYNC_TIMEOUT_SECS="${SYNC_TIMEOUT_SECS:-60}"

node=mxln-lifecycle-node
handmade=mxln-lifecycle-handmade
satellite=st-mxln-lifecycle-host

cleanup() {
  "${KUBECTL[@]}" delete "node/${node}" --ignore-not-found --wait=false >/dev/null 2>&1
  "${KUBECTL[@]}" delete "mxlnode/${satellite}" --ignore-not-found --wait=false >/dev/null 2>&1
  return 0
}
trap cleanup EXIT

# wait_for <description> <command...> -- polls until the command
# succeeds, or fails the case.
wait_for() {
  local what="$1" deadline
  shift
  deadline=$(( $(date +%s) + SYNC_TIMEOUT_SECS ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    "$@" >/dev/null 2>&1 && return 0
    sleep 2
  done
  fail "${what} within ${SYNC_TIMEOUT_SECS}s"
}

exists() { "${KUBECTL[@]}" get "$1" >/dev/null 2>&1; }
gone()   { ! exists "$1"; }
field()  { "${KUBECTL[@]}" get "$1" -o "jsonpath=$2" 2>/dev/null; }
label_is() { [ "$(field "mxlnode/${node}" '{.metadata.labels.mxllifecycle}')" = "$1" ]; }
ready_reported() { [ -n "$(field "mxlnode/${node}" '{.status.conditions[?(@.type=="Ready")].status}')" ]; }

create_node() {
  "${KUBECTL[@]}" apply -f - >/dev/null <<EOF || fail "could not create Node/${node}"
apiVersion: v1
kind: Node
metadata:
  name: ${node}
  labels:
    mxllifecycle: first
spec:
  taints:
    - key: mxl-no-daemonsets
      effect: NoSchedule
EOF
}

echo "-> an MxlNode follows its Node"
create_node
wait_for "MxlNode/${node} was not created" exists "mxlnode/${node}"
node_uid="$(field "node/${node}" '{.metadata.uid}')"
[ "$(field "mxlnode/${node}" '{.spec.type}')" = "Node" ] \
  || fail "MxlNode/${node} is not of type Node"
[ "$(field "mxlnode/${node}" '{.metadata.ownerReferences[0].kind}')" = "Node" ] \
  && [ "$(field "mxlnode/${node}" '{.metadata.ownerReferences[0].uid}')" = "$node_uid" ] \
  || fail "MxlNode/${node} is not owned by its Node ${node_uid}"
label_is first || fail "MxlNode/${node} did not copy the Node's labels"
wait_for "MxlNode/${node} reports no Ready condition" ready_reported
echo "   created, owned by its Node, labelled, Ready reported"

"${KUBECTL[@]}" label "node/${node}" mxllifecycle=second --overwrite >/dev/null \
  || fail "could not relabel Node/${node}"
wait_for "MxlNode/${node} did not follow the relabelled Node" label_is second
echo "   follows a relabelled Node"

"${KUBECTL[@]}" delete "node/${node}" --wait=false >/dev/null || fail "could not delete Node/${node}"
wait_for "MxlNode/${node} outlived its Node" gone "mxlnode/${node}"
echo "   collected with its Node"

echo "-> an MxlNode that outlives its Node is deleted by the operator"
create_node
wait_for "MxlNode/${node} was not created again" exists "mxlnode/${node}"
# The orphan finalizer strips the owner reference from the MxlNode, so
# garbage collection can never delete it.
"${KUBECTL[@]}" delete "node/${node}" --cascade=orphan --wait=false >/dev/null \
  || fail "could not orphan-delete Node/${node}"
wait_for "MxlNode/${node} outlived a Node deleted with --cascade=orphan" gone "mxlnode/${node}"
echo "   a Node deleted with --cascade=orphan takes its MxlNode with it"

echo "-> only the operator writes a type Node"
handmade_manifest="apiVersion: mxl.qvest-digital.com/v1alpha1
kind: MxlNode
metadata:
  name: ${handmade}
spec:
  type: Node"
if out="$(printf '%s\n' "$handmade_manifest" | "${KUBECTL[@]}" create -f - 2>&1)"; then
  "${KUBECTL[@]}" delete "mxlnode/${handmade}" --ignore-not-found --wait=false >/dev/null 2>&1
  fail "a hand-made MxlNode/${handmade} of type Node was admitted"
fi
case "$out" in
  *"written by the mxl-k8s operator only"*) ;;
  *) fail "MxlNode/${handmade} was refused for another reason: ${out}" ;;
esac
echo "   a hand-made type Node is refused"

create_node
wait_for "MxlNode/${node} was not created for the third Node" exists "mxlnode/${node}"
wait_for "MxlNode/${node} did not copy the third Node's labels" label_is first
if "${KUBECTL[@]}" label "mxlnode/${node}" mxllifecycle=hand --overwrite >/dev/null 2>&1; then
  fail "a hand-made label on MxlNode/${node} was admitted"
fi
label_is first || fail "MxlNode/${node} took a refused label"
echo "   a hand-made label on a type Node is refused"
"${KUBECTL[@]}" delete "node/${node}" --wait=false >/dev/null || fail "could not delete Node/${node}"
wait_for "MxlNode/${node} outlived its Node under the policy" gone "mxlnode/${node}"

echo "-> a satellite type survives without a Node"
"${KUBECTL[@]}" apply -f - >/dev/null <<EOF || fail "could not create MxlNode/${satellite}"
apiVersion: mxl.qvest-digital.com/v1alpha1
kind: MxlNode
metadata:
  name: ${satellite}
spec:
  type: SatelliteHost
  satellite:
    providers: [tcp]
EOF
# Each write to it reaches the operator as a reconcile of the absent
# Node of its name, the pass that deletes an orphaned type Node.
"${KUBECTL[@]}" label "mxlnode/${satellite}" mxllifecycle=touched --overwrite >/dev/null \
  || fail "could not relabel MxlNode/${satellite}"
sleep 10
exists "mxlnode/${satellite}" || fail "MxlNode/${satellite} of type SatelliteHost was deleted"
echo "   a SatelliteHost with no Node behind it is kept"
