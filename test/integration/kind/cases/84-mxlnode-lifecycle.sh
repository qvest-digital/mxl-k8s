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
#      restoring one from a backup or writing it by hand.
#   3. Only a type Node is the operator's to delete. A type with no
#      Node behind it, such as a host that is not in the cluster, has
#      none to be absent and must survive without one. Type Node is the
#      only type there is, so that half of the rule is pinned by the
#      operator's unit tests until a second type can be created here.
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

cleanup() {
  "${KUBECTL[@]}" delete "node/${node}" --ignore-not-found --wait=false >/dev/null 2>&1
  "${KUBECTL[@]}" delete "mxlnode/${node}" "mxlnode/${handmade}" --ignore-not-found --wait=false >/dev/null 2>&1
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

"${KUBECTL[@]}" apply -f - >/dev/null <<EOF || fail "could not create MxlNode/${handmade}"
apiVersion: mxl.qvest-digital.com/v1alpha1
kind: MxlNode
metadata:
  name: ${handmade}
spec:
  type: Node
EOF
wait_for "MxlNode/${handmade} of type Node with no Node was not deleted" gone "mxlnode/${handmade}"
echo "   a hand-made type Node with no Node behind it is deleted"
