// Package redundancyset reconciles MxlFlowRedundancySets: it checks that a
// set's members can be merged, and mirrors every member to each node a
// reader wants the output on. The gateway there merges the output from
// those copies; agents add a node to status.nodes when a reader there
// waits for the output.
package redundancyset

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	ctrlreconcile "sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/qvest-digital/mxl-k8s/api/mxlnode"
	"github.com/qvest-digital/mxl-k8s/api/selection"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
	"github.com/qvest-digital/mxl-k8s/operator/internal/placement"
)

// Conditions and reasons on a set.
const (
	ConditionValid        = mxlv1alpha1.ConditionTypeValid
	ConditionMembersReady = mxlv1alpha1.ConditionTypeMembersReady
	ConditionOutputReady  = mxlv1alpha1.ConditionTypeOutputReady
	ReasonMembersAligned  = "MembersAligned"
	ReasonMembersReady    = "MembersReady"
	ReasonMemberMissing   = "MemberMissing"
	ReasonMemberStalled   = "MemberStalled"
	ReasonOtherDomain     = "MemberInOtherDomain"
	ReasonMisaligned      = "MembersMisaligned"
	ReasonOutputTaken     = "OutputIsAFlow"
	ReasonGatewaysReady   = "GatewaysReady"
	ReasonGatewayNotReady = "GatewayNotReady"
	ReasonNoNodes         = "NoNodes"
)

// gatewayComponent is the app.kubernetes.io/component label of the
// gateway pods, one per node, in the operator's namespace.
const gatewayComponent = "gateway"

// gatewaySettle is how long a node's gateway has to have been Ready
// before the output there counts as served again. A gateway reports
// Ready before it has built the merge engines, and one that restarts
// in a crash loop is Ready for moments at a time; OutputReady follows
// neither. Going down is reported at once: the output stops with the
// gateway, however briefly. It matches the time a stalled member has
// to move steadily before MembersReady takes it back.
const gatewaySettle = 5 * time.Second

// LeaseChecker reports whether an Origin's Lease is fresh.
type LeaseChecker interface {
	IsFresh(ctx context.Context, flowID, nodeName string) (fresh bool, deadline time.Time, err error)
}

// Reconciler reconciles MxlFlowRedundancySets.
type Reconciler struct {
	client.Client
	// Namespace holds the member mirrors a set creates.
	Namespace string
	// GatewayNamespace holds the gateway pods. Empty is Namespace.
	GatewayNamespace string
	Lease            LeaseChecker
}

// alignedKeys are the flow definition keys that must agree for two flows
// to be merged slot for slot.
var alignedKeys = []string{"format", "media_type", "grain_rate", "sample_rate", "frame_width", "frame_height",
	"interlace_mode", "components", "channel_count", "bit_depth"}

// Reconcile validates one set and ensures its member mirrors.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var set mxlv1alpha1.MxlFlowRedundancySet
	if err := r.Get(ctx, req.NamespacedName, &set); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !set.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	nodes, err := r.existingNodes(ctx, set.Status.Nodes)
	if err != nil {
		return ctrl.Result{}, err
	}
	stalled := stalledOn(set.Status.StalledMembers, nodes)
	pruned := len(nodes) != len(set.Status.Nodes) || len(stalled) != len(set.Status.StalledMembers)
	set.Status.Nodes, set.Status.StalledMembers = nodes, stalled
	ms, err := r.members(ctx, &set)
	if err != nil {
		return ctrl.Result{}, err
	}
	taken, lapses, err := r.outputTaken(ctx, &set)
	if err != nil {
		return ctrl.Result{}, err
	}
	valid := validate(&set, ms, taken)
	ready := membersReady(ms, stalled)
	served, settling, err := r.outputReady(ctx, nodes)
	if err != nil {
		return ctrl.Result{}, err
	}
	res := ctrl.Result{}
	if ready.Status != metav1.ConditionTrue {
		res = ctrl.Result{RequeueAfter: 10 * time.Second} // a member or its producer is not up
	}
	// A Lease lapsing raises no event of its own. It does not free the
	// id (a lapsed Lease is still taken); the requeue only refreshes the
	// condition message from "produced on" to "lapsed lease".
	if wait := time.Until(lapses); !lapses.IsZero() && (res.RequeueAfter == 0 || wait < res.RequeueAfter) {
		res.RequeueAfter = max(wait, time.Second)
	}
	// A gateway coming or going raises a pod event; one settling raises
	// none when it is done.
	if settling > 0 && (res.RequeueAfter == 0 || settling < res.RequeueAfter) {
		res.RequeueAfter = settling
	}
	if valid.Status == metav1.ConditionTrue {
		if err := r.ensureMirrors(ctx, &set, ms); err != nil {
			return ctrl.Result{}, err
		}
	}
	disjoint, err := r.pathsDisjoint(ctx, &set)
	if err != nil {
		return ctrl.Result{}, err
	}
	valid.ObservedGeneration, ready.ObservedGeneration, served.ObservedGeneration = set.Generation, set.Generation, set.Generation
	disjoint.ObservedGeneration = set.Generation
	changed := meta.SetStatusCondition(&set.Status.Conditions, valid)
	changed = meta.SetStatusCondition(&set.Status.Conditions, ready) || changed
	changed = meta.SetStatusCondition(&set.Status.Conditions, served) || changed
	changed = meta.SetStatusCondition(&set.Status.Conditions, disjoint) || changed
	if changed || set.Status.ObservedGeneration != set.Generation || pruned {
		set.Status.ObservedGeneration = set.Generation
		if err := r.Status().Update(ctx, &set); err != nil {
			return ctrl.Result{}, err
		}
	}
	return res, nil
}

// existingNodes drops the nodes that are gone from the cluster: no agent
// is left there to remove its own, and the member mirrors onto it would
// be kept claimed.
func (r *Reconciler) existingNodes(ctx context.Context, nodes []string) ([]string, error) {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		gone, err := mxlnode.Gone(ctx, r.Client, n)
		switch {
		case err != nil:
			return nil, err
		case gone:
			log.FromContext(ctx).Info("dropping a node that is gone from the redundancy set", "node", n)
		default:
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		out = nil
	}
	return out, nil
}

// stalledOn keeps the gateways' stalled entries of the nodes still in
// the set. A node that left it has no gateway serving the output, and
// one deleted has none to remove its own entry.
func stalledOn(entries []mxlv1alpha1.NodeStalledMembers, nodes []string) []mxlv1alpha1.NodeStalledMembers {
	var out []mxlv1alpha1.NodeStalledMembers
	for _, s := range entries {
		if slices.Contains(nodes, s.Node) {
			out = append(out, s)
		}
	}
	return out
}

// member is what the operator knows of one member of a set.
type member struct {
	ref    mxlv1alpha1.FlowRef
	flow   *mxlv1alpha1.MxlFlow // nil while it has no MxlFlow
	origin mxlv1alpha1.OriginResolution
	def    map[string]any // nil while it has no readable definition
	// unreadable says why the member's definition cannot be read.
	unreadable string
}

// members reads every member's MxlFlow, Origin and definition.
func (r *Reconciler) members(ctx context.Context, set *mxlv1alpha1.MxlFlowRedundancySet) ([]member, error) {
	ms := make([]member, len(set.Spec.Members))
	for i, m := range set.Spec.Members {
		ms[i].ref = mxlv1alpha1.FlowRef{Domain: m.Domain, ID: m.FlowID}
		var f mxlv1alpha1.MxlFlow
		if err := r.Get(ctx, types.NamespacedName{Name: ms[i].ref.Name()}, &f); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		ms[i].flow = &f
		origin, err := mxlv1alpha1.ResolveOrigin(&f, r.freshness(ctx))
		if err != nil {
			return nil, err
		}
		ms[i].origin = origin
		if err := json.Unmarshal(f.Spec.Definition.Raw, &ms[i].def); err != nil {
			ms[i].def, ms[i].unreadable = nil, fmt.Sprintf("member %s: %v", ms[i].ref.Name(), err)
		}
	}
	return ms, nil
}

// disagreement lists, for every aligned key the members' definitions
// differ in, each member's value; empty when they agree. No member is
// the reference: the gateways keep whichever geometry their output was
// built in.
func disagreement(ms []member) string {
	var keys []string
	for _, k := range alignedKeys {
		var first any
		var vals []string
		differ := false
		for _, m := range ms {
			if m.def == nil {
				continue
			}
			if vals == nil {
				first = m.def[k]
			} else if !reflect.DeepEqual(first, m.def[k]) {
				differ = true
			}
			v, _ := json.Marshal(m.def[k])
			vals = append(vals, fmt.Sprintf("%s %s", m.ref.Name(), v))
		}
		if differ {
			keys = append(keys, k+": "+strings.Join(vals, ", "))
		}
	}
	if keys == nil {
		return ""
	}
	return "members differ in " + strings.Join(keys, "; ")
}

// outputTaken says why a producer may still write the output's id, and
// is empty when none can. That is an MxlFlow of the id naming an Origin
// whose Lease is renewed, or one whose Lease has lapsed, which is also
// what an agent that is down leaves while its producer writes on. An
// MxlFlow whose producer has stopped names no Origin: the agent demotes
// the location and releases the Lease once the writer is gone, while
// the object stays until the flow controller collects it, minutes
// later. Counting that object would keep a set taking the id over from
// a producer down on every node until then. lapses is when the renewed
// Lease runs out; zero when none is.
func (r *Reconciler) outputTaken(ctx context.Context, set *mxlv1alpha1.MxlFlowRedundancySet) (taken string, lapses time.Time, err error) {
	out := mxlv1alpha1.FlowRef{Domain: set.Spec.Output.Domain, ID: set.Spec.Output.FlowID}
	var existing mxlv1alpha1.MxlFlow
	if err := r.Get(ctx, types.NamespacedName{Name: out.Name()}, &existing); err != nil {
		return "", time.Time{}, client.IgnoreNotFound(err)
	}
	origin, err := mxlv1alpha1.ResolveOrigin(&existing, r.freshness(ctx))
	switch {
	case err != nil:
		return "", time.Time{}, err
	case origin.Found:
		return fmt.Sprintf("output %s is a flow of its own, produced on %s", out.Name(), origin.Node), origin.Deadline, nil
	case origin.AllStale:
		return fmt.Sprintf("output %s is a flow of its own, claimed on %s with a lapsed lease",
			out.Name(), mxlv1alpha1.OriginNode(&existing)), time.Time{}, nil
	}
	return "", time.Time{}, nil
}

// validate reports whether the set can be served. The spec and taken
// are checked every time; the members only until they first agree at a
// generation. From then on a member that goes away, or comes back in
// another geometry, leaves the output served from the others, and
// MembersReady reports it.
//
// A taken output is reported last, and only for a set that would be
// Valid otherwise: ReasonOutputTaken then means a producer holding the
// id is all that keeps the set from being served, which is what the
// agent and the mirror controller count a set as the output's owner for.
func validate(set *mxlv1alpha1.MxlFlowRedundancySet, ms []member, taken string) metav1.Condition {
	c := validateSpecAndMembers(set, ms)
	if taken != "" && c.Status == metav1.ConditionTrue {
		return metav1.Condition{Type: ConditionValid, Status: metav1.ConditionFalse, Reason: ReasonOutputTaken, Message: taken}
	}
	return c
}

func validateSpecAndMembers(set *mxlv1alpha1.MxlFlowRedundancySet, ms []member) metav1.Condition {
	fail := func(reason, msg string) metav1.Condition {
		return metav1.Condition{Type: ConditionValid, Status: metav1.ConditionFalse, Reason: reason, Message: msg}
	}
	for _, m := range set.Spec.Members {
		if m.Domain != set.Spec.Output.Domain {
			return fail(ReasonOtherDomain, fmt.Sprintf("member %s is not in the output's domain; one output selects among pages of one domain", m.FlowID))
		}
	}
	differ := disagreement(ms)
	published := 0
	for _, m := range ms {
		if m.def != nil {
			published++
		}
	}
	ok := metav1.Condition{Type: ConditionValid, Status: metav1.ConditionTrue, Reason: ReasonMembersAligned,
		Message: "members agree in format, rate and geometry"}
	switch {
	case differ != "":
		ok.Message = "members agreed when the set was checked; MembersReady names those apart now"
	case published < len(ms):
		ok.Message = "members agree in format, rate and geometry as far as published"
	}
	if c := meta.FindStatusCondition(set.Status.Conditions, ConditionValid); c != nil &&
		c.Status == metav1.ConditionTrue && c.ObservedGeneration == set.Generation {
		return ok
	}
	for _, m := range ms {
		if m.unreadable != "" {
			return fail(ReasonMisaligned, m.unreadable)
		}
	}
	if differ != "" {
		return fail(ReasonMisaligned, differ)
	}
	if published == 0 {
		return fail(ReasonMemberMissing, "no member has an MxlFlow yet")
	}
	return ok
}

// membersReady reports the members the output is served without: those
// missing, apart in geometry, or stalled on a node the output is served
// on.
func membersReady(ms []member, stalled []mxlv1alpha1.NodeStalledMembers) metav1.Condition {
	var missing, apart, stalls []string
	for _, m := range ms {
		switch {
		case m.flow == nil:
			missing = append(missing, fmt.Sprintf("member %s has no MxlFlow", m.ref.Name()))
		case m.unreadable != "":
			apart = append(apart, m.unreadable)
		case !m.origin.Found:
			missing = append(missing, fmt.Sprintf("member %s has no producer", m.ref.Name()))
		default:
			var on []string
			for _, s := range stalled {
				if slices.Contains(s.FlowIDs, m.ref.ID) {
					on = append(on, s.Node)
				}
			}
			if on != nil {
				stalls = append(stalls, fmt.Sprintf("member %s has not advanced on %s", m.ref.Name(), strings.Join(on, ", ")))
			}
		}
	}
	if d := disagreement(ms); d != "" {
		apart = append(apart, d)
	}
	switch {
	case len(missing) > 0:
		return metav1.Condition{Type: ConditionMembersReady, Status: metav1.ConditionFalse, Reason: ReasonMemberMissing,
			Message: strings.Join(slices.Concat(missing, apart, stalls), "; ")}
	case len(apart) > 0:
		return metav1.Condition{Type: ConditionMembersReady, Status: metav1.ConditionFalse, Reason: ReasonMisaligned,
			Message: strings.Join(append(apart, stalls...), "; ")}
	case len(stalls) > 0:
		return metav1.Condition{Type: ConditionMembersReady, Status: metav1.ConditionFalse, Reason: ReasonMemberStalled,
			Message: strings.Join(stalls, "; ")}
	}
	return metav1.Condition{Type: ConditionMembersReady, Status: metav1.ConditionTrue, Reason: ReasonMembersReady,
		Message: "every member is produced in the output's geometry"}
}

// outputReady reports the nodes whose gateway cannot merge the output:
// none there is Ready, or none has been for gatewaySettle. settling is
// how long until the last of those that are Ready has been for that
// long; zero when none is settling.
func (r *Reconciler) outputReady(ctx context.Context, nodes []string) (cond metav1.Condition, settling time.Duration, err error) {
	if len(nodes) == 0 {
		return metav1.Condition{Type: ConditionOutputReady, Status: metav1.ConditionTrue, Reason: ReasonNoNodes,
			Message: "no node wants the output"}, 0, nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(r.gatewayNamespace()),
		client.MatchingLabels{"app.kubernetes.io/component": gatewayComponent}); err != nil {
		return metav1.Condition{}, 0, err
	}
	now := time.Now()
	var down []string
	for _, n := range nodes {
		since, ok := gatewayReadySince(pods.Items, n)
		if !ok {
			down = append(down, n)
			continue
		}
		if left := gatewaySettle - now.Sub(since); left > 0 {
			down = append(down, n)
			settling = max(settling, left)
		}
	}
	if down != nil {
		return metav1.Condition{Type: ConditionOutputReady, Status: metav1.ConditionFalse, Reason: ReasonGatewayNotReady,
			Message: fmt.Sprintf("the output is not served on %s: no gateway there has been Ready for %s",
				strings.Join(down, ", "), gatewaySettle)}, settling, nil
	}
	return metav1.Condition{Type: ConditionOutputReady, Status: metav1.ConditionTrue, Reason: ReasonGatewaysReady,
		Message: "a gateway is up to merge the output on every node that wants it"}, 0, nil
}

// gatewayReadySince reports since when a gateway pod on node has been
// Ready, the longest of those that are. A pod being deleted does not
// count: its gateway stops merging on SIGTERM.
func gatewayReadySince(pods []corev1.Pod, node string) (time.Time, bool) {
	var since time.Time
	found := false
	for _, p := range pods {
		if p.Spec.NodeName != node || !p.DeletionTimestamp.IsZero() {
			continue
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue &&
				(!found || c.LastTransitionTime.Time.Before(since)) {
				since, found = c.LastTransitionTime.Time, true
			}
		}
	}
	return since, found
}

func (r *Reconciler) gatewayNamespace() string {
	if r.GatewayNamespace != "" {
		return r.GatewayNamespace
	}
	return r.Namespace
}

// ensureMirrors mirrors every member that has an Origin to each node
// the output is wanted on. A member whose producer is gone has its
// mirrors collected by the mirror controller once they have no source;
// they are created again here when it comes back.
func (r *Reconciler) ensureMirrors(ctx context.Context, set *mxlv1alpha1.MxlFlowRedundancySet, ms []member) error {
	for _, node := range set.Status.Nodes {
		for i, m := range ms {
			if !m.origin.Found || m.origin.Node == node {
				continue // the producer is not up, or produces on that node
			}
			if err := r.ensureMirror(ctx, set, set.Spec.Members[i], m.origin.Node, node); err != nil {
				return err
			}
		}
	}
	return nil
}

// pathsDisjoint reports whether the member mirrors arriving on each
// node in status.nodes were placed on separate ports, on the receiving
// node and on every sending node. Two members sharing a port share its
// failure, and its receive buffer. A port is what placement accounts
// load on: two addresses of one device are one port.
func (r *Reconciler) pathsDisjoint(ctx context.Context, set *mxlv1alpha1.MxlFlowRedundancySet) (metav1.Condition, error) {
	var mirrors mxlv1alpha1.MxlFlowMirrorList
	if err := r.List(ctx, &mirrors, client.InNamespace(r.Namespace)); err != nil {
		return metav1.Condition{}, fmt.Errorf("list member mirrors: %w", err)
	}
	byName := make(map[string]*mxlv1alpha1.MxlFlowMirror, len(mirrors.Items))
	for i := range mirrors.Items {
		byName[mirrors.Items[i].Name] = &mirrors.Items[i]
	}
	cond := metav1.Condition{Type: mxlv1alpha1.ConditionTypePathsDisjoint, Status: metav1.ConditionTrue,
		Reason: mxlv1alpha1.ReasonDisjoint, Message: "No two member mirrors to a node share a fabric port"}
	caps := map[string]mxlv1alpha1.MxlNodeCapabilitiesStatus{}
	portOf := func(node string, provider mxlv1alpha1.MxlFabricsProvider, address string) string {
		st, ok := caps[node]
		if !ok {
			var c mxlv1alpha1.MxlNodeCapabilities
			if err := r.Get(ctx, types.NamespacedName{Name: node}, &c); err == nil {
				st = c.Status
			}
			caps[node] = st
		}
		return placement.PortOf(st, provider, address)
	}
	var sharedSource string
	unplaced := 0
	for _, node := range set.Status.Nodes {
		targets := map[string]string{}
		sources := map[[2]string]string{}
		for _, mem := range set.Spec.Members {
			ref := mxlv1alpha1.FlowRef{Domain: mem.Domain, ID: mem.FlowID}
			m, ok := byName[mxlv1alpha1.MirrorNameFor(ref, node)]
			if !ok || !m.DeletionTimestamp.IsZero() {
				continue // produced on this node, or not mirrored yet
			}
			p := m.Spec.Placement
			if p == nil {
				unplaced++
				continue
			}
			tport := portOf(node, m.Spec.Provider, p.TargetInterface)
			if other, dup := targets[tport]; dup {
				cond.Status, cond.Reason = metav1.ConditionFalse, mxlv1alpha1.ReasonSharedTargetInterface
				cond.Message = fmt.Sprintf("Members %s and %s both arrive on %s at port %s", other, ref.Name(), node, tport)
				return cond, nil
			}
			targets[tport] = ref.Name()
			key := [2]string{m.Spec.SourceNode, portOf(m.Spec.SourceNode, m.Spec.Provider, p.SourceInterface)}
			if other, dup := sources[key]; dup && sharedSource == "" {
				sharedSource = fmt.Sprintf("Members %s and %s to %s both leave %s at port %s", other, ref.Name(), node, key[0], key[1])
			}
			sources[key] = ref.Name()
		}
	}
	switch {
	case sharedSource != "":
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, mxlv1alpha1.ReasonSharedSourceInterface, sharedSource
	case unplaced > 0:
		cond.Status, cond.Reason = metav1.ConditionUnknown, mxlv1alpha1.ReasonUnplaced
		cond.Message = fmt.Sprintf("%d member mirror(s) not placed yet", unplaced)
	}
	return cond, nil
}

func (r *Reconciler) freshness(ctx context.Context) mxlv1alpha1.LeaseFreshness {
	if r.Lease == nil {
		return nil
	}
	return func(flowID, node string) (bool, time.Time, error) { return r.Lease.IsFresh(ctx, flowID, node) }
}

func (r *Reconciler) ensureMirror(ctx context.Context, set *mxlv1alpha1.MxlFlowRedundancySet, m mxlv1alpha1.RedundancyFlowRef, source, target string) error {
	ref := mxlv1alpha1.FlowRef{Domain: m.Domain, ID: m.FlowID}
	provider, err := r.provider(ctx, source, target)
	if err != nil {
		return err
	}
	name := mxlv1alpha1.MirrorNameFor(ref, target)
	var existing mxlv1alpha1.MxlFlowMirror
	err = r.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: name}, &existing)
	if err == nil {
		if existing.Spec.SourceNode == source && existing.Spec.Provider == provider {
			return nil
		}
		patch := client.MergeFrom(existing.DeepCopy())
		existing.Spec.SourceNode, existing.Spec.Provider = source, provider
		return r.Patch(ctx, &existing, patch)
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	mirror := &mxlv1alpha1.MxlFlowMirror{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: r.Namespace,
			Name:      name,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: mxlv1alpha1.GroupVersion.String(), Kind: "MxlFlowRedundancySet",
				Name: set.Name, UID: set.UID,
			}},
		},
		Spec: mxlv1alpha1.MxlFlowMirrorSpec{FlowID: m.FlowID, Domain: m.Domain, SourceNode: source, TargetNode: target, Provider: provider},
	}
	if err := r.Create(ctx, mirror); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	log.FromContext(ctx).Info("mirroring redundancy set member", "member", ref.Name(), "source", source, "target", target)
	return nil
}

// provider resolves a concrete provider from the two nodes'
// MxlNodeCapabilities, as a receiver's mirror does.
func (r *Reconciler) provider(ctx context.Context, source, target string) (mxlv1alpha1.MxlFabricsProvider, error) {
	caps := func(node string) (mxlv1alpha1.MxlNodeCapabilitiesStatus, error) {
		var c mxlv1alpha1.MxlNodeCapabilities
		if err := r.Get(ctx, types.NamespacedName{Name: node}, &c); err != nil {
			if apierrors.IsNotFound(err) {
				return mxlv1alpha1.MxlNodeCapabilitiesStatus{}, nil
			}
			return mxlv1alpha1.MxlNodeCapabilitiesStatus{}, err
		}
		return c.Status, nil
	}
	src, err := caps(source)
	if err != nil {
		return "", err
	}
	tgt, err := caps(target)
	if err != nil {
		return "", err
	}
	p, _ := selection.Resolve(src, tgt)
	return p, nil
}

// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflowredundancysets,verbs=get;list;watch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflowredundancysets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflowmirrors,verbs=get;list;watch;create;patch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlnodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

// SetupWithManager registers the controller. A set waiting for a member
// or its producer requeues itself; a change to a member's or the output's
// MxlFlow checks the set again, since members a producer restarted in
// another geometry agree again only once both definitions have followed.
// A gateway pod changing checks the sets wanted on its node.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mxlv1alpha1.MxlFlowRedundancySet{}).
		Owns(&mxlv1alpha1.MxlFlowMirror{}).
		Watches(&mxlv1alpha1.MxlFlow{}, handler.EnqueueRequestsFromMapFunc(r.setsOf)).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.setsOfNode), builder.WithPredicates(deletedOnly)).
		Watches(&mxlv1alpha1.MxlNode{}, handler.EnqueueRequestsFromMapFunc(r.setsOfNode), builder.WithPredicates(deletedOnly)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []ctrlreconcile.Request {
			return r.setsOn(ctx, obj.(*corev1.Pod).Spec.NodeName)
		}), builder.WithPredicates(predicate.NewPredicateFuncs(r.isGatewayPod))).
		Complete(r)
}

// deletedOnly passes only deletions: a node leaving is the one node
// event that changes a set.
var deletedOnly = predicate.Funcs{
	CreateFunc:  func(event.CreateEvent) bool { return false },
	UpdateFunc:  func(event.UpdateEvent) bool { return false },
	GenericFunc: func(event.GenericEvent) bool { return false },
}

// setsOfNode maps a deleted Node or MxlNode to the sets that list it.
func (r *Reconciler) setsOfNode(ctx context.Context, obj client.Object) []ctrlreconcile.Request {
	return r.setsOn(ctx, obj.GetName())
}

// isGatewayPod reports whether obj is one of the gateway pods OutputReady
// is judged by.
func (r *Reconciler) isGatewayPod(obj client.Object) bool {
	return obj.GetNamespace() == r.gatewayNamespace() &&
		obj.GetLabels()["app.kubernetes.io/component"] == gatewayComponent
}

// setsOn maps a node to the sets that list it in status.nodes.
func (r *Reconciler) setsOn(ctx context.Context, node string) []ctrlreconcile.Request {
	if node == "" {
		return nil
	}
	var sets mxlv1alpha1.MxlFlowRedundancySetList
	if err := r.List(ctx, &sets); err != nil {
		log.FromContext(ctx).Error(err, "list redundancy sets for a node", "node", node)
		return nil
	}
	var reqs []ctrlreconcile.Request
	for _, s := range sets.Items {
		if slices.Contains(s.Status.Nodes, node) {
			reqs = append(reqs, ctrlreconcile.Request{NamespacedName: types.NamespacedName{Name: s.Name}})
		}
	}
	return reqs
}

// setsOf maps an MxlFlow to the sets that name it as a member or output.
func (r *Reconciler) setsOf(ctx context.Context, obj client.Object) []ctrlreconcile.Request {
	var sets mxlv1alpha1.MxlFlowRedundancySetList
	if err := r.List(ctx, &sets); err != nil {
		log.FromContext(ctx).Error(err, "list redundancy sets for a flow", "flow", obj.GetName())
		return nil
	}
	var reqs []ctrlreconcile.Request
	for _, s := range sets.Items {
		refs := append([]mxlv1alpha1.RedundancyFlowRef{s.Spec.Output}, s.Spec.Members...)
		for _, ref := range refs {
			if (mxlv1alpha1.FlowRef{Domain: ref.Domain, ID: ref.FlowID}).Name() == obj.GetName() {
				reqs = append(reqs, ctrlreconcile.Request{NamespacedName: types.NamespacedName{Name: s.Name}})
				break
			}
		}
	}
	return reqs
}
