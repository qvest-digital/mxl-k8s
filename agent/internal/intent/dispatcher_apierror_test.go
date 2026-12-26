package intent

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/qvest-digital/mxl-k8s/agent/internal/podlookup"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

type podAnswer struct {
	pod *corev1.Pod
	err error
}

func (p podAnswer) PodForPID(context.Context, int32) (*corev1.Pod, error) { return p.pod, p.err }

type leaseAnswer struct{ err error }

func (l leaseAnswer) IsFresh(context.Context, string, string) (bool, time.Time, error) {
	return false, time.Time{}, l.err
}

// The open trigger asks again only for an error that says when. A failed
// API call says nothing about the flow, so whichever call of a request it
// hits, the error says so, as does one for an origin that may renew its
// Lease; an answer about the object or the pod does not. None of them is a
// limit, so none is recorded on the pod as one.
func TestMaterialize_FailedAPICallCouldPass(t *testing.T) {
	down := errors.New("client rate limiter Wait returned an error: context deadline exceeded")
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "mxlflowmirrors"}, "m", errors.New("no"))
	on := func(o, want client.Object) bool { return fmt.Sprintf("%T", o) == fmt.Sprintf("%T", want) }
	get := func(kind client.Object, err error) interceptor.Funcs {
		return interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if on(o, kind) {
				return err
			}
			return c.Get(ctx, k, o, opts...)
		}}
	}
	create := func(err error) interceptor.Funcs {
		return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if on(o, &mxlv1alpha1.MxlFlowMirror{}) {
				return err
			}
			return c.Create(ctx, o, opts...)
		}}
	}
	for name, tc := range map[string]struct {
		funcs  interceptor.Funcs
		podErr error
		lease  LeaseChecker
		passes bool
	}{
		"flow":         {funcs: get(&mxlv1alpha1.MxlFlow{}, down), passes: true},
		"mirror":       {funcs: get(&mxlv1alpha1.MxlFlowMirror{}, down), passes: true},
		"capabilities": {funcs: get(&mxlv1alpha1.MxlNodeCapabilities{}, down), passes: true},
		"create":       {funcs: create(down), passes: true},
		"mirror count": {funcs: interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return down
		}}, passes: true},
		"pod list":         {podErr: fmt.Errorf("%w: %w", podlookup.ErrList, down), passes: true},
		"lease":            {lease: leaseAnswer{err: down}, passes: true},
		"expired lease":    {lease: leaseAnswer{}, passes: true},
		"create invalid":   {funcs: create(apierrors.NewInvalid(schema.GroupKind{Kind: "MxlFlowMirror"}, "m", nil))},
		"no such pod":      {podErr: errors.New("no pod with uid u on node n-target")},
		"create forbidden": {funcs: create(forbidden)},
	} {
		t.Run(name, func(t *testing.T) {
			flow := &mxlv1alpha1.MxlFlow{
				ObjectMeta: metav1.ObjectMeta{Name: flowID},
				Spec:       mxlv1alpha1.MxlFlowSpec{ID: flowID},
				Status: mxlv1alpha1.MxlFlowStatus{Locations: []mxlv1alpha1.MxlFlowLocation{
					{NodeName: "n-src", Phase: mxlv1alpha1.MxlFlowLocationOrigin}}},
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "reader", UID: "uid"}}
			stored := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(flow).Build()
			d := &Dispatcher{
				Client:     interceptor.NewClient(stored, tc.funcs),
				Resolver:   podAnswer{pod: pod, err: tc.podErr},
				DomainPath: t.TempDir(),
				NodeName:   "n-target",
				Lease:      tc.lease,
				Limits:     Limits{PerPod: 64},
			}
			err := d.Materialize(context.Background(), 77, d.DomainPath+"/"+flowID+".mxl-flow/data")
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrMirrorNotReady)
			var r interface{ RetryAfter() time.Duration }
			require.Equal(t, tc.passes, errors.As(err, &r), "%v", err)
			if tc.passes {
				assert.Positive(t, r.RetryAfter())
			}
			var events corev1.EventList
			require.NoError(t, stored.List(context.Background(), &events))
			assert.Empty(t, events.Items)
		})
	}
}
