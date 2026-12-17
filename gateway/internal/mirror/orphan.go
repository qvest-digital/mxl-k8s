package mirror

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/qvest-digital/mxl-k8s/api/mxlnode"
)

// orphanRecheckInterval re-examines a deleting foreign mirror on a
// timer, because a node's deletion raises no event on the mirror.
const orphanRecheckInterval = time.Minute

// nodeGone reports whether the named node has departed. The reads
// bypass the manager cache so a DaemonSet does not carry cluster-wide
// Node and MxlNode informers for a lookup that only fires while a
// mirror is deleting. An empty nodeName reports false: a mirror with
// no node recorded has no owner to be orphaned from.
func nodeGone(ctx context.Context, reader client.Reader, nodeName string) (bool, error) {
	return mxlnode.Gone(ctx, reader, nodeName)
}
