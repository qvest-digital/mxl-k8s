package placement

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var placementSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
	Name: "mxl_operator_mirror_placement_seconds",
	Help: "Time from a mirror's creation to the operator writing its placement.",
	// From the operator's own reconcile, milliseconds, to a mirror
	// that waited out the demand wait or a node's first probe.
	Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300},
})

// Fabric series are bounded by the nodes reporting capabilities and by
// the ports and shared budgets each reports, in both directions.
var (
	descPortCommittedBits = prometheus.NewDesc("mxl_operator_port_committed_bits_per_second",
		"Demand of the mirrors placed on a fabric port, per direction. A port is the device the provider names, or the address where it names none.",
		[]string{"node", "port", "direction"}, nil)
	descPortMirrors = prometheus.NewDesc("mxl_operator_port_mirrors",
		"Mirrors placed on a fabric port, per direction.",
		[]string{"node", "port", "direction"}, nil)
	descPortPlannableBits = prometheus.NewDesc("mxl_operator_port_plannable_bits_per_second",
		"Capacity times maximum utilization of a fabric port; absent when its capacity is unknown.",
		[]string{"node", "port"}, nil)
	descPortCapacityBits = prometheus.NewDesc("mxl_operator_port_capacity_bits_per_second",
		"Capacity of a fabric port per direction, as its node reports it; absent when unknown.",
		[]string{"node", "port"}, nil)
	descNodeUtilization = prometheus.NewDesc("mxl_operator_node_max_utilization_ratio",
		"Share of a capacity placement commits on a node: the node's own maximum utilization, or the operator's where the node sets none.",
		[]string{"node"}, nil)
	descBudgetCapacityBits = prometheus.NewDesc("mxl_operator_budget_capacity_bits_per_second",
		"Capacity of a shared budget a node reports.",
		[]string{"node", "budget", "scope", "mode"}, nil)
	descBudgetPlannableBits = prometheus.NewDesc("mxl_operator_budget_plannable_bits_per_second",
		"Capacity times maximum utilization of a shared budget.",
		[]string{"node", "budget", "scope", "mode"}, nil)
	descBudgetCommittedBits = prometheus.NewDesc("mxl_operator_budget_committed_bits_per_second",
		"Demand of the mirrors placed on the interfaces drawing on a shared budget, per direction. A budget's mode says which directions count against it.",
		[]string{"node", "budget", "scope", "mode", "direction"}, nil)
)

func init() {
	metrics.Registry.MustRegister(placementSeconds)
}

func (c *StatusCollector) collectFabric(l *Ledger, gauge func(*prometheus.Desc, float64, ...string)) {
	for name, n := range l.nodes {
		util := n.utilization(c.Settings.MaxUtilizationPercent)
		gauge(descNodeUtilization, float64(util)/100, name)
		seenPorts := map[string]struct{}{}
		for _, p := range n.Status.Providers {
			for _, i := range p.Interfaces {
				port := Port(i)
				if _, seen := seenPorts[port]; seen {
					continue
				}
				seenPorts[port] = struct{}{}
				eg, egN := l.Egress(name, port)
				in, inN := l.Ingress(name, port)
				gauge(descPortCommittedBits, float64(eg), name, port, "egress")
				gauge(descPortMirrors, float64(egN), name, port, "egress")
				gauge(descPortCommittedBits, float64(in), name, port, "ingress")
				gauge(descPortMirrors, float64(inN), name, port, "ingress")
				if i.CapacityBitsPerSecond > 0 {
					gauge(descPortPlannableBits, float64(plannable(i.CapacityBitsPerSecond, util)), name, port)
					gauge(descPortCapacityBits, float64(i.CapacityBitsPerSecond), name, port)
				}
			}
		}
		for _, b := range n.Status.Budgets {
			labels := []string{name, b.Name, string(b.Scope), string(b.Mode)}
			gauge(descBudgetCapacityBits, float64(b.CapacityBitsPerSecond), labels...)
			gauge(descBudgetPlannableBits, float64(plannable(b.CapacityBitsPerSecond, util)), labels...)
			eg, in := l.BudgetLoad(name, b.Name)
			gauge(descBudgetCommittedBits, float64(eg), append(labels, "egress")...)
			gauge(descBudgetCommittedBits, float64(in), append(labels, "ingress")...)
		}
	}
}
