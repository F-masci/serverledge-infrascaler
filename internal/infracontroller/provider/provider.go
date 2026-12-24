package provider

import (
	"context"
	"fmt"
	"strings"
)

// ProvisionSpec describes the Serverledge worker node to allocate in the datacenter.
type ProvisionSpec struct {
	NodeName    string
	Area        string
	RingID      string
	Arch        string
	Flavor      string
	MemoryMB    int64
	CPUs        float64
	Weight      int
	EtcdAddress string
	ExtraEnv    []string
}

// NodeRef uniquely identifies a provisioned node in both Serverledge and the backing provider.
type NodeRef struct {
	NodeName   string
	ProviderID string
	APIURL     string
}

// NodeProvider abstracts the underlying datacenter/infrastructure resource manager.
type NodeProvider interface {
	// ProvisionNode allocates and starts a new Serverledge worker node.
	// A nonempty ProviderID on error identifies a partial allocation for cleanup.
	ProvisionNode(ctx context.Context, spec ProvisionSpec) (NodeRef, error)
	// TerminateNode stops and releases a previously provisioned worker node.
	TerminateNode(ctx context.Context, ref NodeRef) error
}

// StandbyNodeProvider is an optional interface implemented by NodeProviders
// that support suspending and rapidly resuming worker nodes.
type StandbyNodeProvider interface {
	// SuspendNode pauses an already drained worker node in place without destroying it.
	SuspendNode(ctx context.Context, ref NodeRef) error
	// ResumeNode unpauses a previously suspended worker node so it can rejoin its ring.
	ResumeNode(ctx context.Context, ref NodeRef) error
}

// workerTOML renders a complete Serverledge TOML config for a native worker process.
func workerTOML(apiHost string, spec ProvisionSpec, apiPort, udpPort int) string {
	var b strings.Builder
	if spec.EtcdAddress != "" {
		fmt.Fprintf(&b, "etcd.address = %q\n", spec.EtcdAddress)
	}
	if apiHost != "" {
		fmt.Fprintf(&b, "api.ip = %q\n", apiHost)
	}
	fmt.Fprintf(&b, "api.port = %d\n", apiPort)
	fmt.Fprintf(&b, "registry.udp.port = %d\n", udpPort)
	fmt.Fprintf(&b, "registry.area = %q\n", spec.Area)
	fmt.Fprintf(&b, "registry.node.id = %q\n", spec.NodeName)
	if spec.Arch != "" {
		fmt.Fprintf(&b, "node.architecture = %q\n", spec.Arch)
	}
	fmt.Fprintf(&b, "node.machine_tag = %q\n", spec.RingID)
	fmt.Fprintf(&b, "node.weight = %d\n", spec.Weight)
	if spec.Flavor != "" {
		fmt.Fprintf(&b, "node.flavor = %q\n", spec.Flavor)
	}
	fmt.Fprintf(&b, "scheduler.policy = \"default\"\n")
	fmt.Fprintf(&b, "scheduler.queue.capacity = 2\n")
	fmt.Fprintf(&b, "container.pool.memory = %d\n", spec.MemoryMB)
	fmt.Fprintf(&b, "container.pool.cpus = %.2f\n", spec.CPUs)
	fmt.Fprintf(&b, "container.expiration = 2\n")
	fmt.Fprintf(&b, "janitor.interval = 1\n")
	fmt.Fprintf(&b, "registry.monitoring.interval = 2\n")
	fmt.Fprintf(&b, "registry.nearby.interval = 2\n")
	fmt.Fprintf(&b, "metrics.enabled = false\n")
	fmt.Fprintf(&b, "profiling.enabled = false\n")
	fmt.Fprintf(&b, "factory.images.refresh = false\n")
	return b.String()
}
