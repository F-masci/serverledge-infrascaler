package infracontroller

import "context"

// NodeState represents the lifecycle phase of a node managed by the Infra Controller.
type NodeState string

const (
	// NodeStateProvisioning means capacity has been requested and quota is reserved,
	// but the node has not yet registered in etcd as ready to serve traffic.
	NodeStateProvisioning NodeState = "provisioning"
	// NodeStateReady means the node is registered and eligible to serve invocations.
	NodeStateReady NodeState = "ready"
	// NodeStateDraining means the node has been deregistered and is waiting for
	// in-flight requests to finish before termination.
	NodeStateDraining NodeState = "draining"
)

// ProvisionSpec describes the Serverledge worker node to allocate in the datacenter.
type ProvisionSpec struct {
	NodeName    string
	Area        string
	RingID      string
	Arch        string
	MemoryMB    int64
	CPUs        float64
	EtcdAddress string
	ExtraEnv    []string
}

// NodeRef uniquely identifies a provisioned node in both Serverledge and the backing provider.
type NodeRef struct {
	NodeName   string
	ProviderID string
	APIURL     string
}

// NodeProvider abstracts the underlying datacenter/infrastructure resource manager
// (e.g., Docker containers, cloud VMs, OpenStack, Kubernetes, or bare-metal power control).
type NodeProvider interface {
	// ProvisionNode allocates and starts a new Serverledge worker node.
	ProvisionNode(ctx context.Context, spec ProvisionSpec) (NodeRef, error)
	// TerminateNode stops and releases a previously provisioned worker node.
	TerminateNode(ctx context.Context, ref NodeRef) error
}
