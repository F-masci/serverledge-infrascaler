package provider

import "context"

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
