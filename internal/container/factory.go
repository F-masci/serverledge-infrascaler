package container

import (
	"io"
	"sync"

	"github.com/serverledge-faas/serverledge/internal/profiling"
	"github.com/serverledge-faas/serverledge/internal/stats/worker"
)

// A Factory to create and manage container.
type Factory interface {
	Create(string, *ContainerOptions) (ContainerID, error)

	CopyToContainer(ContainerID, io.Reader, string) error

	Start(ContainerID) error

	Destroy(ContainerID) error

	HasImage(string) bool

	PullImage(string) error

	GetIPAddress(ContainerID) (string, error)

	GetMemoryMB(id ContainerID) (int64, error)

	GetLog(id ContainerID) (string, error)

	GetResourceSnapshot(id ContainerID) (profiling.ResourceSnapshot, error)

	GetImageArchitectures(string) ([]string, error)
}

// ContainerOptions contains options for container creation.
type ContainerOptions struct {
	imagePull bool
	Cmd       []string
	Env       []string
	MemoryMB  int64
	CPUQuota  float64
}

type ContainerID = string

type Container struct {
	SingleUse      bool // Never share or return this container to the idle pool.
	Docker         *worker.DockerTiming
	Lifecycle      worker.Lifecycle
	ID             ContainerID
	RequestsCount  int16
	ExpirationTime int64

	// profilingMu serializes the complete profiling window for this
	// container: snapshot before, invocation, and snapshot after. It is
	// intentionally per-container so different containers can still be
	// profiled in parallel.
	profilingMu sync.Mutex
}

// cf is the container factory for the node
var cf Factory

func GetFactory() Factory {
	return cf
}
