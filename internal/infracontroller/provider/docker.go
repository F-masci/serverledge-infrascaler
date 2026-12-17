package provider

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
)

const (
	defaultDockerBaseAPIPort = 13320
	defaultDockerBaseUDPPort = 19890
	defaultDockerStopTimeout = 10 * time.Second
)

// DockerProviderConfig configures how DockerNodeProvider launches Serverledge worker containers.
type DockerProviderConfig struct {
	// Image is the Docker image containing the Serverledge node binary (required).
	Image string
	// Network is the optional user-defined Docker bridge network to attach workers to.
	Network string
	// NetworkMode overrides the container network mode (e.g., "host" for local lab setups).
	NetworkMode string
	// DockerSocketPath is the host Docker socket mounted into the worker so it can run function containers.
	DockerSocketPath string
	// DockerGID is an optional numeric GID added via group_add so non-root workers can access DockerSocketPath.
	DockerGID string
	// SecurityOpt adds optional container security options (e.g., "label=disable" on SELinux hosts).
	SecurityOpt []string
	// BaseAPIPort and BaseUDPPort are the starting ports allocated sequentially to provisioned workers.
	BaseAPIPort int
	BaseUDPPort int
	// StopTimeout bounds how long Docker waits before force-killing a container on TerminateNode.
	StopTimeout time.Duration
	// ExtraEnv appends additional KEY=VALUE environment variables to every provisioned worker.
	ExtraEnv []string
}

// DockerNodeProvider implements NodeProvider by provisioning and terminating
// Serverledge worker nodes as Docker containers via the local Docker Engine API.
type DockerNodeProvider struct {
	mu             sync.Mutex
	cli            *client.Client
	cfg            DockerProviderConfig
	nextPortOffset int
}

// NewDockerNodeProvider initializes a Docker client from the environment and
// returns a ready-to-use DockerNodeProvider.
func NewDockerNodeProvider(cfg DockerProviderConfig) (*DockerNodeProvider, error) {
	if cfg.Image == "" {
		return nil, fmt.Errorf("docker image is required")
	}
	if cfg.BaseAPIPort <= 0 {
		cfg.BaseAPIPort = defaultDockerBaseAPIPort
	}
	if cfg.BaseUDPPort <= 0 {
		cfg.BaseUDPPort = defaultDockerBaseUDPPort
	}
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = defaultDockerStopTimeout
	}

	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("failed to initialize docker client: %w", err)
	}

	return &DockerNodeProvider{
		cli: cli,
		cfg: cfg,
	}, nil
}

// Close releases the underlying Docker client resources.
func (p *DockerNodeProvider) Close() error {
	if p.cli == nil {
		return nil
	}
	return p.cli.Close()
}

// allocatePorts returns a unique (apiPort, udpPort) pair for a newly provisioned worker container.
func (p *DockerNodeProvider) allocatePorts() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	offset := p.nextPortOffset
	p.nextPortOffset++
	return p.cfg.BaseAPIPort + offset, p.cfg.BaseUDPPort + offset
}

// ProvisionNode creates and starts a Serverledge worker container configured for spec.
// It writes a self-contained Serverledge TOML configuration inside the container so
// Viper loads all node, etcd, and resource settings cleanly without host bind mounts.
func (p *DockerNodeProvider) ProvisionNode(ctx context.Context, spec ProvisionSpec) (NodeRef, error) {
	apiPort, udpPort := p.allocatePorts()
	tomlCfg := buildWorkerTOML(spec, apiPort, udpPort)
	startCmd := fmt.Sprintf("cat <<'EOF' > /tmp/node.toml\n%sEOF\nexec /usr/local/bin/serverledge /tmp/node.toml", tomlCfg)

	hostCfg := &container.HostConfig{
		Resources:   buildDockerResources(spec),
		SecurityOpt: p.cfg.SecurityOpt,
	}
	if p.cfg.NetworkMode != "" {
		hostCfg.NetworkMode = container.NetworkMode(p.cfg.NetworkMode)
	}
	if p.cfg.DockerGID != "" && p.cfg.DockerGID != "0" {
		// Grant the non-root serverledge user access to the mounted host Docker socket.
		hostCfg.GroupAdd = []string{p.cfg.DockerGID}
	}
	if p.cfg.DockerSocketPath != "" {
		// Serverledge worker nodes need access to the Docker daemon to spawn function containers.
		hostCfg.Binds = []string{
			fmt.Sprintf("%s:/var/run/docker.sock", p.cfg.DockerSocketPath),
		}
	}

	var netCfg *network.NetworkingConfig
	if p.cfg.Network != "" && p.cfg.NetworkMode == "" {
		netCfg = &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				p.cfg.Network: {},
			},
		}
	}

	contCfg := &container.Config{
		Image:      p.cfg.Image,
		Entrypoint: []string{"/bin/sh", "-c"},
		Cmd:        []string{startCmd},
		Env:        append(append([]string(nil), p.cfg.ExtraEnv...), spec.ExtraEnv...),
		Labels: map[string]string{
			"serverledge.managed":   "true",
			"serverledge.area":      spec.Area,
			"serverledge.ring_id":   spec.RingID,
			"serverledge.node_name": spec.NodeName,
			"serverledge.flavor":    spec.Flavor,
		},
	}

	created, err := p.cli.ContainerCreate(ctx, contCfg, hostCfg, netCfg, nil, spec.NodeName)
	if err != nil {
		return NodeRef{}, fmt.Errorf("docker create container %s: %w", spec.NodeName, err)
	}

	if err := p.cli.ContainerStart(ctx, created.ID, container.StartOptions{}); err != nil {
		// Clean up the created container if startup fails so no orphan container lingers.
		_ = p.cli.ContainerRemove(context.Background(), created.ID, container.RemoveOptions{Force: true})
		return NodeRef{}, fmt.Errorf("docker start container %s: %w", spec.NodeName, err)
	}

	return NodeRef{
		NodeName:   spec.NodeName,
		ProviderID: created.ID,
		APIURL:     fmt.Sprintf("http://127.0.0.1:%d", apiPort),
	}, nil
}

// TerminateNode stops and removes the Docker container associated with ref.
func (p *DockerNodeProvider) resolveTargetID(ctx context.Context, ref NodeRef) (string, error) {
	targetID := ref.ProviderID
	if targetID == "" && ref.NodeName != "" {
		resolved, err := p.resolveContainerID(ctx, ref.NodeName)
		if err == nil && resolved != "" {
			targetID = resolved
		} else {
			targetID = ref.NodeName
		}
	}
	if targetID == "" {
		return "", fmt.Errorf("empty provider ID and node name")
	}
	return targetID, nil
}

// TerminateNode stops and removes the Docker container corresponding to ref.
// If ref.ProviderID is empty (e.g., for an initial worker started by Docker Compose),
// it resolves the container ID by serverledge.node_name or com.docker.compose.service label.
func (p *DockerNodeProvider) TerminateNode(ctx context.Context, ref NodeRef) error {
	targetID, err := p.resolveTargetID(ctx, ref)
	if err != nil {
		return fmt.Errorf("cannot terminate node: %w", err)
	}

	timeoutSecs := int(p.cfg.StopTimeout.Seconds())
	if timeoutSecs <= 0 {
		timeoutSecs = int(defaultDockerStopTimeout.Seconds())
	}
	// Stop gracefully first (SIGTERM), then force-remove container and anonymous volumes.
	_ = p.cli.ContainerStop(ctx, targetID, container.StopOptions{Timeout: &timeoutSecs})
	if err := p.cli.ContainerRemove(ctx, targetID, container.RemoveOptions{
		RemoveVolumes: true,
		Force:         true,
	}); err != nil {
		return fmt.Errorf("docker remove container %s: %w", targetID, err)
	}

	return nil
}

// SuspendNode pauses the Docker container corresponding to ref (STANDBY / PAUSED).
func (p *DockerNodeProvider) SuspendNode(ctx context.Context, ref NodeRef) error {
	targetID, err := p.resolveTargetID(ctx, ref)
	if err != nil {
		return fmt.Errorf("cannot suspend node: %w", err)
	}
	if err := p.cli.ContainerPause(ctx, targetID); err != nil {
		return fmt.Errorf("docker pause container %s: %w", targetID, err)
	}
	return nil
}

// ResumeNode unpauses a previously paused Docker container corresponding to ref.
func (p *DockerNodeProvider) ResumeNode(ctx context.Context, ref NodeRef) error {
	targetID, err := p.resolveTargetID(ctx, ref)
	if err != nil {
		return fmt.Errorf("cannot resume node: %w", err)
	}
	if err := p.cli.ContainerUnpause(ctx, targetID); err != nil {
		return fmt.Errorf("docker unpause container %s: %w", targetID, err)
	}
	return nil
}

// resolveContainerID finds an existing container ID matching nodeName by managed label,
// Docker Compose service label, or container name.
func (p *DockerNodeProvider) resolveContainerID(ctx context.Context, nodeName string) (string, error) {
	labelQueries := []string{
		"serverledge.node_name=" + nodeName,
		"com.docker.compose.service=" + nodeName,
	}
	for _, label := range labelQueries {
		list, err := p.cli.ContainerList(ctx, container.ListOptions{
			All:     true,
			Filters: filters.NewArgs(filters.Arg("label", label)),
		})
		if err == nil && len(list) > 0 {
			return list[0].ID, nil
		}
	}
	return "", fmt.Errorf("container not found for node %q", nodeName)
}

// buildWorkerTOML renders a complete Serverledge TOML config for a dynamically provisioned worker.
func buildWorkerTOML(spec ProvisionSpec, apiPort, udpPort int) string {
	var b strings.Builder
	if spec.EtcdAddress != "" {
		fmt.Fprintf(&b, "etcd.address = %q\n", spec.EtcdAddress)
	}
	fmt.Fprintf(&b, "api.ip = \"127.0.0.1\"\n")
	fmt.Fprintf(&b, "api.port = %d\n", apiPort)
	fmt.Fprintf(&b, "registry.udp.port = %d\n", udpPort)
	fmt.Fprintf(&b, "registry.area = %q\n", spec.Area)
	fmt.Fprintf(&b, "registry.node.id = %q\n", spec.NodeName)
	fmt.Fprintf(&b, "node.architecture = %q\n", spec.Arch)
	fmt.Fprintf(&b, "node.machine_tag = %q\n", spec.RingID)
	fmt.Fprintf(&b, "node.weight = %d\n", spec.Weight)
	fmt.Fprintf(&b, "node.flavor = %q\n", spec.Flavor)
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

// buildDockerResources translates ProvisionSpec CPU and memory limits into Docker cgroup settings.
func buildDockerResources(spec ProvisionSpec) container.Resources {
	res := container.Resources{}
	if spec.MemoryMB > 0 {
		res.Memory = spec.MemoryMB * 1024 * 1024
	}
	if spec.CPUs > 0 {
		res.CPUPeriod = 50000
		res.CPUQuota = int64(50000.0 * spec.CPUs)
	}
	return res
}
