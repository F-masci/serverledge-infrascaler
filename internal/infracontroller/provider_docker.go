package infracontroller

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
)

const (
	defaultDockerAPIPort     = 1323
	defaultDockerUDPPort     = 9876
	defaultDockerStopTimeout = 10 * time.Second
)

// DockerProviderConfig configures how DockerNodeProvider launches Serverledge worker containers.
type DockerProviderConfig struct {
	// Image is the Docker image containing the Serverledge node binary (required).
	Image string
	// Network is the optional Docker network to attach the worker container to.
	Network string
	// DockerSocketPath is the host Docker socket mounted into the worker so it can run function containers.
	DockerSocketPath string
	// APIPort and UDPPort are the ports exposed inside the worker container.
	APIPort int
	UDPPort int
	// StopTimeout bounds how long Docker waits before force-killing a container on TerminateNode.
	StopTimeout time.Duration
	// ExtraEnv appends additional KEY=VALUE environment variables to every provisioned worker.
	ExtraEnv []string
}

// DockerNodeProvider implements NodeProvider by provisioning and terminating
// Serverledge worker nodes as Docker containers via the local Docker Engine API.
type DockerNodeProvider struct {
	cli *client.Client
	cfg DockerProviderConfig
}

// NewDockerNodeProvider initializes a Docker client from the environment and
// returns a ready-to-use DockerNodeProvider.
func NewDockerNodeProvider(cfg DockerProviderConfig) (*DockerNodeProvider, error) {
	if cfg.Image == "" {
		return nil, fmt.Errorf("docker image is required")
	}
	if cfg.APIPort <= 0 {
		cfg.APIPort = defaultDockerAPIPort
	}
	if cfg.UDPPort <= 0 {
		cfg.UDPPort = defaultDockerUDPPort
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

// ProvisionNode creates and starts a Serverledge worker container configured for spec.
func (p *DockerNodeProvider) ProvisionNode(ctx context.Context, spec ProvisionSpec) (NodeRef, error) {
	env := p.buildContainerEnv(spec)
	resources := buildDockerResources(spec)

	hostCfg := &container.HostConfig{
		Resources: resources,
	}
	if p.cfg.DockerSocketPath != "" {
		// Serverledge worker nodes need access to the Docker daemon to spawn function containers.
		hostCfg.Binds = []string{
			fmt.Sprintf("%s:/var/run/docker.sock", p.cfg.DockerSocketPath),
		}
	}

	var netCfg *network.NetworkingConfig
	if p.cfg.Network != "" {
		netCfg = &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				p.cfg.Network: {},
			},
		}
	}

	contCfg := &container.Config{
		Image: p.cfg.Image,
		Env:   env,
		Labels: map[string]string{
			"serverledge.managed":   "true",
			"serverledge.area":      spec.Area,
			"serverledge.ring_id":   spec.RingID,
			"serverledge.node_name": spec.NodeName,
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
	}, nil
}

// TerminateNode stops and removes the Docker container associated with ref.
func (p *DockerNodeProvider) TerminateNode(ctx context.Context, ref NodeRef) error {
	targetID := ref.ProviderID
	if targetID == "" {
		targetID = ref.NodeName
	}
	if targetID == "" {
		return fmt.Errorf("cannot terminate node with empty provider ID and node name")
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

// buildContainerEnv builds the environment variable list passed to the worker container.
func (p *DockerNodeProvider) buildContainerEnv(spec ProvisionSpec) []string {
	env := []string{
		"REGISTRY_AREA=" + spec.Area,
		"REGISTRY_NODE_ID=" + spec.NodeName,
		"MACHINE_TAG=" + spec.RingID,
		"NODE_ARCHITECTURE=" + spec.Arch,
		"API_PORT=" + strconv.Itoa(p.cfg.APIPort),
		"LISTEN_UDP_PORT=" + strconv.Itoa(p.cfg.UDPPort),
		"POOL_MEMORY_MB=" + strconv.FormatInt(spec.MemoryMB, 10),
		"POOL_CPUS=" + strconv.FormatFloat(spec.CPUs, 'f', -1, 64),
	}
	if spec.EtcdAddress != "" {
		env = append(env, "ETCD_ADDRESS="+spec.EtcdAddress)
	}
	env = append(env, p.cfg.ExtraEnv...)
	env = append(env, spec.ExtraEnv...)
	return env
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
