package provider

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"os"
	"strings"
)

const (
	KindAWS         = "aws"
	KindGCP         = "gcp"
	KindDocker      = "docker"
	KindFirecracker = "firecracker"
	KindHost        = "host"
)

// Config centralizes provider selection and per-backend settings.
type Config struct {
	Kind                        string
	BaseAPIPort                 int
	BaseUDPPort                 int
	Docker                      DockerProviderConfig
	Firecracker                 FirecrackerProviderConfig
	Host                        HostProviderConfig
	Cloud                       CloudConfig
	AWSRegion, AWSSecurityGroup string
	GCPProject, GCPZone         string

	dockerSecurityOpt string
}

// DefaultConfig returns a Config pre-populated with safe defaults for all providers.
func DefaultConfig() Config {
	return Config{
		Kind:        KindDocker,
		BaseAPIPort: defaultDockerBaseAPIPort,
		BaseUDPPort: defaultDockerBaseUDPPort,
		Docker:      DefaultDockerConfig(),
		Firecracker: DefaultFirecrackerConfig(),
		Host:        DefaultHostConfig(),
	}
}

// DefaultDockerConfig returns the default settings for DockerNodeProvider.
func DefaultDockerConfig() DockerProviderConfig {
	return DockerProviderConfig{
		Image:            "serverledge:latest",
		DockerSocketPath: "/var/run/docker.sock",
		BaseAPIPort:      defaultDockerBaseAPIPort,
		BaseUDPPort:      defaultDockerBaseUDPPort,
		StopTimeout:      defaultDockerStopTimeout,
	}
}

// DefaultFirecrackerConfig returns the default settings for FirecrackerNodeProvider.
func DefaultFirecrackerConfig() FirecrackerProviderConfig {
	return FirecrackerProviderConfig{
		FirecrackerBin:   defaultFCBin,
		WorkDir:          defaultFCWorkDir,
		SubnetPrefix:     defaultFCSubnetPrefix,
		GatewayIP:        defaultFCGatewayIP,
		FirstHostOctet:   defaultFCFirstHostOctet,
		NetmaskBits:      defaultFCNetmaskBits,
		TapPrefix:        defaultFCTapPrefix,
		APIPort:          defaultFCAPIPort,
		UDPPort:          defaultFCUDPPort,
		MemoryOverheadMB: defaultFCMemoryOverheadMB,
		BootArgsExtra:    "console=ttyS0 reboot=k panic=1 pci=off init=/sbin/init-serverledge",
		MaxSlots:         64,
	}
}

// DefaultHostConfig returns the default settings for HostNodeProvider.
func DefaultHostConfig() HostProviderConfig {
	return HostProviderConfig{
		ServerledgeBin: defaultHostServerledgeBin,
		WorkDir:        defaultHostWorkDir,
		BaseAPIPort:    defaultHostBaseAPIPort,
		BaseUDPPort:    defaultHostBaseUDPPort,
		MaxSlots:       defaultHostMaxSlots,
		StopTimeout:    defaultHostStopTimeout,
	}
}

// RegisterFlags binds all provider selection and backend-specific flags to fs.
func RegisterFlags(fs *flag.FlagSet, cfg *Config) {
	fs.StringVar(&cfg.Kind, "provider", cfg.Kind, "node provider backend: docker | firecracker | host | aws | gcp")
	fs.IntVar(&cfg.BaseAPIPort, "base-api-port", cfg.BaseAPIPort, "starting HTTP API port for provisioned worker nodes (docker/host)")
	fs.IntVar(&cfg.BaseUDPPort, "base-udp-port", cfg.BaseUDPPort, "starting UDP status port for provisioned worker nodes (docker/host)")

	fs.StringVar(&cfg.Cloud.Cluster, "cloud-cluster", cfg.Cloud.Cluster, "stable deployment ID for VM ownership")
	fs.StringVar(&cfg.Cloud.Image, "cloud-image", cfg.Cloud.Image, "EC2 AMI ID or GCE image resource path")
	fs.StringVar(&cfg.Cloud.Subnet, "cloud-subnet", cfg.Cloud.Subnet, "EC2 subnet ID or GCE subnetwork resource path")
	fs.StringVar(&cfg.Cloud.MachineType, "cloud-machine-type", cfg.Cloud.MachineType, "default EC2 instance type or GCE machine type")
	fs.Func("cloud-flavor", "repeatable mapping flavor=machine-type", func(value string) error {
		name, machine, ok := strings.Cut(value, "=")
		if !ok || name == "" || machine == "" {
			return errors.New("expected flavor=machine-type")
		}
		if cfg.Cloud.MachineTypes == nil {
			cfg.Cloud.MachineTypes = make(map[string]string)
		}
		if _, ok := cfg.Cloud.MachineTypes[name]; ok {
			return fmt.Errorf("duplicate cloud flavor %q", name)
		}
		cfg.Cloud.MachineTypes[name] = machine
		return nil
	})
	fs.StringVar(&cfg.AWSRegion, "aws-region", cfg.AWSRegion, "AWS region")
	fs.StringVar(&cfg.AWSSecurityGroup, "aws-security-group", cfg.AWSSecurityGroup, "EC2 worker security group ID")
	fs.StringVar(&cfg.GCPProject, "gcp-project", cfg.GCPProject, "GCP project ID")
	fs.StringVar(&cfg.GCPZone, "gcp-zone", cfg.GCPZone, "Compute Engine zone")

	// Docker provider flags
	fs.StringVar(&cfg.Docker.Image, "docker-image", cfg.Docker.Image, "Docker image used by DockerNodeProvider")
	fs.StringVar(&cfg.Docker.Network, "docker-network", cfg.Docker.Network, "optional Docker bridge network for provisioned worker containers")
	fs.StringVar(&cfg.Docker.NetworkMode, "docker-network-mode", cfg.Docker.NetworkMode, "optional Docker network mode (e.g. host)")
	fs.StringVar(&cfg.Docker.DockerSocketPath, "docker-socket", cfg.Docker.DockerSocketPath, "host Docker socket mounted into worker containers")
	fs.StringVar(&cfg.Docker.DockerGID, "docker-gid", cfg.Docker.DockerGID, "optional numeric GID added via group_add for Docker socket access")
	fs.StringVar(&cfg.dockerSecurityOpt, "docker-security-opt", "", "optional container security_opt (e.g. label=disable)")

	// Firecracker provider flags
	fs.StringVar(&cfg.Firecracker.FirecrackerBin, "fc-bin", cfg.Firecracker.FirecrackerBin, "path to the firecracker binary (used when -provider=firecracker)")
	fs.StringVar(&cfg.Firecracker.KernelImagePath, "fc-kernel", cfg.Firecracker.KernelImagePath, "path to uncompressed Linux vmlinux kernel image (used when -provider=firecracker)")
	fs.StringVar(&cfg.Firecracker.BaseRootfsPath, "fc-rootfs", cfg.Firecracker.BaseRootfsPath, "path to base ext4 rootfs image (used when -provider=firecracker)")
	fs.StringVar(&cfg.Firecracker.WorkDir, "fc-workdir", cfg.Firecracker.WorkDir, "working directory for microVM sockets, logs, and CoW rootfs clones")
	fs.StringVar(&cfg.Firecracker.SubnetPrefix, "fc-subnet", cfg.Firecracker.SubnetPrefix, "IPv4 /24 subnet prefix for microVM guests")
	fs.StringVar(&cfg.Firecracker.DNS, "fc-dns", cfg.Firecracker.DNS, "IPv4 resolver reachable from microVMs")
	fs.StringVar(&cfg.Firecracker.GatewayIP, "fc-gateway", cfg.Firecracker.GatewayIP, "host bridge IPv4 gateway reachable from microVMs")
	fs.IntVar(&cfg.Firecracker.FirstHostOctet, "fc-first-octet", cfg.Firecracker.FirstHostOctet, "starting last IPv4 octet allocated to microVMs")
	fs.StringVar(&cfg.Firecracker.TapPrefix, "fc-tap-prefix", cfg.Firecracker.TapPrefix, "prefix of pre-created host TAP interfaces (e.g. tap-sl0, tap-sl1...)")
	fs.Int64Var(&cfg.Firecracker.MemoryOverheadMB, "fc-mem-overhead-mb", cfg.Firecracker.MemoryOverheadMB, "extra guest RAM (MB) reserved for Linux + dockerd inside each microVM")

	// Host provider flags
	fs.StringVar(&cfg.Host.ServerledgeBin, "host-bin", cfg.Host.ServerledgeBin, "path to the serverledge worker binary (used when -provider=host)")
	fs.StringVar(&cfg.Host.WorkDir, "host-workdir", cfg.Host.WorkDir, "working directory for local worker TOML configs and logs (used when -provider=host)")
	fs.StringVar(&cfg.Host.APIHost, "host-api-ip", cfg.Host.APIHost, "optional advertised api.ip for local host workers (empty = auto-detect outbound IP)")
	fs.IntVar(&cfg.Host.MaxSlots, "host-max-slots", cfg.Host.MaxSlots, "maximum concurrent port slots allocated by HostNodeProvider")
}

func (c DockerProviderConfig) withDefaults() DockerProviderConfig {
	d := DefaultDockerConfig()
	c.BaseAPIPort = cmp.Or(c.BaseAPIPort, d.BaseAPIPort)
	c.BaseUDPPort = cmp.Or(c.BaseUDPPort, d.BaseUDPPort)
	c.StopTimeout = cmp.Or(c.StopTimeout, d.StopTimeout)
	return c
}

// Validate checks DockerProviderConfig fields after defaults have been applied.
func (c DockerProviderConfig) Validate() error {
	var errs []error
	if strings.TrimSpace(c.Image) == "" {
		errs = append(errs, errors.New("docker image is required"))
	}
	if c.BaseAPIPort <= 0 || c.BaseAPIPort > 65535 {
		errs = append(errs, fmt.Errorf("docker base_api_port must be in 1..65535, got %d", c.BaseAPIPort))
	}
	if c.BaseUDPPort <= 0 || c.BaseUDPPort > 65535 {
		errs = append(errs, fmt.Errorf("docker base_udp_port must be in 1..65535, got %d", c.BaseUDPPort))
	}
	return errors.Join(errs...)
}

func (c FirecrackerProviderConfig) withDefaults() FirecrackerProviderConfig {
	d := DefaultFirecrackerConfig()
	c.FirecrackerBin = cmp.Or(c.FirecrackerBin, d.FirecrackerBin)
	c.WorkDir = cmp.Or(c.WorkDir, d.WorkDir)
	c.SubnetPrefix = cmp.Or(c.SubnetPrefix, d.SubnetPrefix)
	c.GatewayIP = cmp.Or(c.GatewayIP, d.GatewayIP)
	c.FirstHostOctet = cmp.Or(c.FirstHostOctet, d.FirstHostOctet)
	c.NetmaskBits = cmp.Or(c.NetmaskBits, d.NetmaskBits)
	c.TapPrefix = cmp.Or(c.TapPrefix, d.TapPrefix)
	c.APIPort = cmp.Or(c.APIPort, d.APIPort)
	c.UDPPort = cmp.Or(c.UDPPort, d.UDPPort)
	c.MemoryOverheadMB = cmp.Or(c.MemoryOverheadMB, d.MemoryOverheadMB)
	c.BootArgsExtra = cmp.Or(c.BootArgsExtra, d.BootArgsExtra)
	c.MaxSlots = cmp.Or(c.MaxSlots, d.MaxSlots)
	return c
}

// Validate checks FirecrackerProviderConfig fields and verifies kernel/rootfs paths exist.
func (c FirecrackerProviderConfig) Validate() error {
	var errs []error
	if c.DNS != "" {
		ip, err := netip.ParseAddr(c.DNS)
		if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || ip.As4()[0] == 0 || ip.As4()[0] >= 240 {
			errs = append(errs, fmt.Errorf("invalid firecracker DNS IPv4 address %q", c.DNS))
		}
	}
	if strings.TrimSpace(c.KernelImagePath) == "" {
		errs = append(errs, errors.New("firecracker kernel image path is required"))
	} else if _, err := os.Stat(c.KernelImagePath); err != nil {
		errs = append(errs, fmt.Errorf("firecracker kernel not accessible at %q: %w", c.KernelImagePath, err))
	}
	if strings.TrimSpace(c.BaseRootfsPath) == "" {
		errs = append(errs, errors.New("firecracker base rootfs path is required"))
	} else if _, err := os.Stat(c.BaseRootfsPath); err != nil {
		errs = append(errs, fmt.Errorf("firecracker base rootfs not accessible at %q: %w", c.BaseRootfsPath, err))
	}
	if c.FirstHostOctet < 1 || c.FirstHostOctet > 254 {
		errs = append(errs, fmt.Errorf("firecracker first_host_octet must be in 1..254, got %d", c.FirstHostOctet))
	}
	if c.MaxSlots <= 0 {
		errs = append(errs, fmt.Errorf("firecracker max_slots must be > 0, got %d", c.MaxSlots))
	}
	return errors.Join(errs...)
}

func (c HostProviderConfig) withDefaults() HostProviderConfig {
	d := DefaultHostConfig()
	c.ServerledgeBin = cmp.Or(c.ServerledgeBin, d.ServerledgeBin)
	c.WorkDir = cmp.Or(c.WorkDir, d.WorkDir)
	c.BaseAPIPort = cmp.Or(c.BaseAPIPort, d.BaseAPIPort)
	c.BaseUDPPort = cmp.Or(c.BaseUDPPort, d.BaseUDPPort)
	c.MaxSlots = cmp.Or(c.MaxSlots, d.MaxSlots)
	c.StopTimeout = cmp.Or(c.StopTimeout, d.StopTimeout)
	return c
}

// Validate checks HostProviderConfig fields after defaults have been applied.
func (c HostProviderConfig) Validate() error {
	var errs []error
	if c.BaseAPIPort <= 0 || c.BaseAPIPort > 65535 {
		errs = append(errs, fmt.Errorf("host base_api_port must be in 1..65535, got %d", c.BaseAPIPort))
	}
	if c.BaseUDPPort <= 0 || c.BaseUDPPort > 65535 {
		errs = append(errs, fmt.Errorf("host base_udp_port must be in 1..65535, got %d", c.BaseUDPPort))
	}
	if c.MaxSlots <= 0 {
		errs = append(errs, fmt.Errorf("host max_slots must be > 0, got %d", c.MaxSlots))
	}
	return errors.Join(errs...)
}

func (c Config) normalized() Config {
	c.Kind = strings.ToLower(strings.TrimSpace(cmp.Or(c.Kind, KindDocker)))
	if c.Kind == "local" {
		c.Kind = KindHost
	}
	if c.BaseAPIPort > 0 {
		c.Docker.BaseAPIPort = c.BaseAPIPort
		c.Host.BaseAPIPort = c.BaseAPIPort
	}
	if c.BaseUDPPort > 0 {
		c.Docker.BaseUDPPort = c.BaseUDPPort
		c.Host.BaseUDPPort = c.BaseUDPPort
	}
	if c.dockerSecurityOpt != "" {
		c.Docker.SecurityOpt = append(c.Docker.SecurityOpt, c.dockerSecurityOpt)
	}
	c.Docker = c.Docker.withDefaults()
	c.Firecracker = c.Firecracker.withDefaults()
	c.Host = c.Host.withDefaults()
	return c
}

// Validate checks provider selection and validates the active backend configuration.
func (c Config) Validate() error {
	c = c.normalized()
	switch c.Kind {
	case KindAWS, KindGCP:
		if c.Kind == KindAWS && (c.AWSRegion == "" || c.AWSSecurityGroup == "") {
			return errors.New("aws-region and aws-security-group are required")
		}
		if c.Kind == KindGCP && (c.GCPProject == "" || c.GCPZone == "") {
			return errors.New("gcp-project and gcp-zone are required")
		}
		return c.Cloud.validate()
	case KindDocker:
		return c.Docker.Validate()
	case KindFirecracker:
		return c.Firecracker.Validate()
	case KindHost:
		return c.Host.Validate()
	default:
		return fmt.Errorf("unsupported provider %q (supported: %s, %s, %s, aws, gcp)", c.Kind, KindDocker, KindFirecracker, KindHost)
	}
}

// New validates cfg and constructs the selected NodeProvider along with its Close function.
func New(cfg Config) (NodeProvider, func() error, error) {
	cfg = cfg.normalized()
	if err := cfg.Validate(); err != nil {
		return nil, nil, err
	}
	switch cfg.Kind {
	case KindAWS, KindGCP:
		var p NodeProvider
		var err error
		if cfg.Kind == KindAWS {
			p, err = NewAWSNodeProvider(context.Background(), cfg, nil)
		} else {
			p, err = NewGCPNodeProvider(context.Background(), cfg, nil)
		}
		if err != nil {
			return nil, nil, err
		}
		return p, func() error { return nil }, nil
	case KindDocker:
		dp, err := NewDockerNodeProvider(cfg.Docker)
		if err != nil {
			return nil, nil, err
		}
		return dp, dp.Close, nil
	case KindFirecracker:
		fp, err := NewFirecrackerNodeProvider(cfg.Firecracker)
		if err != nil {
			return nil, nil, err
		}
		return fp, fp.Close, nil
	case KindHost:
		hp, err := NewHostNodeProvider(cfg.Host)
		if err != nil {
			return nil, nil, err
		}
		return hp, hp.Close, nil
	default:
		return nil, nil, fmt.Errorf("unsupported provider %q (supported: %s, %s, %s, aws, gcp)", cfg.Kind, KindDocker, KindFirecracker, KindHost)
	}
}
