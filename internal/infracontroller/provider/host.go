package provider

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultHostServerledgeBin = "serverledge"
	defaultHostWorkDir        = "/tmp/serverledge-host"
	defaultHostBaseAPIPort    = 13320
	defaultHostBaseUDPPort    = 19890
	defaultHostMaxSlots       = 64
	defaultHostStopTimeout    = 10 * time.Second
)

// HostProviderConfig configures how HostNodeProvider launches Serverledge worker processes
// directly on the local host machine where the Infra Controller runs.
type HostProviderConfig struct {
	// ServerledgeBin is the path or binary name of the Serverledge worker binary (default: "serverledge").
	ServerledgeBin string
	// WorkDir holds generated per-node TOML configs and stdout/stderr log files (default: "/tmp/serverledge-host").
	WorkDir string
	// APIHost optionally sets api.ip in the worker config (empty = let Serverledge auto-detect outbound IP).
	APIHost string
	// BaseAPIPort and BaseUDPPort are the starting ports allocated to provisioned worker processes.
	BaseAPIPort int
	BaseUDPPort int
	// MaxSlots bounds how many concurrent port slots can be allocated (default: 64).
	MaxSlots int
	// StopTimeout bounds how long TerminateNode waits after SIGTERM before sending SIGKILL (default: 10s).
	StopTimeout time.Duration
	// ExtraEnv appends additional KEY=VALUE environment variables to every provisioned worker process.
	ExtraEnv []string
	// ExtraArgs appends additional CLI arguments to the Serverledge worker command.
	ExtraArgs []string
}

type hostInstance struct {
	nodeName   string
	providerID string
	slot       int
	apiPort    int
	udpPort    int
	configPath string
	logPath    string
	cmd        *exec.Cmd
	logFile    *os.File
	doneCh     chan error
	suspended  bool
}

// HostNodeProvider implements NodeProvider and StandbyNodeProvider by spawning and managing
// Serverledge worker processes directly on the local host OS.
type HostNodeProvider struct {
	mu        sync.Mutex
	cfg       HostProviderConfig
	binPath   string
	usedSlots map[int]bool
	instances map[string]*hostInstance // keyed by ProviderID
	byNode    map[string]string        // NodeName -> ProviderID
}

// NewHostNodeProvider validates configuration, resolves the Serverledge binary,
// and prepares the working directory.
func NewHostNodeProvider(cfg HostProviderConfig) (*HostNodeProvider, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	binPath, err := exec.LookPath(cfg.ServerledgeBin)
	if err != nil {
		return nil, fmt.Errorf("serverledge binary %q not found: %w", cfg.ServerledgeBin, err)
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create host provider workdir %q: %w", cfg.WorkDir, err)
	}

	return &HostNodeProvider{
		cfg:       cfg,
		binPath:   binPath,
		usedSlots: make(map[int]bool),
		instances: make(map[string]*hostInstance),
		byNode:    make(map[string]string),
	}, nil
}

// Close terminates all running worker processes managed by this provider.
func (p *HostNodeProvider) Close() error {
	p.mu.Lock()
	refs := make([]NodeRef, 0, len(p.instances))
	for _, inst := range p.instances {
		refs = append(refs, NodeRef{NodeName: inst.nodeName, ProviderID: inst.providerID})
	}
	p.mu.Unlock()

	var firstErr error
	for _, ref := range refs {
		if err := p.TerminateNode(context.Background(), ref); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *HostNodeProvider) allocatePortsLocked() (int, int, int, error) {
	for slot := 0; slot < p.cfg.MaxSlots; slot++ {
		if p.usedSlots[slot] {
			continue
		}
		apiPort := p.cfg.BaseAPIPort + slot
		udpPort := p.cfg.BaseUDPPort + slot
		if apiPort > 65535 || udpPort > 65535 {
			break
		}
		if !isTCPPortFree(apiPort) || !isUDPPortFree(udpPort) {
			continue
		}
		p.usedSlots[slot] = true
		return slot, apiPort, udpPort, nil
	}
	return 0, 0, 0, fmt.Errorf("no free host port slots available (base_api=%d, base_udp=%d, max=%d)",
		p.cfg.BaseAPIPort, p.cfg.BaseUDPPort, p.cfg.MaxSlots)
}

func (p *HostNodeProvider) releaseSlotLocked(slot int) {
	delete(p.usedSlots, slot)
}

// ProvisionNode writes a per-node Serverledge TOML configuration and starts a local worker process.
func (p *HostNodeProvider) ProvisionNode(ctx context.Context, spec ProvisionSpec) (NodeRef, error) {
	if spec.NodeName == "" {
		return NodeRef{}, fmt.Errorf("ProvisionSpec.NodeName is required")
	}

	p.mu.Lock()
	slot, apiPort, udpPort, err := p.allocatePortsLocked()
	p.mu.Unlock()
	if err != nil {
		return NodeRef{}, err
	}

	safeName := sanitizeVMName(spec.NodeName)
	providerID := fmt.Sprintf("host-%s-%d", safeName, time.Now().UnixNano())
	configPath := filepath.Join(p.cfg.WorkDir, providerID+".toml")
	logPath := filepath.Join(p.cfg.WorkDir, providerID+".log")

	cleanupOnErr := func(lf *os.File) {
		if lf != nil {
			_ = lf.Close()
		}
		_ = os.Remove(configPath)
		p.mu.Lock()
		p.releaseSlotLocked(slot)
		p.mu.Unlock()
	}

	tomlCfg := buildHostWorkerTOML(p.cfg.APIHost, spec, apiPort, udpPort)
	if err := os.WriteFile(configPath, []byte(tomlCfg), 0o600); err != nil {
		cleanupOnErr(nil)
		return NodeRef{}, fmt.Errorf("write config for %s: %w", spec.NodeName, err)
	}

	logFile, err := os.Create(logPath)
	if err != nil {
		cleanupOnErr(nil)
		return NodeRef{}, fmt.Errorf("create log file %s: %w", logPath, err)
	}

	args := make([]string, 0, 2+len(p.cfg.ExtraArgs))
	args = append(args, "-config", configPath)
	args = append(args, p.cfg.ExtraArgs...)

	cmd := exec.Command(p.binPath, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	env := os.Environ()
	if len(p.cfg.ExtraEnv) > 0 {
		env = append(env, p.cfg.ExtraEnv...)
	}
	if len(spec.ExtraEnv) > 0 {
		env = append(env, spec.ExtraEnv...)
	}
	cmd.Env = env

	if err := cmd.Start(); err != nil {
		cleanupOnErr(logFile)
		return NodeRef{}, fmt.Errorf("start serverledge worker %s: %w", spec.NodeName, err)
	}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- cmd.Wait()
		close(doneCh)
	}()

	inst := &hostInstance{
		nodeName:   spec.NodeName,
		providerID: providerID,
		slot:       slot,
		apiPort:    apiPort,
		udpPort:    udpPort,
		configPath: configPath,
		logPath:    logPath,
		cmd:        cmd,
		logFile:    logFile,
		doneCh:     doneCh,
	}

	p.mu.Lock()
	p.instances[providerID] = inst
	p.byNode[spec.NodeName] = providerID
	p.mu.Unlock()

	apiHost := p.cfg.APIHost
	if apiHost == "" {
		apiHost = "127.0.0.1"
	}

	return NodeRef{
		NodeName:   spec.NodeName,
		ProviderID: providerID,
		APIURL:     fmt.Sprintf("http://%s:%d", apiHost, apiPort),
	}, nil
}

func (p *HostNodeProvider) lookupInstanceLocked(ref NodeRef) (*hostInstance, error) {
	id := ref.ProviderID
	if id == "" && ref.NodeName != "" {
		id = p.byNode[ref.NodeName]
	}
	if id == "" {
		return nil, fmt.Errorf("unknown host node %q", ref.NodeName)
	}
	inst, ok := p.instances[id]
	if !ok {
		return nil, fmt.Errorf("host instance %q not found", id)
	}
	return inst, nil
}

// SuspendNode pauses the local worker process in place via SIGSTOP (STANDBY).
func (p *HostNodeProvider) SuspendNode(_ context.Context, ref NodeRef) error {
	p.mu.Lock()
	inst, err := p.lookupInstanceLocked(ref)
	if err != nil {
		p.mu.Unlock()
		return fmt.Errorf("cannot suspend host node: %w", err)
	}
	if inst.cmd == nil || inst.cmd.Process == nil {
		p.mu.Unlock()
		return fmt.Errorf("host node %s has no running process", inst.nodeName)
	}
	if err := inst.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		p.mu.Unlock()
		return fmt.Errorf("SIGSTOP host node %s: %w", inst.nodeName, err)
	}
	inst.suspended = true
	p.mu.Unlock()
	return nil
}

// ResumeNode unpauses a previously suspended local worker process via SIGCONT.
func (p *HostNodeProvider) ResumeNode(_ context.Context, ref NodeRef) error {
	p.mu.Lock()
	inst, err := p.lookupInstanceLocked(ref)
	if err != nil {
		p.mu.Unlock()
		return fmt.Errorf("cannot resume host node: %w", err)
	}
	if inst.cmd == nil || inst.cmd.Process == nil {
		p.mu.Unlock()
		return fmt.Errorf("host node %s has no running process", inst.nodeName)
	}
	if err := inst.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		p.mu.Unlock()
		return fmt.Errorf("SIGCONT host node %s: %w", inst.nodeName, err)
	}
	inst.suspended = false
	p.mu.Unlock()
	return nil
}

// TerminateNode gracefully stops the local worker process (SIGTERM, then SIGKILL on timeout)
// and releases its generated configuration file and port slot.
func (p *HostNodeProvider) TerminateNode(ctx context.Context, ref NodeRef) error {
	p.mu.Lock()
	inst, err := p.lookupInstanceLocked(ref)
	if err != nil {
		p.mu.Unlock()
		return nil
	}
	wasSuspended := inst.suspended
	delete(p.instances, inst.providerID)
	delete(p.byNode, inst.nodeName)
	p.mu.Unlock()

	if inst.cmd != nil && inst.cmd.Process != nil {
		// A SIGSTOPped process will not handle SIGTERM until continued.
		if wasSuspended {
			_ = inst.cmd.Process.Signal(syscall.SIGCONT)
		}
		_ = inst.cmd.Process.Signal(syscall.SIGTERM)

		stopTimer := time.NewTimer(p.cfg.StopTimeout)
		defer stopTimer.Stop()

		select {
		case <-inst.doneCh:
		case <-stopTimer.C:
			_ = inst.cmd.Process.Kill()
			<-inst.doneCh
		case <-ctx.Done():
			_ = inst.cmd.Process.Kill()
			<-inst.doneCh
		}
	}

	if inst.logFile != nil {
		_ = inst.logFile.Close()
	}
	_ = os.Remove(inst.configPath)

	p.mu.Lock()
	p.releaseSlotLocked(inst.slot)
	p.mu.Unlock()
	return nil
}

// buildHostWorkerTOML renders a complete Serverledge TOML config for a local host worker process.
func buildHostWorkerTOML(apiHost string, spec ProvisionSpec, apiPort, udpPort int) string {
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

func isTCPPortFree(port int) bool {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}

func isUDPPortFree(port int) bool {
	pc, err := net.ListenPacket("udp", fmt.Sprintf(":%d", port))
	if err != nil {
		return false
	}
	_ = pc.Close()
	return true
}
