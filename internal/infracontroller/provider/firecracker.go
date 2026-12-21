package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultFCBin              = "firecracker"
	defaultFCWorkDir          = "/tmp/serverledge-firecracker"
	defaultFCSubnetPrefix     = "172.20.0"
	defaultFCGatewayIP        = "172.20.0.1"
	defaultFCFirstHostOctet   = 10
	defaultFCNetmaskBits      = 24
	defaultFCTapPrefix        = "tap-sl"
	defaultFCAPIPort          = 1323
	defaultFCUDPPort          = 9876
	defaultFCMemoryOverheadMB = 256
	defaultFCAPITimeout       = 10 * time.Second
	defaultFCSocketWait       = 5 * time.Second
)

// FirecrackerProviderConfig configures how FirecrackerNodeProvider launches Serverledge microVMs.
type FirecrackerProviderConfig struct {
	// FirecrackerBin is the path or binary name of the firecracker VMM (default: "firecracker").
	FirecrackerBin string
	// KernelImagePath is the uncompressed Linux kernel image (vmlinux) booted by each microVM (required).
	KernelImagePath string
	// BaseRootfsPath is the read-only template ext4 rootfs image cloned per microVM (required).
	BaseRootfsPath string
	// WorkDir holds per-VM Unix sockets, logs, and Copy-on-Write rootfs clones.
	WorkDir string
	// SubnetPrefix is the /24 IPv4 prefix used for microVM guests (default: "172.20.0").
	SubnetPrefix string
	// GatewayIP is the host bridge IPv4 address reachable from inside microVMs (default: "172.20.0.1").
	GatewayIP string
	// FirstHostOctet is the starting last-octet assigned to microVM slot 0 (default: 10).
	FirstHostOctet int
	// NetmaskBits is the CIDR prefix length for guest eth0 (default: 24).
	NetmaskBits int
	// TapPrefix is the prefix of host TAP interfaces attached to the bridge (default: "tap-sl" -> tap-sl0, tap-sl1...).
	TapPrefix string
	// APIPort is the Serverledge HTTP API port inside each microVM (default: 1323).
	APIPort int
	// UDPPort is the Serverledge UDP registry port inside each microVM (default: 9876).
	UDPPort int
	// MemoryOverheadMB adds guest OS + dockerd RAM headroom on top of spec.MemoryMB (default: 256).
	MemoryOverheadMB int64
	// BootArgsExtra overrides extra kernel boot parameters (default sets console + init=/sbin/init-serverledge).
	BootArgsExtra string
	// MaxSlots bounds how many concurrent TAP/IP slots can be allocated (default: 64).
	MaxSlots int
}

type fcInstance struct {
	nodeName   string
	providerID string
	slot       int
	ip         string
	tapName    string
	sockPath   string
	rootfsPath string
	logPath    string
	cmd        *exec.Cmd
	logFile    *os.File
}

// FirecrackerNodeProvider implements NodeProvider and StandbyNodeProvider using Firecracker microVMs.
type FirecrackerNodeProvider struct {
	mu        sync.Mutex
	cfg       FirecrackerProviderConfig
	usedSlots map[int]bool
	instances map[string]*fcInstance // keyed by ProviderID
	byNode    map[string]string      // NodeName -> ProviderID
}

// NewFirecrackerNodeProvider validates configuration and prepares the working directory.
func NewFirecrackerNodeProvider(cfg FirecrackerProviderConfig) (*FirecrackerNodeProvider, error) {
	if cfg.KernelImagePath == "" {
		return nil, fmt.Errorf("firecracker kernel image path is required")
	}
	if cfg.BaseRootfsPath == "" {
		return nil, fmt.Errorf("firecracker base rootfs path is required")
	}
	if _, err := os.Stat(cfg.KernelImagePath); err != nil {
		return nil, fmt.Errorf("firecracker kernel not accessible at %q: %w", cfg.KernelImagePath, err)
	}
	if _, err := os.Stat(cfg.BaseRootfsPath); err != nil {
		return nil, fmt.Errorf("firecracker base rootfs not accessible at %q: %w", cfg.BaseRootfsPath, err)
	}
	if cfg.FirecrackerBin == "" {
		cfg.FirecrackerBin = defaultFCBin
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = defaultFCWorkDir
	}
	if cfg.SubnetPrefix == "" {
		cfg.SubnetPrefix = defaultFCSubnetPrefix
	}
	if cfg.GatewayIP == "" {
		cfg.GatewayIP = defaultFCGatewayIP
	}
	if cfg.FirstHostOctet <= 0 {
		cfg.FirstHostOctet = defaultFCFirstHostOctet
	}
	if cfg.NetmaskBits <= 0 {
		cfg.NetmaskBits = defaultFCNetmaskBits
	}
	if cfg.TapPrefix == "" {
		cfg.TapPrefix = defaultFCTapPrefix
	}
	if cfg.APIPort <= 0 {
		cfg.APIPort = defaultFCAPIPort
	}
	if cfg.UDPPort <= 0 {
		cfg.UDPPort = defaultFCUDPPort
	}
	if cfg.MemoryOverheadMB <= 0 {
		cfg.MemoryOverheadMB = defaultFCMemoryOverheadMB
	}
	if cfg.BootArgsExtra == "" {
		cfg.BootArgsExtra = "console=ttyS0 reboot=k panic=1 pci=off init=/sbin/init-serverledge"
	}
	if cfg.MaxSlots <= 0 {
		cfg.MaxSlots = 64
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create firecracker workdir %q: %w", cfg.WorkDir, err)
	}
	return &FirecrackerNodeProvider{
		cfg:       cfg,
		usedSlots: make(map[int]bool),
		instances: make(map[string]*fcInstance),
		byNode:    make(map[string]string),
	}, nil
}

// Close terminates all running microVMs managed by this provider.
func (p *FirecrackerNodeProvider) Close() error {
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

func (p *FirecrackerNodeProvider) allocateSlotLocked() (int, string, string, error) {
	for slot := 0; slot < p.cfg.MaxSlots; slot++ {
		if !p.usedSlots[slot] {
			octet := p.cfg.FirstHostOctet + slot
			if octet > 254 {
				break
			}
			p.usedSlots[slot] = true
			ip := fmt.Sprintf("%s.%d", p.cfg.SubnetPrefix, octet)
			tap := fmt.Sprintf("%s%d", p.cfg.TapPrefix, slot)
			return slot, ip, tap, nil
		}
	}
	return 0, "", "", fmt.Errorf("no free firecracker TAP/IP slots available (max=%d)", p.cfg.MaxSlots)
}

func (p *FirecrackerNodeProvider) releaseSlotLocked(slot int) {
	delete(p.usedSlots, slot)
}

// ProvisionNode clones the base rootfs, spawns a Firecracker microVM, configures it over its
// Unix API socket, and boots Serverledge inside the guest.
func (p *FirecrackerNodeProvider) ProvisionNode(ctx context.Context, spec ProvisionSpec) (NodeRef, error) {
	if spec.NodeName == "" {
		return NodeRef{}, fmt.Errorf("ProvisionSpec.NodeName is required")
	}

	p.mu.Lock()
	slot, guestIP, tapName, err := p.allocateSlotLocked()
	p.mu.Unlock()
	if err != nil {
		return NodeRef{}, err
	}

	safeName := sanitizeVMName(spec.NodeName)
	providerID := fmt.Sprintf("fc-%s-%d", safeName, time.Now().UnixNano())
	sockPath := filepath.Join(p.cfg.WorkDir, providerID+".sock")
	rootfsPath := filepath.Join(p.cfg.WorkDir, providerID+".ext4")
	logPath := filepath.Join(p.cfg.WorkDir, providerID+".log")

	cleanupOnErr := func(cmd *exec.Cmd, lf *os.File) {
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
		if lf != nil {
			_ = lf.Close()
		}
		_ = os.Remove(sockPath)
		_ = os.Remove(rootfsPath)
		p.mu.Lock()
		p.releaseSlotLocked(slot)
		p.mu.Unlock()
	}

	if err := cloneRootfs(ctx, p.cfg.BaseRootfsPath, rootfsPath); err != nil {
		cleanupOnErr(nil, nil)
		return NodeRef{}, fmt.Errorf("clone rootfs for %s: %w", spec.NodeName, err)
	}

	logFile, err := os.Create(logPath)
	if err != nil {
		cleanupOnErr(nil, nil)
		return NodeRef{}, fmt.Errorf("create firecracker log %s: %w", logPath, err)
	}

	_ = os.Remove(sockPath)
	cmd := exec.Command(p.cfg.FirecrackerBin, "--api-sock", sockPath)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		cleanupOnErr(nil, logFile)
		return NodeRef{}, fmt.Errorf("start firecracker for %s: %w", spec.NodeName, err)
	}

	if err := waitForUnixSocket(ctx, sockPath, defaultFCSocketWait); err != nil {
		cleanupOnErr(cmd, logFile)
		return NodeRef{}, fmt.Errorf("wait for firecracker socket %s: %w", sockPath, err)
	}

	vcpus := int(math.Ceil(spec.CPUs))
	if vcpus < 1 {
		vcpus = 1
	}
	memMiB := spec.MemoryMB + p.cfg.MemoryOverheadMB
	if memMiB < 256 {
		memMiB = 512
	}

	// 1. Machine configuration (vCPU & RAM).
	if err := fcAPIRequest(ctx, sockPath, http.MethodPut, "/machine-config", map[string]any{
		"vcpu_count":   vcpus,
		"mem_size_mib": memMiB,
		"smt":          false,
	}); err != nil {
		cleanupOnErr(cmd, logFile)
		return NodeRef{}, fmt.Errorf("configure machine-config for %s: %w", spec.NodeName, err)
	}

	// 2. Boot source (kernel + Serverledge boot parameters).
	bootArgs := buildFCBootArgs(p.cfg, spec, guestIP)
	if err := fcAPIRequest(ctx, sockPath, http.MethodPut, "/boot-source", map[string]any{
		"kernel_image_path": p.cfg.KernelImagePath,
		"boot_args":         bootArgs,
	}); err != nil {
		cleanupOnErr(cmd, logFile)
		return NodeRef{}, fmt.Errorf("configure boot-source for %s: %w", spec.NodeName, err)
	}

	// 3. Rootfs drive (per-VM writable CoW clone).
	if err := fcAPIRequest(ctx, sockPath, http.MethodPut, "/drives/rootfs", map[string]any{
		"drive_id":       "rootfs",
		"path_on_host":   rootfsPath,
		"is_root_device": true,
		"is_read_only":   false,
	}); err != nil {
		cleanupOnErr(cmd, logFile)
		return NodeRef{}, fmt.Errorf("configure rootfs drive for %s: %w", spec.NodeName, err)
	}

	// 4. Network interface attached to the pre-created host TAP device.
	guestMAC := fmt.Sprintf("06:00:ac:14:00:%02x", p.cfg.FirstHostOctet+slot)
	if err := fcAPIRequest(ctx, sockPath, http.MethodPut, "/network-interfaces/eth0", map[string]any{
		"iface_id":      "eth0",
		"guest_mac":     guestMAC,
		"host_dev_name": tapName,
	}); err != nil {
		cleanupOnErr(cmd, logFile)
		return NodeRef{}, fmt.Errorf("configure network interface %s for %s: %w", tapName, spec.NodeName, err)
	}

	// 5. Boot the microVM.
	if err := fcAPIRequest(ctx, sockPath, http.MethodPut, "/actions", map[string]any{
		"action_type": "InstanceStart",
	}); err != nil {
		cleanupOnErr(cmd, logFile)
		return NodeRef{}, fmt.Errorf("start microVM %s: %w", spec.NodeName, err)
	}

	inst := &fcInstance{
		nodeName:   spec.NodeName,
		providerID: providerID,
		slot:       slot,
		ip:         guestIP,
		tapName:    tapName,
		sockPath:   sockPath,
		rootfsPath: rootfsPath,
		logPath:    logPath,
		cmd:        cmd,
		logFile:    logFile,
	}

	p.mu.Lock()
	p.instances[providerID] = inst
	p.byNode[spec.NodeName] = providerID
	p.mu.Unlock()

	return NodeRef{
		NodeName:   spec.NodeName,
		ProviderID: providerID,
		APIURL:     fmt.Sprintf("http://%s:%d", guestIP, p.cfg.APIPort),
	}, nil
}

func (p *FirecrackerNodeProvider) lookupInstanceLocked(ref NodeRef) (*fcInstance, error) {
	id := ref.ProviderID
	if id == "" && ref.NodeName != "" {
		id = p.byNode[ref.NodeName]
	}
	if id == "" {
		return nil, fmt.Errorf("unknown firecracker node %q", ref.NodeName)
	}
	inst, ok := p.instances[id]
	if !ok {
		return nil, fmt.Errorf("firecracker instance %q not found", id)
	}
	return inst, nil
}

// SuspendNode pauses the microVM vCPUs in place via Firecracker's PATCH /vm API.
func (p *FirecrackerNodeProvider) SuspendNode(ctx context.Context, ref NodeRef) error {
	p.mu.Lock()
	inst, err := p.lookupInstanceLocked(ref)
	p.mu.Unlock()
	if err != nil {
		return fmt.Errorf("cannot suspend microVM: %w", err)
	}
	if err := fcAPIRequest(ctx, inst.sockPath, http.MethodPatch, "/vm", map[string]any{
		"state": "Paused",
	}); err != nil {
		return fmt.Errorf("pause firecracker microVM %s: %w", inst.nodeName, err)
	}
	return nil
}

// ResumeNode unpauses a previously suspended microVM via Firecracker's PATCH /vm API.
func (p *FirecrackerNodeProvider) ResumeNode(ctx context.Context, ref NodeRef) error {
	p.mu.Lock()
	inst, err := p.lookupInstanceLocked(ref)
	p.mu.Unlock()
	if err != nil {
		return fmt.Errorf("cannot resume microVM: %w", err)
	}
	if err := fcAPIRequest(ctx, inst.sockPath, http.MethodPatch, "/vm", map[string]any{
		"state": "Resumed",
	}); err != nil {
		return fmt.Errorf("resume firecracker microVM %s: %w", inst.nodeName, err)
	}
	return nil
}

// TerminateNode stops the Firecracker process and releases its rootfs clone, socket, and TAP slot.
func (p *FirecrackerNodeProvider) TerminateNode(ctx context.Context, ref NodeRef) error {
	p.mu.Lock()
	inst, err := p.lookupInstanceLocked(ref)
	if err != nil {
		p.mu.Unlock()
		return nil
	}
	delete(p.instances, inst.providerID)
	delete(p.byNode, inst.nodeName)
	p.releaseSlotLocked(inst.slot)
	p.mu.Unlock()

	// Try graceful shutdown first, then SIGTERM / SIGKILL.
	_ = fcAPIRequest(ctx, inst.sockPath, http.MethodPut, "/actions", map[string]any{
		"action_type": "SendCtrlAltDel",
	})
	if inst.cmd != nil && inst.cmd.Process != nil {
		done := make(chan error, 1)
		go func() { done <- inst.cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			_ = inst.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				_ = inst.cmd.Process.Kill()
				<-done
			}
		}
	}
	if inst.logFile != nil {
		_ = inst.logFile.Close()
	}
	_ = os.Remove(inst.sockPath)
	_ = os.Remove(inst.rootfsPath)
	return nil
}

// buildFCBootArgs builds kernel cmdline arguments consumed by /sbin/init-serverledge inside the microVM.
func buildFCBootArgs(cfg FirecrackerProviderConfig, spec ProvisionSpec, guestIP string) string {
	etcdAddr := spec.EtcdAddress
	if etcdAddr != "" {
		if host, port, err := net.SplitHostPort(etcdAddr); err == nil {
			if host == "127.0.0.1" || host == "localhost" {
				// Inside the microVM, 127.0.0.1 is the guest itself; rewrite host loopback to the bridge gateway.
				etcdAddr = net.JoinHostPort(cfg.GatewayIP, port)
			} else if net.ParseIP(host) == nil {
				// Resolve LAN/homelab hostnames on the host so minimal guest rootfs doesn't depend on local mDNS/DNS.
				if ips, lookupErr := net.LookupIP(host); lookupErr == nil {
					for _, ip := range ips {
						if ip4 := ip.To4(); ip4 != nil {
							etcdAddr = net.JoinHostPort(ip4.String(), port)
							break
						}
					}
				}
			}
		}
	}
	parts := []string{
		cfg.BootArgsExtra,
		fmt.Sprintf("sl.ip=%s/%d", guestIP, cfg.NetmaskBits),
		fmt.Sprintf("sl.gw=%s", cfg.GatewayIP),
		fmt.Sprintf("sl.node=%s", spec.NodeName),
		fmt.Sprintf("sl.area=%s", spec.Area),
		fmt.Sprintf("sl.ring=%s", spec.RingID),
		fmt.Sprintf("sl.arch=%s", spec.Arch),
		fmt.Sprintf("sl.flavor=%s", spec.Flavor),
		fmt.Sprintf("sl.weight=%d", spec.Weight),
		fmt.Sprintf("sl.mem=%d", spec.MemoryMB),
		fmt.Sprintf("sl.cpus=%.2f", spec.CPUs),
		fmt.Sprintf("sl.api_port=%d", cfg.APIPort),
		fmt.Sprintf("sl.udp_port=%d", cfg.UDPPort),
	}
	if etcdAddr != "" {
		parts = append(parts, fmt.Sprintf("sl.etcd=%s", etcdAddr))
	}
	return strings.Join(parts, " ")
}

func sanitizeVMName(name string) string {
	var b strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func cloneRootfs(ctx context.Context, src, dst string) error {
	// Prefer Copy-on-Write reflink on Btrfs/XFS for near-instant, zero-copy VM disk cloning.
	cmd := exec.CommandContext(ctx, "cp", "--reflink=auto", src, dst)
	if out, err := cmd.CombinedOutput(); err == nil {
		return nil
	} else {
		// Fallback to pure-Go copy if cp fails.
		in, openErr := os.Open(src)
		if openErr != nil {
			return fmt.Errorf("cp failed (%v: %s) and open failed: %w", err, strings.TrimSpace(string(out)), openErr)
		}
		defer in.Close()
		outFile, createErr := os.Create(dst)
		if createErr != nil {
			return createErr
		}
		defer outFile.Close()
		_, copyErr := io.Copy(outFile, in)
		return copyErr
	}
}

func waitForUnixSocket(ctx context.Context, sockPath string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		conn, err := net.DialTimeout("unix", sockPath, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out after %s waiting for %s", timeout, sockPath)
}

func fcAPIRequest(ctx context.Context, sockPath, method, path string, payload any) error {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	client := &http.Client{
		Timeout: defaultFCAPITimeout,
		Transport: &http.Transport{
			DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(dialCtx, "unix", sockPath)
			},
		},
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+path, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("firecracker API %s %s returned HTTP %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}
