package test

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/stretchr/testify/require"
)

func writeFakeHostWorkerScript(t *testing.T, dir string) string {
	t.Helper()
	scriptPath := filepath.Join(dir, "fake-serverledge.sh")
	script := `#!/usr/bin/env bash
set -euo pipefail
trap 'echo "SIGTERM received"; exit 0' TERM INT
echo "ARGS=$*"
while true; do
  sleep 0.1
done
`
	require.NoError(t, os.WriteFile(scriptPath, []byte(script), 0o755))
	return scriptPath
}

func TestHostNodeProviderLifecycleAndStandby(t *testing.T) {
	tmpDir := t.TempDir()
	fakeBin := writeFakeHostWorkerScript(t, tmpDir)
	workDir := filepath.Join(tmpDir, "work")

	p, err := provider.NewHostNodeProvider(provider.HostProviderConfig{
		ServerledgeBin: fakeBin,
		WorkDir:        workDir,
		APIHost:        "127.0.0.1",
		BaseAPIPort:    24500,
		BaseUDPPort:    25500,
		MaxSlots:       4,
		StopTimeout:    3 * time.Second,
	})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	var _ provider.StandbyNodeProvider = p

	ctx := context.Background()
	spec := provider.ProvisionSpec{
		NodeName:    "edge-host-1",
		Area:        "ROME",
		RingID:      "edge-x86",
		Arch:        "amd64",
		Flavor:      "medium",
		MemoryMB:    1024,
		CPUs:        2.0,
		Weight:      1,
		EtcdAddress: "127.0.0.1:2379",
	}

	ref, err := p.ProvisionNode(ctx, spec)
	require.NoError(t, err)
	require.Equal(t, spec.NodeName, ref.NodeName)
	require.NotEmpty(t, ref.ProviderID)
	require.Equal(t, "http://127.0.0.1:24500", ref.APIURL)

	cfgPath := filepath.Join(workDir, ref.ProviderID+".toml")
	cfgBytes, err := os.ReadFile(cfgPath)
	require.NoError(t, err)
	cfgStr := string(cfgBytes)
	for _, want := range []string{
		`etcd.address = "127.0.0.1:2379"`,
		`api.ip = "127.0.0.1"`,
		`api.port = 24500`,
		`registry.udp.port = 25500`,
		`registry.area = "ROME"`,
		`registry.node.id = "edge-host-1"`,
		`node.machine_tag = "edge-x86"`,
		`node.flavor = "medium"`,
		`container.pool.memory = 1024`,
		`container.pool.cpus = 2.00`,
	} {
		require.Contains(t, cfgStr, want)
	}

	// Suspend and resume.
	require.NoError(t, p.SuspendNode(ctx, ref))
	require.NoError(t, p.ResumeNode(ctx, ref))

	// Suspend again and terminate while suspended (must SIGCONT before SIGTERM).
	require.NoError(t, p.SuspendNode(ctx, ref))
	require.NoError(t, p.TerminateNode(ctx, ref))

	// Generated config file should be removed after termination.
	_, err = os.Stat(cfgPath)
	require.True(t, os.IsNotExist(err))

	// Slot 0 should have been released and reusable.
	ref2, err := p.ProvisionNode(ctx, spec)
	require.NoError(t, err)
	require.Equal(t, "http://127.0.0.1:24500", ref2.APIURL)
	require.NoError(t, p.Close())
}

func TestHostNodeProviderSkipsOccupiedPort(t *testing.T) {
	tmpDir := t.TempDir()
	fakeBin := writeFakeHostWorkerScript(t, tmpDir)
	workDir := filepath.Join(tmpDir, "work")

	ln, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	occupiedPort := ln.Addr().(*net.TCPAddr).Port

	p, err := provider.NewHostNodeProvider(provider.HostProviderConfig{
		ServerledgeBin: fakeBin,
		WorkDir:        workDir,
		BaseAPIPort:    occupiedPort,
		BaseUDPPort:    occupiedPort + 1000,
		MaxSlots:       4,
		StopTimeout:    2 * time.Second,
	})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	ref, err := p.ProvisionNode(context.Background(), provider.ProvisionSpec{
		NodeName: "edge-host-skip",
		Area:     "ROME",
		RingID:   "edge-x86",
		MemoryMB: 512,
		CPUs:     1.0,
		Weight:   1,
	})
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("http://127.0.0.1:%d", occupiedPort+1), ref.APIURL)

	// When APIHost is empty, api.ip must be omitted from the generated TOML so Serverledge auto-detects outbound IP.
	cfgBytes, err := os.ReadFile(filepath.Join(workDir, ref.ProviderID+".toml"))
	require.NoError(t, err)
	require.NotContains(t, string(cfgBytes), "api.ip")
}

func TestProviderConfigValidationAndFactory(t *testing.T) {
	tmpDir := t.TempDir()
	fakeBin := writeFakeHostWorkerScript(t, tmpDir)

	// Flags + factory for host provider (also testing "local" alias).
	fs := flag.NewFlagSet("infracontroller", flag.ContinueOnError)
	cfg := provider.DefaultConfig()
	provider.RegisterFlags(fs, &cfg)
	require.NoError(t, fs.Parse([]string{
		"-provider", "local",
		"-host-bin", fakeBin,
		"-host-workdir", filepath.Join(tmpDir, "work"),
		"-base-api-port", "24600",
		"-base-udp-port", "25600",
	}))
	require.NoError(t, cfg.Validate())

	p, closeFn, err := provider.New(cfg)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NoError(t, closeFn())

	// Invalid provider kind fails validation.
	bad := provider.DefaultConfig()
	bad.Kind = "unknown"
	require.Error(t, bad.Validate())

	// Missing firecracker kernel/rootfs fails validation.
	fcBad := provider.DefaultConfig()
	fcBad.Kind = provider.KindFirecracker
	require.Error(t, fcBad.Validate())
}
