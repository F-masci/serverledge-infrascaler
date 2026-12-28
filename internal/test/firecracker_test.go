package test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/stretchr/testify/require"
)

func TestFirecrackerProviderLifecycle(t *testing.T) {
	tmpDir := t.TempDir()
	kernel := filepath.Join(tmpDir, "vmlinux")
	rootfs := filepath.Join(tmpDir, "rootfs.ext4")
	require.NoError(t, os.WriteFile(kernel, []byte("fake-kernel"), 0o644))
	require.NoError(t, os.WriteFile(rootfs, []byte("fake-rootfs"), 0o644))

	// Mini mock firecracker binary that listens on --api-sock and logs every API call.
	callsFile := filepath.Join(tmpDir, "calls.jsonl")
	fakeBin := filepath.Join(tmpDir, "fake-firecracker")
	script := `#!/usr/bin/env python3
import http.server, json, os, signal, socketserver, sys

sock = None
for i, a in enumerate(sys.argv):
    if a == "--api-sock" and i + 1 < len(sys.argv):
        sock = sys.argv[i + 1]
assert sock

class Handler(http.server.BaseHTTPRequestHandler):
    def _handle(self, method):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode()) if n else {}
        with open(` + `"` + callsFile + `"` + `, "a", encoding="utf-8") as f:
            f.write(json.dumps({"method": method, "path": self.path, "body": body}) + "\n")
        self.send_response(204)
        self.end_headers()
        if method == "PUT" and self.path == "/actions" and body.get("action_type") == "SendCtrlAltDel":
            os._exit(0)
    def do_PUT(self): self._handle("PUT")
    def do_PATCH(self): self._handle("PATCH")
    def log_message(self, *args): pass

class UnixServer(socketserver.UnixStreamServer):
    allow_reuse_address = True

signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
if os.path.exists(sock):
    os.unlink(sock)
UnixServer(sock, Handler).serve_forever()
`
	require.NoError(t, os.WriteFile(fakeBin, []byte(script), 0o755))

	p, err := provider.NewFirecrackerNodeProvider(provider.FirecrackerProviderConfig{
		FirecrackerBin:  fakeBin,
		KernelImagePath: kernel,
		BaseRootfsPath:  rootfs,
		WorkDir:         filepath.Join(tmpDir, "work"),
		SubnetPrefix:    "172.20.0",
		GatewayIP:       "172.20.0.1",
		DNS:             "192.168.0.19",
		FirstHostOctet:  10,
	})
	require.NoError(t, err)
	defer func() { _ = p.Close() }()

	// Verify StandbyNodeProvider interface satisfaction.
	var _ provider.StandbyNodeProvider = p

	ctx := context.Background()
	ref, err := p.ProvisionNode(ctx, provider.ProvisionSpec{
		NodeName:    "edge-x86-1",
		Area:        "ROME",
		RingID:      "edge-x86",
		Arch:        "amd64",
		Flavor:      "small",
		MemoryMB:    1024,
		CPUs:        2.0,
		Weight:      1,
		EtcdAddress: "127.0.0.1:2379",
	})
	require.NoError(t, err)
	require.Equal(t, "edge-x86-1", ref.NodeName)
	require.Equal(t, "http://172.20.0.10:1323", ref.APIURL)

	require.NoError(t, p.SuspendNode(ctx, ref))
	require.NoError(t, p.ResumeNode(ctx, ref))
	require.NoError(t, p.TerminateNode(ctx, ref))

	// Verify expected API sequence including loopback etcd rewrite and pause/resume.
	raw, err := os.ReadFile(callsFile)
	require.NoError(t, err)
	text := string(raw)
	require.Contains(t, text, `"/machine-config"`)
	require.Contains(t, text, ` sl.dns=192.168.0.19 `)
	require.Contains(t, text, ` sl.etcd=172.20.0.1:2379"`)
	require.Contains(t, text, `"action_type": "InstanceStart"`)
	require.Contains(t, text, `"state": "Paused"`)
	require.Contains(t, text, `"state": "Resumed"`)
	require.Contains(t, text, `"action_type": "SendCtrlAltDel"`)

	// Verify slot reuse after TerminateNode (IP 172.20.0.10 should be reassigned).
	ref2, err := p.ProvisionNode(ctx, provider.ProvisionSpec{
		NodeName: "edge-x86-2",
		Area:     "ROME",
		RingID:   "edge-x86",
		MemoryMB: 512,
		CPUs:     1.0,
	})
	require.NoError(t, err)
	require.Equal(t, "http://172.20.0.10:1323", ref2.APIURL)
	require.NoError(t, p.TerminateNode(ctx, ref2))
}
