package test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/flavor"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/registration"
	"github.com/stretchr/testify/require"
)

func TestParseFlavorsSpecAndLoadFile(t *testing.T) {
	flavors, err := flavor.ParseSpec("large:8:4096:4,small:2:1024:1,medium:4:2048:2")
	require.NoError(t, err)
	require.Len(t, flavors, 3)
	require.Equal(t, "small", flavors[0].Name)
	require.Equal(t, 1, flavors[0].Weight)
	require.Equal(t, "medium", flavors[1].Name)
	require.Equal(t, 2, flavors[1].Weight)
	require.Equal(t, "large", flavors[2].Name)
	require.Equal(t, 4, flavors[2].Weight)

	tmpDir := t.TempDir()
	yamlPath := filepath.Join(tmpDir, "flavors.yaml")
	yamlContent := `
flavors:
  - name: large
    cpus: 8
    memory_mb: 4096
    weight: 4
    power:
      idle_watts: 60
      busy_watts: 180
      boot_watts: 100
      drain_watts: 70
      standby_watts: 5
    cost:
      cost_per_node_hour: 0.40
      standby_cost_per_node_hour: 0.05
  - name: small
    cpus: 2
    memory_mb: 1024
    weight: 1
`
	require.NoError(t, os.WriteFile(yamlPath, []byte(yamlContent), 0o600))
	loaded, err := flavor.LoadFile(yamlPath)
	require.NoError(t, err)
	require.Len(t, loaded, 2)
	require.Equal(t, "small", loaded[0].Name)
	require.Equal(t, "large", loaded[1].Name)
	require.NotNil(t, loaded[1].PowerProfile)
	require.Equal(t, 180.0, loaded[1].PowerProfile.BusyWatts)
	require.NotNil(t, loaded[1].CostProfile)
	require.Equal(t, 0.40, loaded[1].CostProfile.CostPerNodeHour)
}

func TestDeficitFlavorSelectorScaleOutAndScaleIn(t *testing.T) {
	flavors, err := flavor.ParseSpec("small:2:1024:1,medium:4:2048:2,large:8:4096:4")
	require.NoError(t, err)

	sel := flavor.NewDeficitSelector(0.70, 0.80)

	// Wake-on-demand from 0 capacity selects smallest flavor.
	f, ok := sel.SelectScaleOutFlavor(flavor.ScaleOutContext{
		Flavors:        flavors,
		ReadyCapacity:  0,
		RemainingQuota: 8,
		IsWakeOnDemand: true,
	})
	require.True(t, ok)
	require.Equal(t, "small", f.Name)

	// Mild utilization (0.80) with ready capacity 2 => deficit = 2*(0.80/0.70 - 1) = 0.28 -> small.
	f, ok = sel.SelectScaleOutFlavor(flavor.ScaleOutContext{
		Flavors:        flavors,
		ReadyCapacity:  2,
		RemainingQuota: 6,
		CPUUtilization: 0.80,
	})
	require.True(t, ok)
	require.Equal(t, "small", f.Name)

	// High utilization (1.0) with heavy rejections (50/100) and ready capacity 4 => large (4).
	f, ok = sel.SelectScaleOutFlavor(flavor.ScaleOutContext{
		Flavors:            flavors,
		ReadyCapacity:      4,
		RemainingQuota:     6,
		CPUUtilization:     1.0,
		RecentArrivals:     100,
		IntervalRejections: 50,
	})
	require.True(t, ok)
	require.Equal(t, "large", f.Name)

	// Remaining quota restricts selection to medium (2).
	f, ok = sel.SelectScaleOutFlavor(flavor.ScaleOutContext{
		Flavors:            flavors,
		ReadyCapacity:      4,
		RemainingQuota:     2,
		CPUUtilization:     1.0,
		RecentArrivals:     100,
		IntervalRejections: 50,
	})
	require.True(t, ok)
	require.Equal(t, "medium", f.Name)

	// Scale-in prefers keeping u_after <= SafeUtil (0.80):
	// ReadyCapacity = 5 (small=1, large=4), u = 0.40.
	// Removing large leaves cap=1 -> u_after = 2.0 > 0.80 (unsafe).
	// Removing small leaves cap=4 -> u_after = 0.50 <= 0.80 (safe).
	eligible := []flavor.NodeSnapshot{
		{NodeName: "node-large", Flavor: flavors[2], CPUUtil: 0.05, InFlight: 0},
		{NodeName: "node-small", Flavor: flavors[0], CPUUtil: 0.20, InFlight: 1},
	}
	chosen, ok := sel.SelectScaleInCandidate(flavor.ScaleInContext{
		ReadyCapacity:  5,
		MinCapacity:    1,
		CPUUtilization: 0.40,
	}, eligible)
	require.True(t, ok)
	require.Equal(t, "node-small", chosen)
}

func TestHashRingWeightedVirtualNodes(t *testing.T) {
	ring := topology.NewHashRing(128)

	u1, _ := url.Parse("http://127.0.0.1:13001")
	u2, _ := url.Parse("http://127.0.0.1:13002")

	small := &middleware.ProxyTarget{
		Name: "weighted-node-small",
		URL:  u1,
		Meta: echo.Map{"arch": "amd64", "machine_tag": "amd64", "weight": 1},
	}
	large := &middleware.ProxyTarget{
		Name: "weighted-node-large",
		URL:  u2,
		Meta: echo.Map{"arch": "amd64", "machine_tag": "amd64", "weight": 4},
	}

	nowTs := time.Now().Unix()
	topology.NodeMetrics.Update(small.Name, 1024, 1024, nowTs, 2.0)
	topology.NodeMetrics.Update(large.Name, 4096, 4096, nowTs, 8.0)

	ring.Add(small)
	ring.Add(large)

	require.Equal(t, 2, ring.Size())

	hits := map[string]int{}
	for i := 0; i < 2000; i++ {
		fn := &function.Function{
			Name:           fmt.Sprintf("weighted-func-%d", i),
			MemoryMB:       128,
			CPUDemand:      0.25,
			SupportedArchs: []string{"amd64"},
		}
		target := ring.Get(fn)
		require.NotNil(t, target)
		hits[target.Name]++
	}

	// Expected ratio is roughly 4:1 (~80% large, ~20% small).
	largeShare := float64(hits[large.Name]) / 2000.0
	require.Greater(t, largeShare, 0.70)
	require.Less(t, largeShare, 0.90)

	// Remove large node and ensure all remaining lookups route to small.
	require.True(t, ring.RemoveByName(large.Name))
	require.Equal(t, 1, ring.Size())
	target := ring.Get(&function.Function{
		Name:           "weighted-func-after-remove",
		MemoryMB:       128,
		CPUDemand:      0.25,
		SupportedArchs: []string{"amd64"},
	})
	require.NotNil(t, target)
	require.Equal(t, small.Name, target.Name)
}

func TestParseEtcdRegisteredNodeWeightAndFlavor(t *testing.T) {
	// Legacy payload without weight or flavor defaults to weight=1, flavor="".
	legacy, err := registration.ParseNodeRegistrationPayload("ROME", "n1", []byte("127.0.0.1;1323;9876;amd64;amd64"))
	require.NoError(t, err)
	require.Equal(t, 1, legacy.Weight)
	require.Equal(t, "", legacy.Flavor)
	require.Zero(t, legacy.MonitoringPort)
	ic, err := registration.ParseNodeRegistrationPayload("ROME", "ic", []byte("127.0.0.1;50051;0;amd64;amd64;3.5;monitoring=32123"))
	require.NoError(t, err)
	require.Equal(t, 32123, ic.MonitoringPort)
	require.Equal(t, 3.5, ic.HoldTimeoutS)
	require.Equal(t, 50051, ic.APIPort)

	// Worker payload with both weight and flavor.
	flavored, err := registration.ParseNodeRegistrationPayload("ROME", "n2", []byte("127.0.0.1;1324;9877;amd64;amd64;w=2;f=mem-opt"))
	require.NoError(t, err)
	require.Equal(t, 2, flavored.Weight)
	require.Equal(t, "mem-opt", flavored.Flavor)
	require.Equal(t, 0.0, flavored.HoldTimeoutS)

	// Worker payload with weight=1 (omitted) and explicit flavor.
	unitFlavored, err := registration.ParseNodeRegistrationPayload("ROME", "n3", []byte("127.0.0.1;1325;9878;amd64;amd64;f=small"))
	require.NoError(t, err)
	require.Equal(t, 1, unitFlavored.Weight)
	require.Equal(t, "small", unitFlavored.Flavor)

	// InfraController payload with holdTimeoutS stays backwards-compatible.
	ic, err = registration.ParseNodeRegistrationPayload("ROME", "ic1", []byte("127.0.0.1;50051;0;amd64;amd64;5.5"))
	require.NoError(t, err)
	require.Equal(t, 5.5, ic.HoldTimeoutS)
	require.Equal(t, 1, ic.Weight)
	require.Equal(t, "", ic.Flavor)
}
