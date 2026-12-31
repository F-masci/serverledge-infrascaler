package power

import "strings"

const DefaultGCPProfile = "gcp:n2"

// CurvePoint represents a (CPU utilization, watts per vCPU) anchor point
// derived from SPECpower / Cloud Carbon Footprint datasets for piecewise-linear interpolation.
type CurvePoint struct {
	Util  float64 // [0, 1]
	Watts float64 // Watts per vCPU
}

// MachineProfile describes a cloud VM family's per-vCPU power curve and DRAM factor.
type MachineProfile struct {
	Name          string
	DefaultVCPUs  int // 0 = dynamically use runtime/sample vCPUs
	CurvePerVCPU  []CurvePoint
	MemWattsPerGB float64
}

// CCF endpoints in W/vCPU. See CCFEstimator for sources and calibration.
var gcpN2Curve = []CurvePoint{{Util: 0, Watts: 0.69}, {Util: 1, Watts: 3.75}}
var iceLakeCurve = []CurvePoint{{Util: 0, Watts: 0.77}, {Util: 1, Watts: 3.65}}

// GCPProfiles maps normalized profile names to their MachineProfile presets.
// Additional GCP families can be added directly here.
var GCPProfiles = map[string]MachineProfile{
	"gcp:n2": {
		Name:          "gcp:n2",
		DefaultVCPUs:  0,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-ice-lake": {
		Name:          "gcp:n2-ice-lake",
		CurvePerVCPU:  iceLakeCurve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-standard-2": {
		Name:          "gcp:n2-standard-2",
		DefaultVCPUs:  2,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-standard-4": {
		Name:          "gcp:n2-standard-4",
		DefaultVCPUs:  4,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-standard-8": {
		Name:          "gcp:n2-standard-8",
		DefaultVCPUs:  8,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-standard-16": {
		Name:          "gcp:n2-standard-16",
		DefaultVCPUs:  16,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-highcpu-4": {
		Name:          "gcp:n2-highcpu-4",
		DefaultVCPUs:  4,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
	"gcp:n2-highmem-4": {
		Name:          "gcp:n2-highmem-4",
		DefaultVCPUs:  4,
		CurvePerVCPU:  gcpN2Curve,
		MemWattsPerGB: DefaultMemWattsGB,
	},
}

// LookupGCPProfile resolves a profile name.
func LookupGCPProfile(name string) (MachineProfile, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		key = DefaultGCPProfile
	}
	if !strings.HasPrefix(key, "gcp:") {
		key = "gcp:" + key
	}
	if p, ok := GCPProfiles[key]; ok {
		return p, true
	}
	// Fallback for any other n2-* variant (e.g. n2-standard-32, n2-custom-6-16384):
	// reuse the N2 per-vCPU curve and scale dynamically by the VM's vCPU count.
	if strings.HasPrefix(key, "gcp:n2-") {
		p := GCPProfiles[DefaultGCPProfile]
		p.Name = key
		return p, true
	}
	return MachineProfile{}, false
}
