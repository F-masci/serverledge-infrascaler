package profiling

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const defaultProcRoot = "/proc"

var (
	cpuClockTicksOnce      sync.Once
	cpuClockTicksPerSecond uint64
	cpuClockTicksErr       error
)

// NodeCPUStatSnapshot contains cumulative host/VM CPU counters read from
// /proc/stat. Values are expressed in Linux clock ticks.
type NodeCPUStatSnapshot struct {
	UserTicks      uint64
	NiceTicks      uint64
	KernelTicks    uint64
	IdleTicks      uint64
	IOWaitTicks    uint64
	IRQTicks       uint64
	SoftIRQTicks   uint64
	StealTicks     uint64
	GuestTicks     uint64
	GuestNiceTicks uint64
	AvailableCPUs  int
}

// NodeMemorySnapshot contains point-in-time host/VM memory values read from
// /proc/meminfo.
type NodeMemorySnapshot struct {
	TotalBytes     uint64
	FreeBytes      uint64
	AvailableBytes uint64
}

// NodeVMStatSnapshot contains cumulative host/VM counters read from
// /proc/vmstat.
type NodeVMStatSnapshot struct {
	PageFaults uint64
}

// NodeResourceSnapshot is a point-in-time view of node-scoped counters.
//
// These values describe the operating-system environment visible to
// Serverledge and are intentionally kept separate from container-scoped
// Docker/cgroup data.
type NodeResourceSnapshot struct {
	ReadAt           time.Time
	CPU              NodeCPUStatSnapshot
	Memory           NodeMemorySnapshot
	VMStat           NodeVMStatSnapshot
	CPUAvailable     bool
	MemoryAvailable  bool
	VMStatAvailable  bool
	CollectionErrors []string
}

// NodeResourceProfile contains node-scoped measurements for the same interval
// in which one warm invocation is profiled.
//
// These values describe the node or VM environment. They must not be
// interpreted as exclusive consumption by the function.
type NodeResourceProfile struct {
	Collected           bool     `json:"collected"`
	Complete            bool     `json:"complete"`
	Errors              []string `json:"errors,omitempty"`
	CPUAvailable        bool     `json:"cpu_available"`
	MemoryAvailable     bool     `json:"memory_available"`
	VMStatAvailable     bool     `json:"vm_stat_available"`
	AvailableCPUs       int      `json:"available_cpus"`
	ExecutionWallTimeMs float64  `json:"execution_wall_time_ms"`

	// CPUClockTicks* and the raw tick deltas preserve the native /proc/stat
	// representation. They allow downstream consumers to reproduce SAAF's
	// direct jiffy-to-millisecond conversion without changing the historical
	// normalized CPU millisecond fields below.
	CPUClockTicksAvailable bool   `json:"cpu_clock_ticks_available"`
	CPUClockTicksPerSecond uint64 `json:"cpu_clock_ticks_per_second"`
	CPUUserDeltaTicks      uint64 `json:"cpu_user_delta_ticks"`
	CPUNiceDeltaTicks      uint64 `json:"cpu_nice_delta_ticks"`
	CPUKernelDeltaTicks    uint64 `json:"cpu_kernel_delta_ticks"`
	CPUIdleDeltaTicks      uint64 `json:"cpu_idle_delta_ticks"`
	CPUIOWaitDeltaTicks    uint64 `json:"cpu_iowait_delta_ticks"`
	CPUIRQDeltaTicks       uint64 `json:"cpu_irq_delta_ticks"`
	CPUSoftIRQDeltaTicks   uint64 `json:"cpu_soft_irq_delta_ticks"`
	CPUStealDeltaTicks     uint64 `json:"cpu_steal_delta_ticks"`
	CPUGuestDeltaTicks     uint64 `json:"cpu_guest_delta_ticks"`
	CPUGuestNiceDeltaTicks uint64 `json:"cpu_guest_nice_delta_ticks"`

	// Historical Serverledge CPU millisecond fields. These remain unchanged:
	// they are normalized over ExecutionWallTimeMs * AvailableCPUs and user/nice
	// exclude guest/guest_nice so the modes are mutually exclusive.
	CPUUserDeltaMs          float64 `json:"cpu_user_delta_ms"`
	CPUNiceDeltaMs          float64 `json:"cpu_nice_delta_ms"`
	CPUKernelDeltaMs        float64 `json:"cpu_kernel_delta_ms"`
	CPUIdleDeltaMs          float64 `json:"cpu_idle_delta_ms"`
	CPUIOWaitDeltaMs        float64 `json:"cpu_iowait_delta_ms"`
	CPUIRQDeltaMs           float64 `json:"cpu_irq_delta_ms"`
	CPUSoftIRQDeltaMs       float64 `json:"cpu_soft_irq_delta_ms"`
	CPUStealDeltaMs         float64 `json:"cpu_steal_delta_ms"`
	CPUGuestDeltaMs         float64 `json:"cpu_guest_delta_ms"`
	CPUGuestNiceDeltaMs     float64 `json:"cpu_guest_nice_delta_ms"`
	TotalMemoryBeforeBytes  uint64  `json:"total_memory_before_bytes"`
	TotalMemoryAfterBytes   uint64  `json:"total_memory_after_bytes"`
	FreeMemoryBeforeBytes   uint64  `json:"free_memory_before_bytes"`
	FreeMemoryAfterBytes    uint64  `json:"free_memory_after_bytes"`
	PageFaultsBefore        uint64  `json:"page_faults_before"`
	PageFaultsAfter         uint64  `json:"page_faults_after"`
	PageFaultsDelta         uint64  `json:"page_faults_delta"`
	SnapshotStartOverheadMs float64 `json:"snapshot_start_overhead_ms"`
	SnapshotEndOverheadMs   float64 `json:"snapshot_end_overhead_ms"`
	SnapshotTotalOverheadMs float64 `json:"snapshot_total_overhead_ms"`
}

// getCPUClockTicksPerSecond returns the Linux USER_HZ value used by
// /proc/stat. SAAF 0.7 obtains the same value through `getconf CLK_TCK`.
//
// The command is executed at most once per Serverledge process so collecting
// per-invocation profiles does not repeatedly spawn a subprocess.
func getCPUClockTicksPerSecond() (uint64, error) {
	cpuClockTicksOnce.Do(
		func() {
			output, err := exec.Command("getconf", "CLK_TCK").Output()
			if err != nil {
				cpuClockTicksErr = fmt.Errorf("getconf CLK_TCK failed: %w", err)
				return
			}

			value := strings.TrimSpace(string(output))
			parsed, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				cpuClockTicksErr = fmt.Errorf("invalid getconf CLK_TCK value %q: %w", value, err)
				return
			}

			if parsed == 0 {
				cpuClockTicksErr = errors.New("getconf CLK_TCK returned zero")
				return
			}

			cpuClockTicksPerSecond = parsed
		},
	)

	return cpuClockTicksPerSecond, cpuClockTicksErr
}

// ReadNodeResourceSnapshot reads all supported node-scoped procfs sources.
//
// Partial collection is accepted. The returned snapshot records availability
// and errors independently for CPU, memory and VM statistics.
//
// An error is returned only when none of the three sources can be collected.
func ReadNodeResourceSnapshot() (NodeResourceSnapshot, error) {
	return readNodeResourceSnapshotFromRoot(defaultProcRoot)
}

func readNodeResourceSnapshotFromRoot(procRoot string) (NodeResourceSnapshot, error) {

	snapshot, collectionErrors := readNodeUsage(procRoot)
	vmStatData, err := os.ReadFile(filepath.Join(procRoot, "vmstat"))
	if err != nil {
		message := fmt.Sprintf("proc_vmstat_read_failed: %v", err)
		snapshot.CollectionErrors = append(snapshot.CollectionErrors, message)
		collectionErrors = append(collectionErrors, errors.New(message))
	} else {
		vmStat, parseErr := parseProcVMStat(vmStatData)
		if parseErr != nil {
			message := fmt.Sprintf("proc_vmstat_parse_failed: %v", parseErr)
			snapshot.CollectionErrors = append(snapshot.CollectionErrors, message)
			collectionErrors = append(collectionErrors, errors.New(message))
		} else {
			snapshot.VMStat = vmStat
			snapshot.VMStatAvailable = true
		}
	}

	if !snapshot.CPUAvailable && !snapshot.MemoryAvailable && !snapshot.VMStatAvailable {
		return snapshot, errors.Join(collectionErrors...)
	}

	return snapshot, nil
}

// NewInvalidNodeResourceProfile creates a profile describing a complete
// failure of the initial or final node snapshot.
//
// The failure remains observability data and never prevents the invocation.
func NewInvalidNodeResourceProfile(reason string, startOverhead time.Duration, endOverhead time.Duration) *NodeResourceProfile {

	return &NodeResourceProfile{
		Collected:               false,
		Complete:                false,
		Errors:                  []string{reason},
		SnapshotStartOverheadMs: durationMilliseconds(startOverhead),
		SnapshotEndOverheadMs:   durationMilliseconds(endOverhead),
		SnapshotTotalOverheadMs: durationMilliseconds(startOverhead + endOverhead),
	}
}

// BuildNodeResourceProfile calculates node-scoped values and deltas from two
// procfs snapshots.
//
// The raw CPU tick deltas are retained for auditability. CPU milliseconds and
// percentages are normalized over the CPU time theoretically available during
// the measured wall-clock interval.
func BuildNodeResourceProfile(before NodeResourceSnapshot, after NodeResourceSnapshot, executionWallTime time.Duration, startOverhead time.Duration, endOverhead time.Duration) *NodeResourceProfile {

	profile :=
		&NodeResourceProfile{
			Collected: before.CPUAvailable ||
				before.MemoryAvailable ||
				before.VMStatAvailable ||
				after.CPUAvailable ||
				after.MemoryAvailable ||
				after.VMStatAvailable,

			CPUAvailable:            before.CPUAvailable && after.CPUAvailable,
			MemoryAvailable:         before.MemoryAvailable && after.MemoryAvailable,
			VMStatAvailable:         before.VMStatAvailable && after.VMStatAvailable,
			ExecutionWallTimeMs:     durationMilliseconds(executionWallTime),
			SnapshotStartOverheadMs: durationMilliseconds(startOverhead),
			SnapshotEndOverheadMs:   durationMilliseconds(endOverhead),
			SnapshotTotalOverheadMs: durationMilliseconds(startOverhead + endOverhead),
		}

	profile.Errors = append(profile.Errors, prefixNodeErrors("before", before.CollectionErrors)...)
	profile.Errors = append(profile.Errors, prefixNodeErrors("after", after.CollectionErrors)...)

	if profile.CPUAvailable {
		err := populateNodeCPUProfile(profile, before.CPU, after.CPU)
		if err != nil {
			profile.CPUAvailable = false
			profile.Errors = append(profile.Errors, err.Error())
		}
	} else {
		profile.Errors = append(profile.Errors, "cpu_snapshot_incomplete")
	}

	if profile.MemoryAvailable {
		profile.TotalMemoryBeforeBytes = before.Memory.TotalBytes
		profile.TotalMemoryAfterBytes = after.Memory.TotalBytes
		profile.FreeMemoryBeforeBytes = before.Memory.FreeBytes
		profile.FreeMemoryAfterBytes = after.Memory.FreeBytes
	} else {
		profile.Errors = append(profile.Errors, "memory_snapshot_incomplete")
	}

	if profile.VMStatAvailable {
		var ok bool
		profile.PageFaultsBefore = before.VMStat.PageFaults
		profile.PageFaultsAfter = after.VMStat.PageFaults
		profile.PageFaultsDelta, ok = counterDelta(after.VMStat.PageFaults, before.VMStat.PageFaults)
		if !ok {
			profile.VMStatAvailable = false
			profile.Errors = append(profile.Errors, "node_page_fault_counter_regressed")
		}

	} else {
		profile.Errors = append(profile.Errors, "vmstat_snapshot_incomplete")
	}

	profile.Complete = profile.CPUAvailable && profile.MemoryAvailable && profile.VMStatAvailable
	return profile
}

func parseProcStat(data io.Reader) (NodeCPUStatSnapshot, error) {

	var result NodeCPUStatSnapshot
	var aggregateFound bool

	// The CPU lines are contiguous at the start of /proc/stat. Stop before
	// the potentially very large interrupt counters and parse only the
	// aggregate values, counting the logical CPUs from their names.
	reader := bufio.NewReader(data)
	for {
		prefix, err := reader.Peek(3)
		if err == io.EOF {
			break
		}
		if err != nil {
			return result, fmt.Errorf("read /proc/stat: %w", err)
		}
		if string(prefix) != "cpu" {
			break
		}
		line, err := reader.ReadSlice('\n')
		if err != nil && err != io.EOF {
			return result, fmt.Errorf("read CPU counters: %w", err)
		}
		end := bytes.IndexAny(line, " \t\n")
		if end < 0 {
			end = len(line)
		}
		name := string(line[:end])
		if name == "cpu" {
			fields := strings.Fields(string(line))
			if len(fields) < 5 {
				return result, fmt.Errorf("aggregate cpu line has %d fields", len(fields))
			}

			values := make([]uint64, 10)
			for index := 1; index < len(fields) && index <= 10; index++ {
				value, err := strconv.ParseUint(fields[index], 10, 64)
				if err != nil {
					return result,
						fmt.Errorf("invalid cpu field %d (%q): %w", index, fields[index], err)
				}
				values[index-1] = value
			}

			result.UserTicks = values[0]
			result.NiceTicks = values[1]
			result.KernelTicks = values[2]
			result.IdleTicks = values[3]
			result.IOWaitTicks = values[4]
			result.IRQTicks = values[5]
			result.SoftIRQTicks = values[6]
			result.StealTicks = values[7]
			result.GuestTicks = values[8]
			result.GuestNiceTicks = values[9]

			aggregateFound = true
			continue
		}

		if isPerCPUName(name) {
			result.AvailableCPUs++
		}
	}

	if !aggregateFound {
		return result, errors.New("aggregate cpu line not found")
	}

	if result.AvailableCPUs == 0 {
		return result, errors.New("no per-cpu lines found")
	}

	return result, nil
}

func parseProcMemInfo(data io.Reader) (NodeMemorySnapshot, error) {

	values := make(map[string]uint64)
	scanner := bufio.NewScanner(data)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 2 {
			continue
		}
		key := strings.TrimSuffix(fields[0], ":")
		if key != "MemTotal" && key != "MemFree" && key != "MemAvailable" {
			continue
		}

		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return NodeMemorySnapshot{}, fmt.Errorf("invalid %s value %q: %w", key, fields[1], err)
		}
		multiplier := uint64(1)
		if len(fields) >= 3 {
			switch strings.ToLower(fields[2]) {
			case "kb":
				multiplier = 1024

			case "b":
				multiplier = 1

			default:
				return NodeMemorySnapshot{}, fmt.Errorf("unsupported %s unit %q", key, fields[2])
			}
		}

		if value > (math.MaxUint64 / multiplier) {
			return NodeMemorySnapshot{}, fmt.Errorf("%s overflows bytes", key)
		}

		values[key] = value * multiplier
		if len(values) == 3 {
			break
		}
	}

	if err := scanner.Err(); err != nil {
		return NodeMemorySnapshot{}, fmt.Errorf("scan /proc/meminfo: %w", err)
	}

	requiredFields := []string{"MemTotal", "MemFree", "MemAvailable"}
	for _, required := range requiredFields {
		if _, ok := values[required]; !ok {
			return NodeMemorySnapshot{}, fmt.Errorf("%s not found", required)
		}
	}

	return NodeMemorySnapshot{TotalBytes: values["MemTotal"], FreeBytes: values["MemFree"], AvailableBytes: values["MemAvailable"]}, nil
}

func parseProcVMStat(data []byte) (NodeVMStatSnapshot, error) {

	values := make(map[string]uint64)

	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 2 {
			continue
		}

		if fields[0] != "pgfault" {
			continue
		}

		value, err := strconv.ParseUint(fields[1], 10, 64)

		if err != nil {
			return NodeVMStatSnapshot{}, fmt.Errorf("invalid %s value %q: %w", fields[0], fields[1], err)
		}

		values[fields[0]] = value
	}

	if err := scanner.Err(); err != nil {
		return NodeVMStatSnapshot{}, fmt.Errorf("scan /proc/vmstat: %w", err)
	}

	if _, ok := values["pgfault"]; !ok {
		return NodeVMStatSnapshot{}, fmt.Errorf("%s not found", "pgfault")
	}

	return NodeVMStatSnapshot{PageFaults: values["pgfault"]}, nil
}

func populateNodeCPUProfile(profile *NodeResourceProfile, before NodeCPUStatSnapshot, after NodeCPUStatSnapshot) error {

	type counterPair struct {
		name   string
		before uint64
		after  uint64
		target *uint64
	}

	// CPU counters are read in Linux clock ticks. Schema 6 retains those raw
	// deltas because SAAF converts them directly with 1000/CLK_TCK. The
	// historical normalized millisecond fields are still calculated below.
	var (
		rawUserDelta   uint64
		rawNiceDelta   uint64
		userTicks      uint64
		niceTicks      uint64
		kernelTicks    uint64
		idleTicks      uint64
		ioWaitTicks    uint64
		irqTicks       uint64
		softIRQTicks   uint64
		stealTicks     uint64
		guestTicks     uint64
		guestNiceTicks uint64
	)

	pairs :=
		[]counterPair{
			{
				name:   "cpu_user",
				before: before.UserTicks,
				after:  after.UserTicks,
				target: &rawUserDelta,
			},
			{
				name:   "cpu_nice",
				before: before.NiceTicks,
				after:  after.NiceTicks,
				target: &rawNiceDelta,
			},
			{
				name:   "cpu_kernel",
				before: before.KernelTicks,
				after:  after.KernelTicks,
				target: &kernelTicks,
			},
			{
				name:   "cpu_idle",
				before: before.IdleTicks,
				after:  after.IdleTicks,
				target: &idleTicks,
			},
			{
				name:   "cpu_iowait",
				before: before.IOWaitTicks,
				after:  after.IOWaitTicks,
				target: &ioWaitTicks,
			},
			{
				name:   "cpu_irq",
				before: before.IRQTicks,
				after:  after.IRQTicks,
				target: &irqTicks,
			},
			{
				name:   "cpu_softirq",
				before: before.SoftIRQTicks,
				after:  after.SoftIRQTicks,
				target: &softIRQTicks,
			},
			{
				name:   "cpu_steal",
				before: before.StealTicks,
				after:  after.StealTicks,
				target: &stealTicks,
			},
			{
				name:   "cpu_guest",
				before: before.GuestTicks,
				after:  after.GuestTicks,
				target: &guestTicks,
			},
			{
				name:   "cpu_guest_nice",
				before: before.GuestNiceTicks,
				after:  after.GuestNiceTicks,
				target: &guestNiceTicks,
			},
		}

	for _, pair := range pairs {
		delta, ok := counterDelta(pair.after, pair.before)
		if !ok {
			return fmt.Errorf("node_%s_counter_regressed", pair.name)
		}
		*pair.target = delta
	}

	// Preserve the raw /proc/stat deltas exactly as exposed by Linux. In
	// particular CPUUserDeltaTicks and CPUNiceDeltaTicks intentionally still
	// include guest and guest_nice, matching SAAF's direct reading semantics.
	profile.CPUUserDeltaTicks = rawUserDelta
	profile.CPUNiceDeltaTicks = rawNiceDelta
	profile.CPUKernelDeltaTicks = kernelTicks
	profile.CPUIdleDeltaTicks = idleTicks
	profile.CPUIOWaitDeltaTicks = ioWaitTicks
	profile.CPUIRQDeltaTicks = irqTicks
	profile.CPUSoftIRQDeltaTicks = softIRQTicks
	profile.CPUStealDeltaTicks = stealTicks
	profile.CPUGuestDeltaTicks = guestTicks
	profile.CPUGuestNiceDeltaTicks = guestNiceTicks

	clockTicksPerSecond, clockErr :=
		getCPUClockTicksPerSecond()

	if clockErr != nil {
		profile.CPUClockTicksAvailable = false
		profile.Errors = append(profile.Errors, fmt.Sprintf("cpu_clock_ticks_unavailable: %v", clockErr))
	} else {
		profile.CPUClockTicksAvailable = true
		profile.CPUClockTicksPerSecond = clockTicksPerSecond
	}

	// Linux includes guest time in user time and guest_nice time in nice
	// time. Subtracting them makes the exported CPU modes mutually exclusive.
	if guestTicks > rawUserDelta {
		return errors.New("node_cpu_guest_exceeds_user")
	}

	if guestNiceTicks > rawNiceDelta {
		return errors.New("node_cpu_guest_nice_exceeds_nice")
	}

	userTicks = rawUserDelta - guestTicks
	niceTicks = rawNiceDelta - guestNiceTicks
	totalTicks := sumNodeUint64(
		userTicks,
		niceTicks,
		kernelTicks,
		idleTicks,
		ioWaitTicks,
		irqTicks,
		softIRQTicks,
		stealTicks,
		guestTicks,
		guestNiceTicks,
	)

	if totalTicks == 0 {
		return errors.New("node_cpu_total_delta_zero")
	}

	profile.AvailableCPUs = after.AvailableCPUs

	if profile.AvailableCPUs <= 0 {
		profile.AvailableCPUs = before.AvailableCPUs
	}

	if profile.AvailableCPUs <= 0 {
		return errors.New("node_available_cpus_invalid")
	}

	availableCPUTimeMs := profile.ExecutionWallTimeMs * float64(profile.AvailableCPUs)

	normalizedMs := func(ticks uint64) float64 {
		return availableCPUTimeMs * (float64(ticks) / float64(totalTicks))
	}

	profile.CPUUserDeltaMs = normalizedMs(userTicks)
	profile.CPUNiceDeltaMs = normalizedMs(niceTicks)
	profile.CPUKernelDeltaMs = normalizedMs(kernelTicks)
	profile.CPUIdleDeltaMs = normalizedMs(idleTicks)
	profile.CPUIOWaitDeltaMs = normalizedMs(ioWaitTicks)
	profile.CPUIRQDeltaMs = normalizedMs(irqTicks)
	profile.CPUSoftIRQDeltaMs = normalizedMs(softIRQTicks)
	profile.CPUStealDeltaMs = normalizedMs(stealTicks)
	profile.CPUGuestDeltaMs = normalizedMs(guestTicks)
	profile.CPUGuestNiceDeltaMs = normalizedMs(guestNiceTicks)

	return nil
}

func isPerCPUName(value string) bool {

	if len(value) <= 3 || !strings.HasPrefix(value, "cpu") {
		return false
	}

	for _, character := range value[3:] {
		if character < '0' || character > '9' {
			return false
		}
	}

	return true
}

func prefixNodeErrors(prefix string, values []string) []string {

	result := make([]string, 0, len(values))
	for _, value := range values {
		result = append(result, prefix+": "+value)
	}

	return result
}

func sumNodeUint64(values ...uint64) uint64 {
	var result uint64
	for _, value := range values {
		result += value
	}

	return result
}

// ReadNodeUsage reuses the profiling readers without scanning vmstat or
// converting ticks to milliseconds for every monitoring sample.
func ReadNodeUsage() NodeResourceSnapshot {
	snapshot, _ := readNodeUsage(defaultProcRoot)
	return snapshot
}

func readNodeUsage(procRoot string) (NodeResourceSnapshot, []error) {
	snapshot := NodeResourceSnapshot{ReadAt: time.Now()}
	var collectionErrors []error
	statData, err := os.Open(filepath.Join(procRoot, "stat"))
	if err != nil {
		message := fmt.Sprintf("proc_stat_read_failed: %v", err)
		snapshot.CollectionErrors = append(snapshot.CollectionErrors, message)
		collectionErrors = append(collectionErrors, errors.New(message))
	} else {
		cpu, parseErr := parseProcStat(statData)
		statData.Close()
		if parseErr != nil {
			message := fmt.Sprintf("proc_stat_parse_failed: %v", parseErr)
			snapshot.CollectionErrors = append(snapshot.CollectionErrors, message)
			collectionErrors = append(collectionErrors, errors.New(message))
		} else {
			snapshot.CPU = cpu
			snapshot.CPUAvailable = true
		}
	}

	memInfoData, err := os.Open(filepath.Join(procRoot, "meminfo"))
	if err != nil {
		message := fmt.Sprintf("proc_meminfo_read_failed: %v", err)
		snapshot.CollectionErrors = append(snapshot.CollectionErrors, message)
		collectionErrors = append(collectionErrors, errors.New(message))
	} else {
		memory, parseErr := parseProcMemInfo(memInfoData)
		memInfoData.Close()
		if parseErr != nil {
			message := fmt.Sprintf("proc_meminfo_parse_failed: %v", parseErr)
			snapshot.CollectionErrors = append(snapshot.CollectionErrors, message)
			collectionErrors = append(collectionErrors, errors.New(message))
		} else {
			snapshot.Memory = memory
			snapshot.MemoryAvailable = true
		}
	}

	return snapshot, collectionErrors
}
