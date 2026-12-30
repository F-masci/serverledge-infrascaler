package power

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultDiskStatsPath = "/proc/diskstats"
	bytesPerSector       = 512.0
	bytesPerMB           = 1024.0 * 1024.0
)

type diskSnapshot struct {
	at           time.Time
	readSectors  uint64
	writeSectors uint64
	valid        bool
}

// DiskSampler computes aggregate block device read/write throughput (MB/s) from /proc/diskstats.
type DiskSampler struct {
	path string
	prev diskSnapshot
}

// NewDiskSampler returns a DiskSampler reading from /proc/diskstats.
func NewDiskSampler() *DiskSampler {
	return &DiskSampler{path: defaultDiskStatsPath}
}

// SampleMBs returns (readMBs, writeMBs) since the previous call.
// On the first call or if /proc/diskstats is unavailable, it returns (0, 0).
func (d *DiskSampler) SampleMBs(now time.Time) (float64, float64) {
	cur := readDiskStats(d.path, now)
	if !cur.valid {
		return 0, 0
	}

	prev := d.prev
	d.prev = cur
	if !prev.valid || !cur.at.After(prev.at) {
		return 0, 0
	}

	dt := cur.at.Sub(prev.at).Seconds()
	if dt <= 0 {
		return 0, 0
	}

	var readDelta, writeDelta uint64
	if cur.readSectors >= prev.readSectors {
		readDelta = cur.readSectors - prev.readSectors
	}
	if cur.writeSectors >= prev.writeSectors {
		writeDelta = cur.writeSectors - prev.writeSectors
	}

	readMBs := (float64(readDelta) * bytesPerSector) / bytesPerMB / dt
	writeMBs := (float64(writeDelta) * bytesPerSector) / bytesPerMB / dt

	return readMBs, writeMBs
}

func readDiskStats(path string, now time.Time) diskSnapshot {
	f, err := os.Open(path)
	if err != nil {
		return diskSnapshot{}
	}
	defer func() { _ = f.Close() }()

	var snap diskSnapshot
	snap.at = now
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		// /proc/diskstats has at least 14 columns:
		// 0:major 1:minor 2:name ... 5:sectors_read ... 9:sectors_written
		if len(fields) < 10 {
			continue
		}
		if !isWholeDisk(fields[2]) {
			continue
		}

		rSec, err1 := strconv.ParseUint(fields[5], 10, 64)
		wSec, err2 := strconv.ParseUint(fields[9], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}

		snap.readSectors += rSec
		snap.writeSectors += wSec
		snap.valid = true
	}

	if err := scanner.Err(); err != nil {
		return diskSnapshot{}
	}

	return snap
}

// isWholeDisk filters out partitions, loop, and ram devices to avoid double-counting sectors.
func isWholeDisk(name string) bool {
	if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "ram") || strings.HasPrefix(name, "dm-") {
		return false
	}
	if strings.HasPrefix(name, "nvme") {
		return !strings.Contains(name, "p")
	}
	if len(name) == 0 {
		return false
	}
	last := name[len(name)-1]
	return last < '0' || last > '9'
}
