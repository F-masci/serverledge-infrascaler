package window

import (
	"math"
	"time"

	"github.com/DataDog/sketches-go/ddsketch"
)

const defaultRelativeAccuracy = 0.01

// Histogram tracks cumulative duration distributions using DataDog's DDSketch
// with a guaranteed relative accuracy of 1%. The zero value is ready to use.
type Histogram struct {
	count  uint64
	min    time.Duration
	max    time.Duration
	sketch *ddsketch.DDSketch
}

// Observe records a single duration sample into the sketch.
func (h *Histogram) Observe(v time.Duration) {
	if v < 0 {
		v = 0
	}
	if h.sketch == nil {
		// defaultRelativeAccuracy is a valid constant in (0, 1), so creation cannot fail.
		h.sketch, _ = ddsketch.NewDefaultDDSketch(defaultRelativeAccuracy)
	}
	if h.count == 0 || v < h.min {
		h.min = v
	}
	if h.count == 0 || v > h.max {
		h.max = v
	}
	h.count++
	_ = h.sketch.Add(float64(v))
}

// Count returns the total number of observed samples.
func (h *Histogram) Count() uint64 { return h.count }

// Clone returns an independent deep copy suitable for lock-free snapshot queries.
func (h *Histogram) Clone() Histogram {
	cp := Histogram{count: h.count, min: h.min, max: h.max}
	if h.sketch != nil {
		cp.sketch = h.sketch.Copy()
	}
	return cp
}

// Quantiles estimates P50, P90, P95, and P99 over all observed samples,
// clamped to the exact observed [min, max] range.
func (h *Histogram) Quantiles() Quantiles {
	if h.count == 0 || h.sketch == nil {
		return Quantiles{}
	}
	if h.count == 1 || h.min == h.max {
		return Quantiles{P50: h.min, P90: h.min, P95: h.min, P99: h.min}
	}
	vals, err := h.sketch.GetValuesAtQuantiles([]float64{0.50, 0.90, 0.95, 0.99})
	if err != nil || len(vals) != 4 {
		return Quantiles{}
	}
	clamp := func(x float64) time.Duration {
		d := time.Duration(math.Round(x))
		if d < h.min {
			return h.min
		}
		if d > h.max {
			return h.max
		}
		return d
	}
	return Quantiles{
		P50: clamp(vals[0]),
		P90: clamp(vals[1]),
		P95: clamp(vals[2]),
		P99: clamp(vals[3]),
	}
}

// BinsNS returns disjoint counts keyed by the rounded representative duration.
// Export from a detached copy so readers can merge sketches across instances.
func (h *Histogram) BinsNS() map[int64]uint64 {
	if h.sketch == nil {
		return nil
	}
	bins := make(map[int64]uint64)
	h.sketch.ForEach(func(value, count float64) bool {
		if count > 0 {
			bins[int64(math.Round(value))] += uint64(count)
		}
		return false
	})
	return bins
}
