package window

import (
	"math"
	"testing"
	"time"
)

func TestHistogramEmptyAndSingle(t *testing.T) {
	var h Histogram
	if h.Count() != 0 || h.Quantiles() != (Quantiles{}) {
		t.Fatalf("empty histogram returned %+v", h.Quantiles())
	}
	h.Observe(42 * time.Millisecond)
	q := h.Quantiles()
	if h.Count() != 1 || q.P50 != 42*time.Millisecond || q.P95 != 42*time.Millisecond || q.P99 != 42*time.Millisecond {
		t.Fatalf("single-sample quantiles mismatch: %+v", q)
	}
}

func TestHistogramUniformAccuracy(t *testing.T) {
	var h Histogram
	const n = 2000
	exact := make([]time.Duration, n)
	for i := range n {
		d := time.Duration(i+1) * time.Millisecond
		exact[i] = d
		h.Observe(d)
	}
	want := ResponseQuantiles(exact)
	got := h.Quantiles()
	checkRel := func(name string, got, want time.Duration) {
		t.Helper()
		rel := math.Abs(float64(got-want)) / float64(want)
		if rel > 0.015 {
			t.Errorf("%s=%v, want %v (rel error %.4f > 0.015)", name, got, want, rel)
		}
	}
	checkRel("P50", got.P50, want.P50)
	checkRel("P90", got.P90, want.P90)
	checkRel("P95", got.P95, want.P95)
	checkRel("P99", got.P99, want.P99)
}

func TestHistogramBimodalAndClone(t *testing.T) {
	var h Histogram
	for range 900 {
		h.Observe(10 * time.Millisecond) // warm starts
	}
	for range 100 {
		h.Observe(800 * time.Millisecond) // cold starts
	}
	cp := h.Clone()
	// Mutating the original after Clone must not affect the snapshot.
	for range 500 {
		h.Observe(5 * time.Second)
	}
	q := cp.Quantiles()
	if cp.Count() != 1000 {
		t.Fatalf("cloned count=%d, want 1000", cp.Count())
	}
	if math.Abs(float64(q.P50-10*time.Millisecond))/float64(10*time.Millisecond) > 0.015 {
		t.Fatalf("unexpected bimodal P50: %v", q.P50)
	}
	if math.Abs(float64(q.P95-800*time.Millisecond))/float64(800*time.Millisecond) > 0.015 {
		t.Fatalf("unexpected bimodal P95: %v", q.P95)
	}
}

func TestHistogramSubMillisecondAndLargeValues(t *testing.T) {
	var h Histogram
	h.Observe(-5 * time.Millisecond)
	for range 98 {
		h.Observe(250 * time.Microsecond)
	}
	h.Observe(time.Hour)
	q := h.Quantiles()
	if h.Count() != 100 {
		t.Fatalf("count=%d, want 100", h.Count())
	}
	if q.P50 < 240*time.Microsecond || q.P50 > 260*time.Microsecond {
		t.Fatalf("unexpected sub-ms P50: %v", q.P50)
	}
	if q.P99 > time.Hour || q.P99 < 240*time.Microsecond {
		t.Fatalf("unexpected P99: %v", q.P99)
	}
}
