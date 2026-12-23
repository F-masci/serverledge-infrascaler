package infracontroller

import "time"

type Command struct {
	ID, Action, Origin, Result, Reason      string
	Started, Finished                       time.Time
	Requested, Scheduled, Succeeded, Failed int
}

// Count a command once and track requested and scheduled node operations separately.
func (r *Registry) Accept(c Command) {
	r.LastAction, r.LastActionAt = c.Action, c.Started
	r.Requested += int64(c.Requested)
	r.Scheduled += int64(c.Scheduled)
	switch c.Action {
	case "SCALE_OUT":
		r.ScaleOutAccepted++
	case "SCALE_IN":
		r.ScaleInAccepted++
	case "HOLD":
		r.HoldCount++
	}
	if c.Origin == "wake" {
		r.LastAction = "WAKE"
		r.WakeCount++
	}
}

// Finish counts commands independently of their individual node operations.
// A short allocation or a mixed batch is partial even when gRPC reports success.
func (r *Registry) Finish(c Command, resumed bool) {
	switch {
	case c.Result == "rejected":
		r.RejectedCount++
		r.Failure(c.Reason)
		if c.Origin == "wake" {
			r.WakeRejected++
		}
	case c.Succeeded == 0 && c.Failed > 0:
		c.Result = "failed"
		r.Failed++
	case c.Succeeded < c.Requested:
		c.Result = "partial"
		if c.Reason == "" {
			c.Reason = "insufficient_capacity"
		}
		r.Partial++
	default:
		c.Result = "completed"
		r.Completed++
	}
	if c.Origin == "wake" && c.Result != "rejected" {
		r.Record("wake", c.Finished.Sub(c.Started))
		switch {
		case c.Failed > 0:
			r.WakeFailed++
		case resumed:
			r.WakeResumed++
		default:
			r.WakeProvisioned++
		}
	}
	copy(r.recent[1:], r.recent[:])
	r.recent[0] = c
	r.count = min(r.count+1, len(r.recent))
}
