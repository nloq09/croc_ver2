// Package autotransfer coordinates opt-in preflight selection. File encryption,
// native transfers and mesh chunk exchange remain owned by their existing engines.
package autotransfer

import "math"

const Native = "native"
const Mesh = "mesh"

// ProbeSizes treats CLI sizes as ceilings. A known sender ceiling caps the
// large native trial at roughly8 payload-seconds for the entire cohort.
// Zero sizes mean even the minimum two-size trial is too expensive.
func ProbeSizes(small, large int64, receivers int, uploadRate int64) (int64, int64) {
	if receivers < 1 || receivers > 20 || small < 64<<10 || small > 1<<20 || large < 2*small || large > 8<<20 || uploadRate < 0 {
		return 0, 0
	}
	if uploadRate > 0 && uploadRate < 1<<40 {
		large = min(large, (uploadRate*8/int64(receivers))/(32<<10)*(32<<10))
		if large < 128<<10 {
			return 0, 0
		}
		small = min(small, max(64<<10, (large/4)/(32<<10)*(32<<10)))
	}
	return small, large
}

type Sample struct {
	Arrival     string  `json:"arrival_policy"`
	Mode        string  `json:"mode"`
	Bytes       int64   `json:"bytes"`
	Seconds     float64 `json:"seconds"`
	SenderBytes int64   `json:"sender_payload_bytes"`
	PeerBytes   int64   `json:"peer_payload_bytes"`
}
type Decision struct {
	Mode          string  `json:"mode"`
	Reason        string  `json:"reason"`
	NativeSeconds float64 `json:"estimated_native_seconds,omitempty"`
	MeshSeconds   float64 `json:"estimated_mesh_seconds,omitempty"`
}

// Preliminary avoids expensive mesh trials when consent/cohort/workload cannot
// amortize them. These are conservative policy bounds, not universal speed claims.
func Preliminary(bytes int64, receivers, seeds int, large int64) string {
	if receivers < 3 {
		return "few_receivers"
	}
	if seeds < 2 {
		return "insufficient_seed_consent"
	}
	if bytes < 8*large {
		return "probe_overhead_dominates"
	}
	return ""
}

func valid(s Sample) bool {
	return s.Bytes > 0 && s.Seconds > 0 && !math.IsNaN(s.Seconds) && !math.IsInf(s.Seconds, 0) && s.SenderBytes >= 0 && s.PeerBytes >= 0
}

// Select extrapolates startup + incremental cost from two actual cohort trials
// per engine. Require both measured peer offload and a25% estimated time margin.
// Short/noisy/flat measurements fail conservatively to native.
func Select(bytes, uploadRate int64, receivers int, samples []Sample) Decision {
	d := Decision{Mode: Native, Reason: "inconclusive_probe"}
	if bytes < 0 || uploadRate < 0 || receivers < 1 || receivers > 20 || len(samples) != 4 {
		return d
	}
	var n, m []Sample
	for _, s := range samples {
		if !valid(s) {
			return d
		}
		switch s.Mode {
		case Native:
			n = append(n, s)
		case Mesh:
			m = append(m, s)
		default:
			return d
		}
	}
	if len(n) != 2 || len(m) != 2 || n[0].Bytes >= n[1].Bytes || n[0].Bytes != m[0].Bytes || n[1].Bytes != m[1].Bytes {
		return d
	}
	if m[1].PeerBytes <= 0 || float64(m[1].SenderBytes) >= .9*float64(n[1].SenderBytes) {
		d.Reason = "no_useful_peer_offload"
		return d
	}
	predict := func(a, b Sample, native bool) float64 {
		slope := (b.Seconds - a.Seconds) / float64(b.Bytes-a.Bytes)
		if slope <= 0 {
			return math.Inf(1)
		}
		if uploadRate > 0 {
			copies := float64(b.SenderBytes) / float64(b.Bytes)
			if native {
				copies = float64(receivers)
			}
			slope = math.Max(slope, copies/float64(uploadRate))
		}
		startup := math.Max(0, a.Seconds-slope*float64(a.Bytes))
		return startup + slope*float64(bytes)
	}
	native, mesh := predict(n[0], n[1], true), predict(m[0], m[1], false)
	if math.IsInf(native, 0) || math.IsInf(mesh, 0) {
		return d
	}
	d.NativeSeconds, d.MeshSeconds = native, mesh
	d.Reason = "native_estimated_faster_or_margin_small"
	if mesh <= .75*native {
		d.Mode = Mesh
		d.Reason = "measured_offload_and_time_margin"
	}
	return d
}
