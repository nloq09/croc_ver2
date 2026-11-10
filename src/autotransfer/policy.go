// Package autotransfer coordinates opt-in, probe-free engine selection. File
// encryption and chunk exchange remain owned by the existing transfer engines.
package autotransfer

const Native = "native"
const Mesh = "mesh"

type Sample struct {
	Arrival     string  `json:"arrival_policy"`
	Mode        string  `json:"mode"`
	Bytes       int64   `json:"bytes"`
	Seconds     float64 `json:"seconds"`
	SenderBytes int64   `json:"sender_payload_bytes"`
	PeerBytes   int64   `json:"peer_payload_bytes"`
}

type Decision struct {
	Mode                 string  `json:"mode"`
	Reason               string  `json:"reason"`
	NativePayloadSeconds float64 `json:"native_payload_lower_bound_seconds,omitempty"`
}

// Select is a cheap heuristic, not a measured fastest-engine prediction. Speed
// learning happens on verified requested chunks inside the chosen mesh session.
func Select(bytes, uploadRate int64, receivers, seeds int) Decision {
	d := Decision{Mode: Native}
	switch {
	case bytes < 0 || bytes > 2<<30 || uploadRate < 0 || receivers < 1 || receivers > 20 || seeds < 0 || seeds > receivers:
		d.Reason = "invalid_selection_inputs"
	case receivers < 3:
		d.Reason = "few_receivers"
	case seeds < 2:
		d.Reason = "insufficient_seed_consent"
	case bytes < 1<<20:
		d.Reason = "small_file"
	default:
		if uploadRate > 0 {
			d.NativePayloadSeconds = float64(bytes) * float64(receivers) / float64(uploadRate)
			if d.NativePayloadSeconds < 2 {
				d.Reason = "small_native_payload_budget"
				return d
			}
		}
		d.Mode, d.Reason = Mesh, "seeded_cohort_no_probe"
	}
	return d
}
