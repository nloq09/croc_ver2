package autotransfer

import (
	"math"
	"testing"
)

func probeSamples() []Sample {
	const mb = 1024 * 1024
	return []Sample{{Mode: Native, Bytes: mb, Seconds: 1.5, SenderBytes: 5 * mb}, {Mode: Native, Bytes: 4 * mb, Seconds: 5.25, SenderBytes: 20 * mb}, {Mode: Mesh, Bytes: mb, Seconds: 1, SenderBytes: mb, PeerBytes: 4 * mb}, {Mode: Mesh, Bytes: 4 * mb, Seconds: 2.2, SenderBytes: 4 * mb, PeerBytes: 16 * mb}}
}
func TestAutoPolicyRequiresUsefulOffloadAndTimeMargin(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		change     func([]Sample)
	}{
		{"bottleneck", Mesh, func([]Sample) {}},
		{"weak_peers", Native, func(s []Sample) { s[3].Seconds = 8 }},
		{"no_upload_offload", Native, func(s []Sample) { s[3].SenderBytes = s[1].SenderBytes }},
		{"no_peer_data", Native, func(s []Sample) { s[3].PeerBytes = 0 }},
		{"insufficient_margin", Native, func(s []Sample) { s[3].Seconds = 4.3 }},
		{"flat_timing", Native, func(s []Sample) { s[1].Seconds = s[0].Seconds }},
		{"nan", Native, func(s []Sample) { s[3].Seconds = math.NaN() }},
		{"infinite", Native, func(s []Sample) { s[3].Seconds = math.Inf(1) }},
		{"mismatched_workload", Native, func(s []Sample) { s[3].Bytes++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := probeSamples()
			tc.change(s)
			d := Select(100<<20, 4<<20, 5, s)
			if d.Mode != tc.want {
				t.Fatal(d)
			}
		})
	}
	if d := Select(100<<20, 1<<20, 5, probeSamples()); d.NativeSeconds < 500 {
		t.Fatal("ignored configured sender payload ceiling", d)
	}
}
func TestAutoPolicyAvoidsUnamortizedProbesAndRequiresConsent(t *testing.T) {
	for _, tc := range []struct {
		bytes            int64
		receivers, seeds int
		reason           string
	}{{100 << 20, 2, 2, "few_receivers"}, {100 << 20, 5, 0, "insufficient_seed_consent"}, {1 << 20, 5, 5, "probe_overhead_dominates"}, {100 << 20, 5, 2, ""}} {
		if got := Preliminary(tc.bytes, tc.receivers, tc.seeds, 4<<20); got != tc.reason {
			t.Fatal(tc, got)
		}
	}
}
func TestAutoProbeBudgetScalesWithSenderCeilingAndCohort(t *testing.T) {
	small, large := ProbeSizes(256<<10, 4<<20, 4, 128<<10)
	if small != 64<<10 || large != 256<<10 {
		t.Fatal(small, large)
	}
	if a, b := ProbeSizes(256<<10, 4<<20, 20, 128<<10); a != 0 || b != 0 {
		t.Fatal("minimum probe exceeds budget", a, b)
	}
	if a, b := ProbeSizes(256<<10, 4<<20, 20, 0); a != 256<<10 || b != 4<<20 {
		t.Fatal("unlimited changed explicit ceilings", a, b)
	}
}
