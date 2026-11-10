package autotransfer

import "testing"

func TestAutoProbeFreeSelection(t *testing.T) {
	for _, tc := range []struct {
		name             string
		bytes, rate      int64
		receivers, seeds int
		mode, reason     string
	}{
		{"few", 100 << 20, 0, 2, 2, Native, "few_receivers"},
		{"consent", 100 << 20, 0, 5, 1, Native, "insufficient_seed_consent"},
		{"small", 1<<20 - 1, 1, 5, 5, Native, "small_file"},
		{"empty", 0, 0, 5, 5, Native, "small_file"},
		{"fast_native", 2 << 20, 8 << 20, 4, 4, Native, "small_native_payload_budget"},
		{"slow_sender", 2 << 20, 128 << 10, 4, 4, Mesh, "seeded_cohort_no_probe"},
		{"unlimited_unknown", 2 << 20, 0, 4, 4, Mesh, "seeded_cohort_no_probe"},
		{"minimum_mesh", 1 << 20, 0, 3, 2, Mesh, "seeded_cohort_no_probe"},
		{"two_second_boundary", 1 << 20, 2 << 20, 4, 4, Mesh, "seeded_cohort_no_probe"},
		{"max", 2 << 30, 0, 20, 20, Mesh, "seeded_cohort_no_probe"},
		{"invalid_size", 2<<30 + 1, 0, 4, 4, Native, "invalid_selection_inputs"},
		{"invalid_rate", 1 << 20, -1, 4, 4, Native, "invalid_selection_inputs"},
		{"invalid_count", 1 << 20, 0, 21, 4, Native, "invalid_selection_inputs"},
		{"invalid_seeds", 1 << 20, 0, 4, 5, Native, "invalid_selection_inputs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Select(tc.bytes, tc.rate, tc.receivers, tc.seeds)
			if d.Mode != tc.mode || d.Reason != tc.reason {
				t.Fatal(d)
			}
		})
	}
	if d := Select(2<<20, 128<<10, 4, 4); d.NativePayloadSeconds != 64 {
		t.Fatal("incorrect native payload lower bound", d)
	}
}
