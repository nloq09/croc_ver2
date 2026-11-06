package termui

import (
	"fmt"
	"io"
	"regexp"
	"strings"
	"testing"
)

func TestMultiRendererTTYAndPlain(t *testing.T) {
	for _, tty := range []bool{false, true} {
		var output strings.Builder
		r := MultiRenderer{Writer: &output, TTY: tty}
		r.Update(MultiRow{ID: "abc12345long-id", State: "transferring", Sent: 25, Total: 100, Speed: 50}, 30)
		r.Update(MultiRow{ID: "other-id", State: "cancelled", Sent: 10, Total: 100}, 40)
		r.Update(MultiRow{ID: "abc12345long-id", State: "completed", Sent: 100, Verified: 100, Total: 100}, 115)
		text := output.String()
		if !strings.Contains(text, "25.0%") || !strings.Contains(text, "verified=100") || !strings.Contains(text, "50B/s") || strings.Contains(text, "long-id") {
			t.Fatalf("renderer: %q", text)
		}
		if strings.Contains(text, "\x1b[") != tty {
			t.Fatal("TTY fallback")
		}
		if len(r.rows) != 2 {
			t.Fatal("receiver rows overwritten")
		}
		r.Remove("abc12345long-id", 115)
		if len(r.rows) != 1 || r.rows[0].ID != "other-id" {
			t.Fatal("expired row retained")
		}
	}
}

func TestMultiRendererPreservesTwentyActiveRows(t *testing.T) {
	r := MultiRenderer{Writer: io.Discard}
	for i := range 20 {
		r.Update(MultiRow{ID: fmt.Sprint(i), State: "transferring"}, 0)
	}
	for i := range 30 {
		r.Update(MultiRow{ID: fmt.Sprint("old-", i), State: "failed"}, 0)
	}
	if len(r.rows) != 20 {
		t.Fatal("active rows lost or history unbounded")
	}
	for _, row := range r.rows {
		if row.State != "transferring" {
			t.Fatal("terminal history displaced an active receiver")
		}
	}
}

func TestMultiRendererBoundsHistoryAndTerminalWidth(t *testing.T) {
	r := MultiRenderer{Writer: io.Discard}
	r.Update(MultiRow{ID: "active", State: "transferring"}, 0)
	for i := 0; i < 30; i++ {
		r.Update(MultiRow{ID: fmt.Sprint(i), State: "completed"}, int64(i))
	}
	found := false
	for _, row := range r.rows {
		if row.ID == "active" {
			found = true
		}
	}
	if !found || len(r.rows) > 10 {
		t.Fatal("active row lost or history unbounded")
	}
	var output strings.Builder
	r = MultiRenderer{Writer: &output, TTY: true, Width: 32}
	r.Update(MultiRow{ID: "active", State: "transferring", Sent: 100000000, Total: 200000000, Speed: 1000000}, 100000000)
	controls := regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)
	for _, line := range strings.Split(controls.ReplaceAllString(output.String(), ""), "\n") {
		if len(strings.TrimSpace(line)) > 31 {
			t.Fatalf("terminal row wraps: %q", line)
		}
	}
}
