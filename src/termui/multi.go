package termui

import (
	"fmt"
	"io"
	"strings"
)

// MultiRow is presentation data only; it contains no invitations or peer identities.
type MultiRow struct {
	Transport             string
	ID, State             string
	Reason                string
	Sent, Verified, Total int64
	Recovered             int64
	Attempt               int
	Speed                 float64
}
type MultiRenderer struct {
	Writer  io.Writer
	TTY     bool
	Width   int
	lines   int
	rows    []MultiRow
	summary string
}

func (r *MultiRenderer) Summary(text string, upload int64) {
	r.summary = text
	if !r.TTY {
		fmt.Fprintln(r.Writer, text)
		return
	}
	r.redraw(upload)
}

// Update is called by one manager event loop, outside all networking/state locks.
func (r *MultiRenderer) Update(row MultiRow, upload int64) {
	index := -1
	for i, v := range r.rows {
		if v.ID == row.ID {
			index = i
			break
		}
	}
	if index < 0 {
		r.rows = append(r.rows, row)
	} else {
		r.rows[index] = row
	}
	// Preserve up to twenty active receivers; keep at most ten rows when fewer
	// are active. Evict terminal history before any live row.
	active := 0
	for _, v := range r.rows {
		if v.State != "completed" && v.State != "failed" && v.State != "disconnected" && v.State != "cancelled" {
			active++
		}
	}
	for len(r.rows) > max(10, active) {
		oldest := -1
		for i, v := range r.rows {
			if v.State == "completed" || v.State == "failed" || v.State == "disconnected" || v.State == "cancelled" {
				oldest = i
				break
			}
		}
		if oldest < 0 {
			break
		}
		copy(r.rows[oldest:], r.rows[oldest+1:])
		r.rows[len(r.rows)-1] = MultiRow{}
		r.rows = r.rows[:len(r.rows)-1]
	}
	if !r.TTY {
		fmt.Fprintf(r.Writer, "%s upload_total=%d\n", multiRowText(row), upload)
		return
	}
	r.redraw(upload)
}

func multiRowText(v MultiRow) string {
	percent := float64(0)
	if v.Total > 0 {
		percent = 100 * float64(v.Sent+v.Recovered) / float64(v.Total)
	}
	if v.State == "completed" {
		percent = 100
	}
	percent = min(percent, 100)
	id := v.ID
	if len(id) > 8 {
		id = id[:8]
	}
	text := fmt.Sprintf("receiver=%s state=%s progress=%.1f%% sent=%d recovered=%d verified=%d total=%d speed=%.0fB/s attempt=%d", id, v.State, percent, v.Sent, v.Recovered, v.Verified, v.Total, v.Speed, v.Attempt)
	if v.Transport != "" {
		text += fmt.Sprintf(" transport=%s", v.Transport)
	}
	if v.State == "failed" && v.Reason != "" {
		text += fmt.Sprintf(" reason=%q", v.Reason)
	}
	return text
}

// Remove forgets a terminal receiver when its manager history TTL expires.
func (r *MultiRenderer) Remove(id string, upload int64) {
	for i, row := range r.rows {
		if row.ID == id {
			copy(r.rows[i:], r.rows[i+1:])
			r.rows[len(r.rows)-1] = MultiRow{}
			r.rows = r.rows[:len(r.rows)-1]
			break
		}
	}
	if r.TTY {
		r.redraw(upload)
	}
}

func (r *MultiRenderer) redraw(upload int64) {
	width := r.Width
	if width <= 0 {
		width = 80
	}
	var out strings.Builder
	if r.lines > 0 {
		fmt.Fprintf(&out, "\x1b[%dA", r.lines)
	}
	for _, v := range r.rows {
		percent := float64(0)
		if v.Total > 0 {
			percent = min(100, 100*float64(v.Sent+v.Recovered)/float64(v.Total))
		}
		if v.State == "completed" {
			percent = 100
		}
		id := v.ID
		if len(id) > 8 {
			id = id[:8]
		}
		row := fmt.Sprintf("%s %-14s %5.1f%% %s/%s verified=%s %s/s", id, v.State, percent, multiByteText(v.Sent), multiByteText(v.Total), multiByteText(v.Verified), multiByteText(int64(v.Speed)))
		if v.Transport != "" {
			row = fmt.Sprintf("%s %s %s %.1f%% %s/%s V=%s %s/s", id, v.State, v.Transport, percent, multiByteText(v.Sent), multiByteText(v.Total), multiByteText(v.Verified), multiByteText(int64(v.Speed)))
		}
		if v.State == "failed" && v.Reason != "" {
			row = fmt.Sprintf("%s failed %.1f%% %s/%s: %s", id, percent, multiByteText(v.Sent), multiByteText(v.Total), v.Reason)
		}
		fmt.Fprintf(&out, "\r\x1b[2K%s\n", truncateDisplayWidth(row, max(1, width-1)))
	}
	footer := fmt.Sprintf("Total upload payload: %d bytes", upload)
	fmt.Fprintf(&out, "\r\x1b[2K%s\n", truncateDisplayWidth(footer, max(1, width-1)))
	newLines := len(r.rows) + 1
	if r.summary != "" {
		fmt.Fprintf(&out, "\r\x1b[2K%s\n", truncateDisplayWidth(r.summary, max(1, width-1)))
		newLines++
	}
	if extra := r.lines - newLines; extra > 0 {
		for range extra {
			out.WriteString("\r\x1b[2K\n")
		}
		fmt.Fprintf(&out, "\x1b[%dA", extra)
	}
	r.lines = newLines
	_, _ = io.WriteString(r.Writer, out.String())
}

func multiByteText(n int64) string {
	for _, unit := range []struct {
		name string
		size int64
	}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}} {
		if n >= unit.size {
			return fmt.Sprintf("%.1f%s", float64(n)/float64(unit.size), unit.name)
		}
	}
	return fmt.Sprintf("%dB", n)
}
