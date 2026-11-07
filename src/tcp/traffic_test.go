package tcp

import (
	"bytes"
	"io"
	"net"
	"testing"
)

func TestRelayTrafficCountersIncludeActualBytesAndCloseOnce(t *testing.T) {
	a, b := net.Pipe()
	counter := &TrafficCounters{}
	c := counter.wrap(a)
	done := make(chan error, 1)
	go func() {
		_, err := c.Write([]byte("abc"))
		if err == nil {
			buf := make([]byte, 2)
			_, err = io.ReadFull(c, buf)
		}
		done <- err
	}()
	got := make([]byte, 3)
	if _, err := io.ReadFull(b, got); err != nil || !bytes.Equal(got, []byte("abc")) {
		t.Fatal(err)
	}
	b.Write([]byte("ok"))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.Close()
	c.Close()
	b.Close()
	s := counter.Snapshot()
	if s.Incoming != 2 || s.Outgoing != 3 || s.Active != 0 || s.Peak != 1 {
		t.Fatal(s)
	}
}
