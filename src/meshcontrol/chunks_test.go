package meshcontrol

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/crypt"
)

func TestChunkCapabilityRotatesKeysAndUsesMonotonicDirectionNonces(t *testing.T) {
	secret := bytes.Repeat([]byte{7}, 32)
	a, b, ea, eb := sessionPair(t, secret, secret, strings.Repeat("1", 64), strings.Repeat("1", 64))
	if ea != nil || eb != nil {
		t.Fatal(ea, eb)
	}
	old := append([]byte(nil), a.tx...)
	a.enableChunkPackets()
	b.enableChunkPackets()
	if bytes.Equal(old, a.tx) || !bytes.Equal(a.tx, b.rx) || bytes.Equal(a.tx, a.rx) {
		t.Fatal("payload/direction key separation")
	}
	var first []byte
	for seq := uint64(1); seq <= 2; seq++ {
		done := make(chan error, 1)
		go func() { done <- a.Send(Control{Kind: "CHUNK"}) }()
		wire, e := b.c.ReceiveWithDeadlineLimit(time.Now().Add(time.Second), MaxChunkPacketBytes+32)
		if e != nil {
			t.Fatal(e)
		}
		if e = <-done; e != nil {
			t.Fatal(e)
		}
		if len(wire) < 12 || binary.BigEndian.Uint64(wire[4:12]) != seq || !bytes.Equal(wire[:4], make([]byte, 4)) {
			t.Fatal("nonce is not the direction sequence")
		}
		if _, e = crypt.Decrypt(wire, b.rx); e != nil {
			t.Fatal("counter AES-GCM failed", e)
		}
		if seq == 1 {
			first = wire
		}
	}
	// Fresh send increments are immutable; a repeated ciphertext nonce cannot be
	// accepted twice by the receiving sequence checker.
	done := make(chan error, 1)
	go func() { done <- a.c.Send(first) }()
	var m Control
	if e := b.Receive(&m, time.Now().Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	<-done
	go func() { done <- a.c.Send(first) }()
	if b.Receive(&m, time.Now().Add(time.Second)) == nil {
		t.Fatal("counter nonce replay accepted")
	}
	<-done
}
