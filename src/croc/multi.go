package croc

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/tcp"
)

// GenerateMultiCode returns a versioned, high-entropy invitation. It must only
// be displayed to the user, never logged or sent verbatim to the relay.
func GenerateMultiCode() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "m1-" + hex.EncodeToString(b[:]), nil
}

func IsMultiCode(code string) bool { return strings.HasPrefix(code, "m1-") }

func multiID(code string) (string, error) {
	if !IsMultiCode(code) {
		return "", errors.New("multi mode requires an m1 invitation; omit --code to generate one")
	}
	b, err := hex.DecodeString(strings.TrimPrefix(code, "m1-"))
	if err != nil || len(b) != 32 {
		return "", errors.New("invalid multi-v1 invitation")
	}
	h := sha256.Sum256([]byte("croc-multi-parent-v1/" + code))
	return hex.EncodeToString(h[:]), nil
}

func multiChildCode(code, nonce string) string {
	m := hmac.New(sha256.New, []byte(code))
	m.Write([]byte("croc-multi-child-v1/" + nonce))
	return "mc1-" + nonce + "-" + hex.EncodeToString(m.Sum(nil))
}

func multiOptions(o Options) (Options, error) {
	if o.PublicRelay || o.RelayAddress == "" || o.OnlyLocal || o.IP != "" {
		return o, errors.New("multi-v1 requires an explicit self-hosted --relay (no --local or --ip)")
	}
	if o.Debug || o.Quiet {
		return o, errors.New("multi-v1 does not support --debug or --quiet in this MVP")
	}
	if o.Transport == TransportDERP || o.SendingText || o.ShowQrCode {
		return o, errors.New("multi-v1 supports regular files over relay; no text, qrcode, or derp")
	}
	o.DisableLocal = true
	o.RelayAddress6 = ""
	o.DisableClipboard = true
	o.multiChild = true
	if o.IsSender {
		o.Transport = TransportRelay
	}
	return o, nil
}

// SendMulti owns at most max independent Clients, each with its own PAKE,
// mutable manifest, open file handles, counters, and cancellation context.
// Policy: max is a lifetime allocation budget (failed joins consume a slot).
// Finish after all allocated transfers settle, cancellation, or the 30m TTL.
func SendMulti(ctx context.Context, o Options, max int, files, folders []FileInfo, total int, ready func(string)) error {
	if max < 2 || max > 5 {
		return errors.New("--max-receivers must be between 2 and 5")
	}
	o.IsSender = true
	o, err := multiOptions(o)
	if err != nil {
		return err
	}
	id, err := multiID(o.SharedSecret)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, tcp.MultiTTL)
	defer cancel()
	parent, err := tcp.CreateMulti(ctx, o.RelayAddress, o.RelayPassword, id, max)
	if err != nil {
		return err
	}
	defer parent.Close()
	// Zip/stdin sources belong to the parent, and must outlive every child.
	defer func() {
		for _, file := range files {
			if file.TempFile {
				_ = os.Remove(file.Name)
			}
		}
	}()
	if ready != nil {
		ready(o.SharedSecret)
	}
	results := make(chan error, max)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for range max {
		nonce, err := parent.Next()
		if err != nil {
			return fmt.Errorf("multi parent ended: %w", err)
		}
		child := o
		child.SharedSecret = multiChildCode(o.SharedSecret, nonce)
		child.IsSender = true
		// Child transfer timeouts also bound abandoned or failed-PAKE allocations.
		wg.Add(1)
		go func() {
			defer wg.Done()
			childCtx, stop := context.WithTimeout(ctx, 10*time.Minute)
			defer stop()
			client, e := NewCtx(childCtx, child)
			if e == nil {
				e = client.Send(cloneMultiManifest(files), cloneMultiManifest(folders), total)
			}
			results <- e
		}()
	}
	var failed int
	for range max {
		if <-results != nil {
			failed++
		}
	}
	if failed > 0 {
		return fmt.Errorf("multi transfer: %d of %d receivers failed", failed, max)
	}
	return nil
}

func cloneMultiManifest(files []FileInfo) []FileInfo {
	copyFiles := append([]FileInfo(nil), files...)
	for i := range copyFiles {
		copyFiles[i].Hash = append([]byte(nil), copyFiles[i].Hash...)
	}
	return copyFiles
}

func ReceiveMulti(ctx context.Context, o Options) error {
	o.IsSender = false
	o, err := multiOptions(o)
	if err != nil {
		return err
	}
	id, err := multiID(o.SharedSecret)
	if err != nil {
		return err
	}
	nonce, err := tcp.JoinMulti(ctx, o.RelayAddress, o.RelayPassword, id)
	if err != nil {
		return err
	}
	o.SharedSecret = multiChildCode(o.SharedSecret, nonce)
	o.IsSender = false
	o.Transport = TransportAuto
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	client, err := NewCtx(ctx, o)
	if err != nil {
		return err
	}
	return client.Receive()
}
