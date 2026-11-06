package message

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	"github.com/schollz/croc/v11/src/compress"
)

func TestMeshControlEnforcesJSONLimitBeforeBase64Decode(t *testing.T) {
	m := Message{Type: TypeMeshManifest, Bytes: bytes.Repeat([]byte{0}, 9<<20)}
	if _, err := Encode(nil, m); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatal("oversized outgoing mesh control accepted", err)
	}
	plain, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(nil, compress.Compress(plain)); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatal("oversized compressed incoming mesh control accepted", err)
	}
}
