// Package meshexchange exchanges verified chunks over explicitly negotiated
// phase02 sender/peer sessions. It does not implement a new cipher or relay.
package meshexchange

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"github.com/schollz/croc/v11/src/mesh"
)

const Version = 1
const LegacyMaxChunks = 1024
const MaxChunks = mesh.MaxChunks // bounded2GiB; only negotiated m4 accepts >32MiB
const MaxFrameBytes = 48 * 1024

var ErrProtocol = errors.New("invalid mesh chunk message")
var ErrStore = errors.New("mesh verified storage rejected")
var ErrExhausted = errors.New("mesh chunk retry budget exhausted")

type Frame struct {
	Kind    string       `json:"kind"`
	Version int          `json:"version"`
	Swarm   mesh.SwarmID `json:"swarm_id"`
	Digest  string       `json:"manifest_digest"`
	File    mesh.FileID  `json:"file_id,omitempty"`
	Index   int          `json:"index,omitempty"`
	Offset  int64        `json:"offset,omitempty"`
	Size    int          `json:"size,omitempty"`
	Request uint64       `json:"request_id,omitempty"`
	Bitmap  []byte       `json:"bitmap,omitempty"`
	Data    []byte       `json:"data,omitempty"`
}

func strictDecode(b []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(value) != nil || d.Decode(new(any)) != io.EOF {
		return ErrProtocol
	}
	return nil
}
func bounds(f mesh.File, index int) (int64, int, error) {
	if index < 0 || index >= f.ChunkCount {
		return 0, 0, ErrProtocol
	}
	offset := int64(index) * mesh.ChunkSize
	return offset, int(min(int64(mesh.ChunkSize), f.Size-offset)), nil
}
func decodeFrame(raw []byte, manifest mesh.Manifest) (Frame, error) {
	var m Frame
	if len(manifest.Files) != 1 || manifest.Files[0].ChunkCount < 0 || manifest.Files[0].ChunkCount > MaxChunks {
		return m, ErrProtocol
	}
	if len(raw) > MaxFrameBytes || strictDecode(raw, &m) != nil || m.Version != Version || m.Swarm != manifest.Swarm || m.Digest != manifest.Digest {
		return m, ErrProtocol
	}
	f := manifest.Files[0]
	if m.Kind == "PING" {
		if m.File != "" || m.Request != 0 || m.Index != 0 || m.Offset != 0 || m.Size != 0 || len(m.Data) != 0 || len(m.Bitmap) != 0 {
			return m, ErrProtocol
		}
		return m, nil
	}
	if m.File != f.ID {
		return m, ErrProtocol
	}
	if m.Kind == "BITFIELD" {
		if m.Request != 0 || m.Index != 0 || m.Offset != 0 || m.Size != 0 || len(m.Data) != 0 || len(m.Bitmap) != (f.ChunkCount+7)/8 {
			return m, ErrProtocol
		}
		if f.ChunkCount%8 != 0 && len(m.Bitmap) > 0 && m.Bitmap[len(m.Bitmap)-1]>>uint(f.ChunkCount%8) != 0 {
			return m, ErrProtocol
		}
		return m, nil
	}
	offset, size, e := bounds(f, m.Index)
	if e != nil || m.Offset != offset || m.Size != size || len(m.Bitmap) != 0 {
		return m, ErrProtocol
	}
	if m.Kind == "HAVE" {
		if m.Request != 0 || len(m.Data) != 0 {
			return m, ErrProtocol
		}
		return m, nil
	}
	if m.Request == 0 {
		return m, ErrProtocol
	}
	switch m.Kind {
	case "REQUEST", "CANCEL", "NOT_FOUND", "ACK", "REJECT":
		if len(m.Data) != 0 {
			return m, ErrProtocol
		}
	case "DATA":
		if len(m.Data) != size {
			return m, ErrProtocol
		}
	default:
		return m, ErrProtocol
	}
	return m, nil
}
func encodeFrame(m Frame) (json.RawMessage, error) {
	b, e := json.Marshal(m)
	if e != nil || len(b) > MaxFrameBytes {
		return nil, ErrProtocol
	}
	return b, nil
}
