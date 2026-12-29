package wire

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
)

const (
	maxStartupLen  = 10 * 1024        // 10 KB cap on pre-auth startup packets
	maxFrameLen    = 16 * 1024 * 1024 // 16 MB cap on tagged frames
	maxPooledWrite = 64 * 1024        // 64 KB cap for pooled write scratch buffers
	sslRequestVer  = 80877103         // Postgres SSLRequest protocol code
)

var ErrInvalidLength = errors.New("wire: invalid frame length")

// writeBufPool reuses scratch buffers for WriteFrame to avoid per-row heap allocations.
var writeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 4096)
		return &b
	},
}

type Frame struct {
	Type    byte
	Payload []byte
}

// ReadStartup reads an untagged StartupMessage or SSLRequest packet,
// returning the full raw packet (including its 4-byte length prefix).
func ReadStartup(r io.Reader) ([]byte, error) {
	var lengthBuf [4]byte
	if _, err := io.ReadFull(r, lengthBuf[:]); err != nil {
		return nil, err
	}

	L := binary.BigEndian.Uint32(lengthBuf[:])
	if L < 8 || L > maxStartupLen {
		return nil, ErrInvalidLength
	}

	pkt := make([]byte, L)
	copy(pkt[:4], lengthBuf[:])
	if _, err := io.ReadFull(r, pkt[4:]); err != nil {
		return nil, err
	}

	return pkt, nil
}

// IsSSLRequest reports whether a raw startup packet is an SSLRequest.
func IsSSLRequest(pkt []byte) bool {
	return len(pkt) == 8 && binary.BigEndian.Uint32(pkt[4:8]) == sslRequestVer
}

// ReadFrame reads a tagged Postgres message: [1B Type][4B Length L][L-4B Payload].
func ReadFrame(r io.Reader) (Frame, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}

	L := binary.BigEndian.Uint32(hdr[1:5])
	if L < 4 || L > maxFrameLen {
		return Frame{}, ErrInvalidLength
	}

	var payload []byte
	if L > 4 {
		payload = make([]byte, L-4)
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, err
		}
	}

	return Frame{Type: hdr[0], Payload: payload}, nil
}

// WriteFrame serializes a Frame into a single write syscall using a pooled buffer.
func WriteFrame(w io.Writer, f Frame) error {
	needed := 5 + len(f.Payload)
	var buf []byte
	var pooled *[]byte

	if needed <= maxPooledWrite {
		pooled = writeBufPool.Get().(*[]byte)
		if cap(*pooled) < needed {
			*pooled = make([]byte, needed)
		}
		buf = (*pooled)[:needed]
	} else {
		buf = make([]byte, needed)
	}

	buf[0] = f.Type
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(f.Payload)+4))
	copy(buf[5:], f.Payload)

	_, err := w.Write(buf)
	if pooled != nil {
		*pooled = (*pooled)[:cap(*pooled)]
		writeBufPool.Put(pooled)
	}
	return err
}

// WriteErrorAndReady sends a Postgres ErrorResponse ('E') followed by ReadyForQuery ('Z')
// directly from the proxy (e.g., on pool exhaustion or routing rejection).
func WriteErrorAndReady(w io.Writer, severity, code, message string, txStatus byte) error {
	// Fields: 'S' severity \0, 'C' sqlstate \0, 'M' message \0, \0 terminator
	payload := make([]byte, 0, 16+len(severity)+len(code)+len(message))
	payload = append(payload, 'S')
	payload = append(payload, severity...)
	payload = append(payload, 0)
	payload = append(payload, 'C')
	payload = append(payload, code...)
	payload = append(payload, 0)
	payload = append(payload, 'M')
	payload = append(payload, message...)
	payload = append(payload, 0, 0)

	if err := WriteFrame(w, Frame{Type: 'E', Payload: payload}); err != nil {
		return err
	}
	return WriteFrame(w, Frame{Type: 'Z', Payload: []byte{txStatus}})
}
