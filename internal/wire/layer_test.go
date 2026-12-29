package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestReadStartupAndSSLRequest(t *testing.T) {
	sslPkt := make([]byte, 8)
	binary.BigEndian.PutUint32(sslPkt[0:4], 8)
	binary.BigEndian.PutUint32(sslPkt[4:8], sslRequestVer)

	got, err := ReadStartup(bytes.NewReader(sslPkt))
	if err != nil {
		t.Fatalf("ReadStartup failed: %v", err)
	}
	if !IsSSLRequest(got) {
		t.Fatalf("expected IsSSLRequest to be true")
	}

	var bad [4]byte
	binary.BigEndian.PutUint32(bad[:], 4)
	if _, err := ReadStartup(bytes.NewReader(bad[:])); !errors.Is(err, ErrInvalidLength) {
		t.Fatalf("expected ErrInvalidLength, got %v", err)
	}
}

func TestFrameRoundTrip(t *testing.T) {
	cases := []Frame{
		{Type: 'S', Payload: nil},
		{Type: 'Q', Payload: []byte("SELECT 1;\x00")},
	}

	for _, want := range cases {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, want); err != nil {
			t.Fatalf("WriteFrame(%q) failed: %v", want.Type, err)
		}

		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("ReadFrame(%q) failed: %v", want.Type, err)
		}

		if got.Type != want.Type || !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("mismatch: got %+v, want %+v", got, want)
		}
	}
}

func TestReadFrameInvalidLength(t *testing.T) {
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], 3) // < 4 must be rejected

	if _, err := ReadFrame(bytes.NewReader(hdr[:])); !errors.Is(err, ErrInvalidLength) {
		t.Fatalf("expected ErrInvalidLength, got %v", err)
	}
}

