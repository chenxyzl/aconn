package aconn

import (
	"crypto/sha256"
	"encoding/binary"
	"io"

	kcp "github.com/xtaci/kcp-go/v5"
)

// Codec frames binary application payloads over stream-oriented transports (TCP, TLS, KCP).
// WebSocket transports use native binary message frames and do not require a stream codec.
type Codec interface {
	ReadPacket(r io.Reader, maxBytes int) ([]byte, error)
	EncodePacket(payload []byte, maxBytes int) ([]byte, error)
}

type lengthPrefixed32Codec struct{}

// LengthPrefixed32 returns the default stream Codec using a 4-byte big-endian uint32 length prefix.
func LengthPrefixed32() Codec {
	return lengthPrefixed32Codec{}
}

func (lengthPrefixed32Codec) ReadPacket(r io.Reader, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, ErrEmptyPacket
	}
	if int(n) > maxBytes {
		return nil, ErrPacketTooLarge
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (lengthPrefixed32Codec) EncodePacket(payload []byte, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	if len(payload) == 0 {
		return nil, ErrEmptyPacket
	}
	if len(payload) > maxBytes {
		return nil, ErrPacketTooLarge
	}
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return frame, nil
}

// ConfigureKCP applies low-latency real-time defaults to a KCP UDP session.
func ConfigureKCP(sess *kcp.UDPSession) {
	sess.SetStreamMode(true)
	sess.SetWriteDelay(false)
	// Turbo mode: nodelay=1, interval=10ms, fast-resend=2, no congestion control=1
	sess.SetNoDelay(1, 10, 2, 1)
	sess.SetWindowSize(128, 128)
	sess.SetMtu(1200)
	sess.SetACKNoDelay(true)
}

// NewKCPBlockCrypt derives a 32-byte AES-256 block cipher when secret is non-empty.
// Returns (nil, nil) when secret is empty.
func NewKCPBlockCrypt(secret string) (kcp.BlockCrypt, error) {
	if secret == "" {
		return nil, nil
	}
	sum := sha256.Sum256([]byte(secret))
	return kcp.NewAESBlockCrypt(sum[:])
}
