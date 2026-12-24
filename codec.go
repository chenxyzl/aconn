package aconn

import (
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"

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
	return readLengthPrefixed32(r, maxBytes, new([4]byte))
}

// The built-in codec can reuse a connection's private header. Custom codecs
// keep complete control of their framing and payload ownership.
func readStreamPacket(codec Codec, r io.Reader, maxBytes int, hdr *[4]byte) ([]byte, error) {
	if _, ok := codec.(lengthPrefixed32Codec); ok {
		return readLengthPrefixed32(r, maxBytes, hdr)
	}
	return codec.ReadPacket(r, maxBytes)
}

func readLengthPrefixed32(r io.Reader, maxBytes int, hdr *[4]byte) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return nil, ErrEmptyPacket
	}
	if uint64(n) > uint64(maxBytes) {
		return nil, ErrPacketTooLarge
	}
	return readPayload(r, int(n))
}

// Keep the small-message fast path. Larger allocations follow actual progress.
func readPayload(r io.Reader, n int) ([]byte, error) {
	buf := make([]byte, min(n, DefaultMaxPacketSize))
	offset := 0
	for {
		if _, err := io.ReadFull(r, buf[offset:]); err != nil {
			if offset > 0 && err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
		offset = len(buf)
		if len(buf) == n {
			return buf, nil
		}
		next := make([]byte, len(buf)+min(len(buf), n-len(buf)))
		copy(next, buf)
		buf = next
	}
}

func (lengthPrefixed32Codec) EncodePacket(payload []byte, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	if len(payload) == 0 {
		return nil, ErrEmptyPacket
	}
	if len(payload) > maxBytes || uint64(len(payload)) > math.MaxUint32 || len(payload) > math.MaxInt-4 {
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
