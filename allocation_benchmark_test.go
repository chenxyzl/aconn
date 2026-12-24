package aconn

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

// Only the operations exercised below are implemented. No socket I/O.
type benchConn struct {
	net.Conn
	src bytes.Reader
}

func (c *benchConn) Read(p []byte) (int, error) { return c.src.Read(p) }
func (*benchConn) Write(p []byte) (int, error)  { return len(p), nil }
func (*benchConn) Close() error                 { return nil }

func BenchmarkStreamRead(b *testing.B) {
	benchmarkPayloads(b, func(b *testing.B, payload []byte) {
		a := &streamWireAdapter{codec: LengthPrefixed32()}
		encoded, err := a.codec.EncodePacket(payload, DefaultMaxPacketSize)
		if err != nil {
			b.Fatal(err)
		}
		raw := new(benchConn)
		for b.Loop() {
			raw.src.Reset(encoded)
			if _, err := a.readPacket(raw, DefaultMaxPacketSize); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkWSRead(b *testing.B) {
	benchmarkPayloads(b, func(b *testing.B, payload []byte) {
		wire := ws.MustCompileFrame(ws.MaskFrame(ws.NewBinaryFrame(payload)))
		var src bytes.Reader
		rd := wsutil.Reader{Source: &src, State: ws.StateServerSide, OnIntermediate: wsutil.ControlFrameHandler(io.Discard, ws.StateServerSide)}
		for b.Loop() {
			src.Reset(wire)
			if _, err := readMessage(&rd, DefaultMaxPacketSize); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkStreamBatch(b *testing.B) {
	for _, n := range []int{2, 16, maxWriteBatch} {
		b.Run(fmt.Sprintf("%dFrames", n), func(b *testing.B) {
			a := &streamWireAdapter{codec: LengthPrefixed32()}
			frames := make([]outboundFrame, n)
			for i := range frames {
				frames[i].data = make([]byte, 64)
			}
			raw := new(benchConn)
			b.ReportAllocs()
			for b.Loop() {
				if err := a.writeBatch(raw, frames); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Run a writer to completion with an empty or prefilled queue. Includes
// connection setup and teardown, excluding real sockets and goroutine stacks.
func BenchmarkWriterLifecycle(b *testing.B) {
	for _, n := range []int{0, 1, 16} {
		b.Run(fmt.Sprintf("%dFrames", n), func(b *testing.B) {
			cfg := defaultServerConfig()
			cfg.writeTimeout = 0
			raw := new(benchConn)
			payload := make([]byte, 64)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				c := newConn(ctx, 1, TransportTCP, raw, &streamWireAdapter{codec: cfg.codec}, &cfg, nil)
				if n == 0 {
					_ = c.Close()
				}
				for i := range n {
					f := outboundFrame{data: payload}
					if i == n-1 {
						f.kind = closeFrame
					}
					c.sendCh <- f
				}
				c.writeLoop()
			}
		})
	}
}
