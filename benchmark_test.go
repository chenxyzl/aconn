package aconn

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"
)

func benchmarkPayloads(b *testing.B, run func(*testing.B, []byte)) {
	for _, size := range []int{64, 4096} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			payload := bytes.Repeat([]byte{0x42}, size)
			b.ReportAllocs()
			// Count application bytes once per operation, including for a round trip.
			b.SetBytes(int64(size))
			run(b, payload)
		})
	}
}

func BenchmarkCodec(b *testing.B) {
	codec := LengthPrefixed32()
	b.Run("Encode", func(b *testing.B) {
		benchmarkPayloads(b, func(b *testing.B, payload []byte) {
			for b.Loop() {
				if _, err := codec.EncodePacket(payload, DefaultMaxPacketSize); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
	b.Run("Decode", func(b *testing.B) {
		benchmarkPayloads(b, func(b *testing.B, payload []byte) {
			encoded, err := codec.EncodePacket(payload, DefaultMaxPacketSize)
			if err != nil {
				b.Fatal(err)
			}
			var src bytes.Reader
			for b.Loop() {
				src.Reset(encoded)
				if _, err := codec.ReadPacket(&src, DefaultMaxPacketSize); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

// Isolate framing and an uncontended queue handoff from socket I/O.
func BenchmarkSendQueue(b *testing.B) {
	benchmarkPayloads(b, func(b *testing.B, payload []byte) {
		local, peer := net.Pipe()
		defer peer.Close()
		cfg := defaultServerConfig()
		c := newConn(b.Context(), 1, TransportTCP, local, &streamWireAdapter{codec: cfg.codec}, &cfg, nil)
		defer c.Close()
		for b.Loop() {
			if err := c.Send(payload); err != nil {
				b.Fatal(err)
			}
			<-c.sendCh
		}
	})
}

func echoServer(b *testing.B, transport Transport) string {
	b.Helper()
	const local = "127.0.0.1:0"
	opts := map[Transport]ServerOption{
		TransportTCP: WithTCP(local),
		TransportWS:  WithWS(local, "/ws"),
		TransportKCP: WithKCP(local),
	}
	s := NewServer(HandlerFuncs{Packet: func(c Conn, p []byte) error { return c.Send(p) }}, opts[transport])
	if err := s.Start(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			b.Error(err)
		}
	})
	addr := s.Addr(transport).String()
	if transport == TransportWS {
		return "ws://" + addr + "/ws"
	}
	return addr
}

func roundTrip(c *ClientConn, payload []byte) ([]byte, error) {
	deadline := time.Now().Add(5 * time.Second)
	if err := c.WritePacket(payload, deadline); err != nil {
		return nil, err
	}
	return c.ReadPacket(deadline, 0)
}

func echoClient(b *testing.B, transport Transport, addr string, payload []byte) *ClientConn {
	b.Helper()
	c, err := Dial(b.Context(), transport, addr)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = c.Close() })
	reply, err := roundTrip(c, payload)
	if err != nil || !bytes.Equal(reply, payload) {
		b.Fatalf("invalid warmup response: %v", err)
	}
	return c
}

// BenchmarkEcho uses one persistent loopback connection and one in-flight
// packet. The timed region excludes dialing, warmup and shutdown.
func BenchmarkEcho(b *testing.B) {
	for _, transport := range []Transport{TransportTCP, TransportWS, TransportKCP} {
		b.Run(string(transport), func(b *testing.B) {
			benchmarkPayloads(b, func(b *testing.B, payload []byte) {
				addr := echoServer(b, transport)
				c := echoClient(b, transport, addr, payload)
				for b.Loop() {
					reply, err := roundTrip(c, payload)
					if err != nil || len(reply) != len(payload) {
						b.Fatalf("invalid response: %v", err)
					}
				}
			})
		})
	}
}

// BenchmarkParallelEcho measures aggregate throughput with one warmed
// connection per worker. Its ns/op is not individual request latency.
func BenchmarkParallelEcho(b *testing.B) {
	for _, transport := range []Transport{TransportTCP, TransportWS, TransportKCP} {
		b.Run(string(transport), func(b *testing.B) {
			benchmarkPayloads(b, func(b *testing.B, payload []byte) {
				addr := echoServer(b, transport)
				clients := make(chan *ClientConn, runtime.GOMAXPROCS(0))
				for range cap(clients) {
					clients <- echoClient(b, transport, addr, payload)
				}
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					c := <-clients
					for pb.Next() {
						reply, err := roundTrip(c, payload)
						if err != nil || len(reply) != len(payload) {
							b.Errorf("invalid response: %v", err)
							return
						}
					}
				})
			})
		})
	}
}
