package aconn

import (
	"bytes"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"
)

// Each operation sends and receives 16 packets on one persistent connection.
func BenchmarkPipeline(b *testing.B) {
	for _, tr := range []Transport{TransportTCP, TransportWS, TransportKCP} {
		b.Run(string(tr), func(b *testing.B) {
			const depth = 16
			p := bytes.Repeat([]byte{42}, 64)
			c := echoClient(b, tr, echoServer(b, tr), p)
			b.SetBytes(depth * 64)
			b.ReportAllocs()
			for b.Loop() {
				d := time.Now().Add(5 * time.Second)
				for range depth {
					if err := c.WritePacket(p, d); err != nil {
						b.Fatal(err)
					}
				}
				for range depth {
					got, err := c.ReadPacket(d, 0)
					if err != nil || !bytes.Equal(got, p) {
						b.Fatalf("reply: %v", err)
					}
				}
			}
		})
	}
}

// Include Conn setup and cancellation, excluding sockets, stacks and runtime I/O.
func BenchmarkIdleConn(b *testing.B) {
	for _, n := range []int{16, 256} {
		b.Run(fmt.Sprintf("queue%d", n), func(b *testing.B) {
			cfg := defaultServerConfig()
			cfg.sendQueueSize = n
			ctx := b.Context()
			raw := new(benchConn)
			b.ReportAllocs()
			for b.Loop() {
				c := newConn(ctx, 1, TransportTCP, raw, &streamWireAdapter{codec: cfg.codec}, &cfg, nil)
				_ = c.Close()
			}
		})
	}
}

// Measure live heap with both loopback endpoints in this process. Use
// -benchtime=1x and compare repeated samples, not the ns/op column.
func BenchmarkIdleTCPHeap(b *testing.B) {
	const count = 128
	for _, queue := range []int{16, 256} {
		b.Run(fmt.Sprintf("queue%d", queue), func(b *testing.B) {
			s := NewServer(nil, WithTCP("127.0.0.1:0"), WithSendQueueSize(queue), WithReadTimeout(0))
			if err := s.Start(b.Context()); err != nil {
				b.Fatal(err)
			}
			defer s.Shutdown(b.Context())
			addr := s.Addr(TransportTCP).String()
			var total int64
			for i := 0; i < b.N; i++ {
				peers := make([]net.Conn, 0, count)
				var before, after runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&before)
				for range count {
					peer, err := net.Dial("tcp", addr)
					if err != nil {
						b.Fatal(err)
					}
					peers = append(peers, peer)
				}
				waitCount(b, s, count)
				runtime.GC()
				runtime.ReadMemStats(&after)
				total += int64(after.HeapAlloc) - int64(before.HeapAlloc)
				for _, peer := range peers {
					_ = peer.Close()
				}
				waitCount(b, s, 0)
			}
			b.ReportMetric(float64(total)/float64(count*b.N), "heap-B/conn")
		})
	}
}

func waitCount(b *testing.B, s *Server, want int64) {
	deadline := time.Now().Add(3 * time.Second)
	for s.Stats().TCP != want {
		if time.Now().After(deadline) {
			b.Fatalf("want %d connections, got %d", want, s.Stats().TCP)
		}
		time.Sleep(time.Millisecond)
	}
}
