package aconn

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/gobwas/ws"
)

func TestWSPreencodedBoundaries(t *testing.T) {
	for _, client := range []bool{false, true} {
		a := &wsWireAdapter{client: client}
		for _, n := range []int{1, 125, 126, 127, 65535, 65536, 131073} {
			original := bytes.Repeat([]byte{77}, n)
			input := bytes.Clone(original)
			frame, err := a.encodePayload(input, n)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(input, original) {
				t.Fatal("input changed")
			}
			clear(input)
			src := bytes.NewReader(frame.data)
			parsed, err := ws.ReadFrame(src)
			if err != nil || src.Len() != 0 || !parsed.Header.Fin || parsed.Header.Masked != client || parsed.Header.OpCode != ws.OpBinary {
				t.Fatalf("n=%d header=%v err=%v", n, parsed.Header, err)
			}
			if client {
				parsed = ws.UnmaskFrame(parsed)
			}
			if !bytes.Equal(parsed.Payload, original) {
				t.Fatalf("n=%d payload mismatch", n)
			}
		}
	}
}

func TestReusedReaderControlAndFragments(t *testing.T) {
	var src bytes.Buffer
	var replies []outboundFrame
	a := new(wsWireAdapter)
	a.init(ws.StateServerSide, func(f outboundFrame) error { replies = append(replies, f); return nil })
	for _, f := range []ws.Frame{
		ws.NewBinaryFrame([]byte("first")),
		ws.NewFrame(ws.OpBinary, false, []byte("sec")),
		ws.NewPingFrame([]byte("ping")),
		ws.NewFrame(ws.OpContinuation, true, []byte("ond")),
		ws.NewBinaryFrame([]byte("last")),
	} {
		ws.MustWriteFrame(&src, ws.MaskFrame(f))
	}
	for _, want := range []string{"first", "second", "last"} {
		data, err := a.readPacket(&src, 6)
		if err != nil || string(data) != want {
			t.Fatalf("got %q %v", data, err)
		}
	}
	ws.MustWriteFrame(&src, ws.MaskFrame(ws.NewBinaryFrame([]byte("default-limit"))))
	if data, err := a.readPacket(&src, 0); err != nil || string(data) != "default-limit" {
		t.Fatalf("default limit got %q %v", data, err)
	}
	if len(replies) != 1 || replies[0].kind != controlFrame {
		t.Fatal(replies)
	}
	pong := ws.MustReadFrame(bytes.NewReader(replies[0].data))
	if pong.Header.OpCode != ws.OpPong || string(pong.Payload) != "ping" {
		t.Fatal(pong)
	}
}

func TestWSDefaultPacketLimit(t *testing.T) {
	for _, limit := range []int{0, -1} {
		for _, size := range []int{DefaultMaxPacketSize, DefaultMaxPacketSize + 1} {
			payload := bytes.Repeat([]byte{0x42}, size)
			wire := ws.MustCompileFrame(ws.MaskFrame(ws.NewBinaryFrame(payload)))
			a := new(wsWireAdapter)
			a.init(ws.StateServerSide, nil)
			got, err := a.readPacket(bytes.NewReader(wire), limit)
			if size > DefaultMaxPacketSize {
				if !errors.Is(err, ErrPacketTooLarge) {
					t.Fatalf("limit=%d size=%d: expected ErrPacketTooLarge, got %v", limit, size, err)
				}
			} else if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("limit=%d size=%d: got %d bytes, err=%v", limit, size, len(got), err)
			}
		}
	}
}

type sizeProbe struct{ requested int }

func (p *sizeProbe) Read(b []byte) (int, error) { p.requested = len(b); return 0, io.EOF }

func TestProgressiveRead(t *testing.T) {
	probe := new(sizeProbe)
	if _, err := readPayload(probe, 16<<20); !errors.Is(err, io.EOF) || probe.requested != DefaultMaxPacketSize {
		t.Fatalf("%d %v", probe.requested, err)
	}
	for _, n := range []int{65536, 65537, 200000} {
		data := bytes.Repeat([]byte{123}, n)
		got, err := readPayload(bytes.NewReader(data), n)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatal(n, err)
		}
		if _, err := readPayload(bytes.NewReader(data[:65536]), n+1); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
	}
}

type chunkRecorder struct {
	bytes.Buffer
	lengths []int
}

func (w *chunkRecorder) Write(p []byte) (int, error) {
	w.lengths = append(w.lengths, len(p))
	return w.Buffer.Write(p)
}

func TestTLSBatchBoundaries(t *testing.T) {
	var w batchWriter
	var dst chunkRecorder
	var frames []outboundFrame
	var expected []byte
	for i, n := range []int{8192, 8192, 1, 16385, 1, 2} {
		p := bytes.Repeat([]byte{byte(i)}, n)
		expected = append(expected, p...)
		frames = append(frames, outboundFrame{data: p})
	}
	if err := w.writeTLS(&dst, frames); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(expected, dst.Bytes()) || len(dst.lengths) != 4 || cap(w.scratch) > 16384 {
		t.Fatalf("writes %v scratch %d", dst.lengths, cap(w.scratch))
	}
}

func TestBatchTransportOrdering(t *testing.T) {
	srvTLS, cliTLS := selfSignedTLSConfig(t)
	const local = "127.0.0.1:0"
	s := NewServer(HandlerFuncs{Packet: func(c Conn, p []byte) error {
		for i := range 64 {
			if err := c.Send([]byte{byte(i)}); err != nil {
				return err
			}
		}
		return nil
	}}, WithTCP(local, WithTCPTLS(srvTLS)), WithWS(local, "", WithWSTLS(srvTLS)), WithKCP(local))
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	for _, tr := range []Transport{TransportTCP, TransportWS, TransportKCP} {
		t.Run(string(tr), func(t *testing.T) {
			addr := s.Addr(tr).String()
			if tr == TransportWS {
				addr = "wss://" + addr + "/ws"
			}
			c, err := Dial(t.Context(), tr, addr, WithDialTLS(cliTLS))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			d := time.Now().Add(3 * time.Second)
			if err := c.WritePacket([]byte("go"), d); err != nil {
				t.Fatal(err)
			}
			for i := range 64 {
				p, err := c.ReadPacket(d, 0)
				if err != nil || !bytes.Equal(p, []byte{byte(i)}) {
					t.Fatalf("frame %d got %x %v", i, p, err)
				}
			}
		})
	}
}

type shortWriter struct{ net.Conn }

func (shortWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }
func TestShortWrite(t *testing.T) {
	if err := writeBytes(shortWriter{}, []byte("abc")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
}
