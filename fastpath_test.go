package aconn

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/gobwas/ws"
)

func TestWSFinalFrame(t *testing.T) {
	for _, state := range []ws.State{ws.StateClientSide, ws.StateServerSide} {
		frame := func(p string) []byte {
			f := ws.NewBinaryFrame([]byte(p))
			if state.ServerSide() {
				f = ws.MaskFrame(f)
			}
			return ws.MustCompileFrame(f)
		}
		wire := append(frame("abcd"), frame("next")...)
		src := bytes.NewReader(wire)
		first, err := readWSMessage(src, io.Discard, state, 4)
		if err != nil {
			t.Fatal(err)
		}
		next, err := readWSMessage(src, io.Discard, state, 4)
		if err != nil || string(first) != "abcd" || string(next) != "next" {
			t.Fatalf("frames %q %q: %v", first, next, err)
		}
		truncated := frame("abc")
		for _, tc := range []struct {
			wire []byte
			want error
		}{
			{frame(""), ErrEmptyPacket},
			{frame("abcde"), ErrPacketTooLarge},
			{truncated[:len(truncated)-1], io.ErrUnexpectedEOF},
		} {
			if _, err := readWSMessage(bytes.NewReader(tc.wire), io.Discard, state, 4); !errors.Is(err, tc.want) {
				t.Fatalf("state=%v got %v, want %v", state, err, tc.want)
			}
		}
	}
}

type customReadCodec struct{ Codec }

func (customReadCodec) ReadPacket(r io.Reader, limit int) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r, int64(limit)))
}

func TestStreamHeaderReuse(t *testing.T) {
	codec := LengthPrefixed32()
	var header [4]byte
	one, _ := codec.EncodePacket([]byte("first"), 10)
	two, _ := codec.EncodePacket([]byte("second"), 10)
	src := bytes.NewReader(append(one, two...))
	first, err := readStreamPacket(codec, src, 10, &header)
	if err != nil {
		t.Fatal(err)
	}
	second, err := readStreamPacket(codec, src, 10, &header)
	if err != nil || string(first) != "first" || string(second) != "second" {
		t.Fatalf("%q %q: %v", first, second, err)
	}
	src.Reset(one[:3])
	if _, err := readStreamPacket(codec, src, 10, &header); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	src.Reset([]byte("custom"))
	data, err := readStreamPacket(customReadCodec{codec}, src, 3, &header)
	if err != nil || string(data) != "cus" {
		t.Fatalf("custom codec got %q: %v", data, err)
	}
}

type recordingConn struct {
	net.Conn
	out  bytes.Buffer
	fail bool
}

func (c *recordingConn) Write(data []byte) (int, error) {
	if c.fail {
		c.out.WriteByte(data[0])
		return 1, io.ErrClosedPipe
	}
	return c.out.Write(data)
}
func (*recordingConn) Close() error { return nil }

func TestStreamBatchPartialWrite(t *testing.T) {
	raw := &recordingConn{fail: true}
	a := &streamWireAdapter{}
	frames := []outboundFrame{{data: []byte("ab")}, {data: []byte("cd")}, {data: []byte("ef")}}
	if err := a.writeBatch(raw, frames); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if raw.out.String() != "a" {
		t.Fatalf("partial output %q", raw.out.String())
	}
	raw.fail = false
	for _, n := range []int{2, 3} {
		for _, buf := range a.buffers[:cap(a.buffers)] {
			if buf != nil {
				t.Fatal("batch retained payload")
			}
		}
		raw.out.Reset()
		if err := a.writeBatch(raw, frames[:n]); err != nil {
			t.Fatal(err)
		}
		if raw.out.String() != "abcdef"[:2*n] {
			t.Fatalf("retry output %q", raw.out.String())
		}
	}
}

func TestWriterStopsAtClose(t *testing.T) {
	for _, n := range []int{0, 1, maxWriteBatch - 1, maxWriteBatch, maxWriteBatch + 1} {
		raw := new(recordingConn)
		cfg := defaultServerConfig()
		cfg.writeTimeout = 0
		a := &streamWireAdapter{codec: cfg.codec}
		c := newConn(t.Context(), 1, TransportTCP, raw, a, &cfg, nil)
		var want []byte
		for i := range n {
			want = append(want, byte(i))
			c.sendCh <- outboundFrame{data: []byte{byte(i)}}
		}
		c.sendCh <- outboundFrame{kind: closeFrame, data: []byte("end")}
		c.sendCh <- outboundFrame{data: []byte("late")}
		c.writeLoop()
		if !bytes.Equal(raw.out.Bytes(), append(want, "end"...)) {
			t.Fatalf("n=%d output %x", n, raw.out.Bytes())
		}
		if n == 0 && a.buffers != nil {
			t.Fatal("single write allocated batch descriptors")
		}
	}
}
