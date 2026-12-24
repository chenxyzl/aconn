package aconn

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

func TestWSBufferedWelcome(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			return
		}
		defer raw.Close()
		var response bytes.Buffer
		_, err = ws.Upgrade(struct {
			io.Reader
			io.Writer
		}{raw, &response})
		if err != nil {
			t.Error(err)
			return
		}
		// Make the response and welcome frame a single write.
		ws.MustWriteFrame(&response, ws.NewBinaryFrame([]byte("welcome")))
		_, _ = raw.Write(response.Bytes())
	}()
	c, err := DialWS(t.Context(), "ws://"+ln.Addr().String()+"/")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	data, err := c.ReadPacket(time.Now().Add(time.Second), 0)
	if err != nil || string(data) != "welcome" {
		t.Fatalf("%q %v", data, err)
	}
}

func TestWSFragmentBudget(t *testing.T) {
	for _, state := range []ws.State{ws.StateServerSide, ws.StateClientSide} {
		var wire, replies bytes.Buffer
		write := func(f ws.Frame) {
			if state.ServerSide() {
				f = ws.MaskFrame(f)
			}
			ws.MustWriteFrame(&wire, f)
		}
		write(ws.NewFrame(ws.OpBinary, false, []byte("a")))
		write(ws.NewPingFrame(bytes.Repeat([]byte("p"), 100)))
		write(ws.NewFrame(ws.OpContinuation, true, []byte("b")))
		data, err := readWSMessage(&wire, &replies, state, 2)
		if err != nil || string(data) != "ab" {
			t.Fatalf("%q %v", data, err)
		}
		if f := ws.MustReadFrame(&replies); f.Header.OpCode != ws.OpPong {
			t.Fatal(f)
		}
		write(ws.NewFrame(ws.OpBinary, false, []byte("a")))
		write(ws.NewFrame(ws.OpContinuation, true, []byte("bc")))
		if _, err := readWSMessage(&wire, &replies, state, 2); !errors.Is(err, ErrPacketTooLarge) {
			t.Fatal(err)
		}
	}
}

func TestWSCloseReply(t *testing.T) {
	for _, server := range []bool{true, false} {
		local, peer := net.Pipe()
		defer peer.Close()
		_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
		done := make(chan struct{})
		go func() {
			defer close(done)
			if server {
				cfg := defaultServerConfig()
				c := newConn(t.Context(), 1, TransportWS, local, &wsWireAdapter{}, &cfg, nil)
				c.run(HandlerFuncs{})
			} else {
				c := WrapClientConn(local, TransportWS)
				defer c.Close()
				_, _ = c.ReadPacket(time.Now().Add(time.Second), 0)
			}
		}()
		f := ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNormalClosure, "bye"))
		if server {
			f = ws.MaskFrame(f)
		}
		if err := ws.WriteFrame(peer, f); err != nil {
			t.Fatal(err)
		}
		reply, err := ws.ReadFrame(peer)
		if err != nil || reply.Header.OpCode != ws.OpClose || reply.Header.Masked == server {
			t.Fatalf("server=%v reply=%v err=%v", server, reply, err)
		}
		<-done
	}
}

func TestClientClearsDeadline(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := WrapClientConn(a, TransportTCP)
	defer c.Close()
	past := time.Now().Add(-time.Second)
	_ = a.SetDeadline(past)
	_ = b.SetDeadline(time.Now().Add(time.Second))
	go func() { _, _ = io.Copy(b, b) }()
	if err := c.WritePacket([]byte("ok"), time.Time{}); err != nil {
		t.Fatal(err)
	}
	if p, err := c.ReadPacket(time.Time{}, 0); err != nil || string(p) != "ok" {
		t.Fatalf("%q %v", p, err)
	}
}

func TestDialCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := DialKCP(ctx, "127.0.0.1:1234"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	_, err = DialTCP(ctx, ln.Addr().String(), WithDialTLS(&tls.Config{}), WithDialTimeout(50*time.Millisecond))
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("handshake %v, parent %v", err, ctx.Err())
	}
}

func TestStartShutdownRace(t *testing.T) {
	for range 30 {
		s := NewServer(nil, WithTCP("127.0.0.1:0"), WithWS("127.0.0.1:0", ""))
		started := make(chan struct{})
		var startErr error
		go func() { startErr = s.Start(t.Context()); close(started) }()
		for s.run.Load() == nil {
			select {
			case <-started:
				if startErr != nil {
					t.Fatal(startErr)
				}
			default:
				runtime.Gosched()
			}
		}
		_ = s.Addr(TransportTCP)
		if err := s.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-started
		if startErr != nil {
			t.Fatal(startErr)
		}
		if s.Addr(TransportTCP) != nil {
			t.Fatal("still running")
		}
	}
}

func TestShutdownWaitsAfterTimeout(t *testing.T) {
	opened, release := make(chan struct{}), make(chan struct{})
	s := NewServer(HandlerFuncs{Open: func(c Conn) error { close(opened); <-release; return nil }}, WithTCP("127.0.0.1:0"))
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	c, err := DialTCP(t.Context(), s.Addr(TransportTCP).String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	<-opened
	for range 2 {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		err = s.Shutdown(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	close(release)
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestIncompleteTLSFiles(t *testing.T) {
	for _, opt := range []ServerOption{
		WithTCP("127.0.0.1:0", WithTCPTLSFiles("", "")),
		WithTCP("127.0.0.1:0", WithTCPTLSFiles("cert", "")),
		WithWS("127.0.0.1:0", "", WithWSTLSFiles("", "key")),
	} {
		s := NewServer(nil, opt)
		if err := s.Start(t.Context()); err == nil {
			_ = s.Shutdown(t.Context())
			t.Fatal("unexpected plaintext listener")
		}
	}
}

func TestWSRouteConflict(t *testing.T) {
	s := NewServer(nil, WithWS("127.0.0.1:0", "/ws", WithWSRoute("/ws", func(http.ResponseWriter, *http.Request) {})))
	for range 2 {
		if err := s.Start(t.Context()); err == nil || errors.Is(err, ErrAlreadyStarted) {
			t.Fatalf("route rollback: %v", err)
		}
	}
}

func TestTLSHandshakeBeforeOpen(t *testing.T) {
	cfg, _ := selfSignedTLSConfig(t)
	opened := make(chan struct{}, 1)
	s := NewServer(HandlerFuncs{Open: func(Conn) error { opened <- struct{}{}; return nil }}, WithTCP("127.0.0.1:0", WithTCPTLS(cfg)))
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	raw, err := net.Dial("tcp", s.Addr(TransportTCP).String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(time.Second))
	if _, err := raw.Write([]byte("plain text")); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := raw.Read(b[:]); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected connection rejection: %v", err)
	}
	select {
	case <-opened:
		t.Fatal("OnOpen called before handshake")
	default:
	}
}

func TestParentCancellationStopsServer(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := NewServer(nil, WithTCP("127.0.0.1:0"))
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-s.run.Load().done:
	case <-time.After(2 * time.Second):
		t.Fatal("server still running")
	}
	if s.Addr(TransportTCP) != nil {
		t.Fatal("listener still published")
	}
}

type observedBatch struct {
	streamWireAdapter
	frames []outboundFrame
}

func (a *observedBatch) writeBatch(_ net.Conn, batch []outboundFrame) error {
	a.frames = batch
	return nil
}

func TestWriteLoopReleasesBatch(t *testing.T) {
	local, peer := net.Pipe()
	defer peer.Close()
	cfg := defaultServerConfig()
	adapter := &observedBatch{}
	c := newConn(t.Context(), 1, TransportWS, local, adapter, &cfg, nil)
	defer c.Close()
	c.sendCh <- outboundFrame{data: []byte("payload")}
	c.sendCh <- outboundFrame{data: []byte("close"), kind: closeFrame}
	c.writeLoop()
	if len(adapter.frames) != 2 {
		t.Fatalf("batch length %d", len(adapter.frames))
	}
	for _, frame := range adapter.frames {
		if frame.data != nil {
			t.Fatal("batch retained payload")
		}
	}
}

func TestStartRollbackAndRetry(t *testing.T) {
	// Occupy the second listener so that the first bind must be rolled back.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	srv := NewServer(nil, WithWS("127.0.0.1:0", ""), WithTCP(occupied.Addr().String()))
	if err := srv.Start(t.Context()); err == nil {
		t.Fatal("expected TCP bind failure")
	}
	if srv.Addr(TransportWS) != nil {
		t.Fatal("partially published WS listener")
	}
	if err := occupied.Close(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(t.Context()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	defer srv.Shutdown(t.Context())
	if srv.Addr(TransportWS) == nil || srv.Addr(TransportTCP) == nil {
		t.Fatal("missing listener after retry")
	}
	if err := srv.Start(t.Context()); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("duplicate start: %v", err)
	}
}

func TestConcurrentShutdown(t *testing.T) {
	srv := NewServer(nil, WithTCP("127.0.0.1:0"))
	if err := srv.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	results := make(chan error, 16)
	for range cap(results) {
		go func() { results <- srv.Shutdown(ctx) }()
	}
	for range cap(results) {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if srv.Addr(TransportTCP) != nil {
		t.Fatal("still running")
	}
}

func readWSMessage(src io.Reader, dst io.Writer, state ws.State, maxBytes int) ([]byte, error) {
	rd := wsutil.Reader{Source: src, State: state, OnIntermediate: wsutil.ControlFrameHandler(dst, state)}
	return readMessage(&rd, maxBytes)
}
