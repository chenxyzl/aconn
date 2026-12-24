package aconn

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestDialWSBoundsHandshake(t *testing.T) {
	for _, scheme := range []string{"ws", "wss"} {
		t.Run(scheme, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			_, err = DialWS(ctx, scheme+"://"+ln.Addr().String()+"/ws", WithDialTimeout(60*time.Millisecond))
			if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				t.Fatalf("got %v, parent: %v", err, ctx.Err())
			}
		})
	}
}

type retryListener struct {
	net.Listener
	attempts atomic.Int32
	terminal error
}

func (l *retryListener) Accept() (net.Conn, error) {
	l.attempts.Add(1)
	if l.terminal != nil {
		return nil, l.terminal
	}
	return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.ErrDeadlineExceeded}
}

func TestAcceptBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		l := new(retryListener)
		var reports atomic.Int32
		r := serverRun{ctx: ctx, cfg: &serverConfig{onError: func(tr Transport, err error) { reports.Add(1) }}}
		done := make(chan struct{})
		go func() { defer close(done); r.acceptTCP(l) }()
		synctest.Wait()
		for i, d := range []time.Duration{4, 1, 9, 1} {
			synctest.Sleep(d * time.Millisecond)
			if want := []int32{1, 2, 2, 3}[i]; l.attempts.Load() != want || reports.Load() != want {
				t.Fatalf("step %d: calls %d reports %d", i, l.attempts.Load(), reports.Load())
			}
		}
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("cancellation did not interrupt backoff")
		}
	})
}

func TestAcceptPermanentError(t *testing.T) {
	l := &retryListener{terminal: io.ErrClosedPipe}
	var reported error
	r := serverRun{ctx: t.Context(), cfg: &serverConfig{onError: func(_ Transport, err error) { reported = err }}}
	r.acceptTCP(l)
	if reported != l.terminal || l.attempts.Load() != 1 {
		t.Fatalf("reports %v calls %d", reported, l.attempts.Load())
	}
}

type partialWriteConn struct {
	net.Conn
	calls            int
	entered, release chan struct{}
}

func (c *partialWriteConn) Write(p []byte) (int, error) {
	c.calls++
	if c.calls == 1 {
		close(c.entered)
		<-c.release
		return 1, os.ErrDeadlineExceeded
	}
	return len(p), nil
}

func TestClientWriteFailureStopsQueue(t *testing.T) {
	for _, tr := range []Transport{TransportWS, TransportTCP, TransportKCP} {
		t.Run(string(tr), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := net.Pipe()
				defer b.Close()
				raw := &partialWriteConn{Conn: a, entered: make(chan struct{}), release: make(chan struct{})}
				c := WrapClientConn(raw, tr, WithDialSendQueueSize(1))
				defer c.Close()
				first, second := make(chan error, 1), make(chan error, 1)
				write := func(ch chan error) { ch <- c.WritePacket([]byte("abc"), time.Time{}) }
				go write(first)
				<-raw.entered
				go write(second)
				synctest.Wait()
				if err := c.WritePacket([]byte("third"), time.Time{}); !errors.Is(err, ErrSendQueueFull) {
					t.Fatal(err)
				}
				close(raw.release)
				if err := <-first; !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("original error: %v", err)
				}
				if err := <-second; !errors.Is(err, ErrClosed) {
					t.Fatalf("queued: %v", err)
				}
				if raw.calls != 1 {
					t.Fatal(raw.calls)
				}
			})
		})
	}
}

func TestListenerFailureIsolated(t *testing.T) {
	failures := make(chan Transport, 2)
	s := NewServer(nil, WithTCP("127.0.0.1:0"), WithKCP("127.0.0.1:0"), WithErrorHandler(func(tr Transport, _ error) { failures <- tr }))
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	l := s.run.Load().listeners.Load()
	_ = l.kcp.Close()
	select {
	case tr := <-failures:
		if tr != TransportKCP || s.Addr(TransportKCP) != nil || s.Addr(TransportTCP) == nil {
			t.Fatal(tr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no KCP failure report")
	}
}

func TestHandshakeLimitAndRecovery(t *testing.T) {
	serverTLS, _ := selfSignedTLSConfig(t)
	failures := make(chan error, 4)
	s := NewServer(nil, WithTCP("127.0.0.1:0", WithTCPTLS(serverTLS), WithTCPHandshakeTimeout(150*time.Millisecond)),
		WithWS("127.0.0.1:0", "", WithWSIdleTimeout(15*time.Second), WithWSMaxHeaderValues(32)),
		WithReadTimeout(0), WithMaxConnections(1), WithErrorHandler(func(_ Transport, err error) { failures <- err }))
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	r := s.run.Load()
	h := r.listeners.Load().http
	if h.IdleTimeout != 15*time.Second || h.MaxHeaderValueCount != 32 {
		t.Fatal("HTTP options missing")
	}
	raw, err := net.Dial("tcp", s.Addr(TransportTCP).String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	waitSlots := func(want int64) {
		deadline := time.Now().Add(2 * time.Second)
		for r.slots.Load() != want {
			if time.Now().After(deadline) {
				t.Fatalf("slots=%d want=%d", r.slots.Load(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitSlots(1)
	url := "ws://" + s.Addr(TransportWS).String() + "/ws"
	if c, err := DialWS(t.Context(), url); err == nil {
		c.Close()
		t.Fatal("limit ignored")
	}
	for _, want := range []error{ErrConnectionLimit, context.DeadlineExceeded} {
		select {
		case err := <-failures:
			if !errors.Is(err, want) {
				t.Fatalf("got %v want %v", err, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("missing error")
		}
	}
	waitSlots(0)
	c, err := DialWS(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	waitSlots(0)
}

func TestHTTPHeaderLimit(t *testing.T) {
	s := NewServer(nil, WithWS("127.0.0.1:0", "/ws", WithWSMaxHeaderValues(2), WithWSRoute("/ok", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })))
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	for _, n := range []int{0, 4} {
		c, err := net.DialTimeout("tcp", s.Addr(TransportWS).String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_ = c.SetDeadline(time.Now().Add(time.Second))
		_, err = io.WriteString(c, "GET /ok HTTP/1.1\r\nHost: localhost\r\n"+strings.Repeat("X-Test: ok\r\n", n)+"\r\n")
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		_ = c.Close()
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if n == 0 && resp.StatusCode != 204 || n > 0 && resp.StatusCode != 431 {
			t.Fatalf("headers %d got %d", n, resp.StatusCode)
		}
	}
}

func TestWSUpgradeHookNotReported(t *testing.T) {
	var reported atomic.Int32
	s := NewServer(nil,
		WithWS("127.0.0.1:0", "/ws", WithWSUpgradeHook(func(*http.Request) (any, int, error) {
			return nil, http.StatusUnauthorized, errors.New("denied")
		})),
		WithErrorHandler(func(Transport, error) { reported.Add(1) }),
	)
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	if _, err := DialWS(t.Context(), "ws://"+s.Addr(TransportWS).String()+"/ws"); err == nil {
		t.Fatal("expected rejected upgrade")
	}
	if reported.Load() != 0 {
		t.Fatalf("upgradeHook error reported %d times", reported.Load())
	}
}

func TestWSListenerFailureClosesSocket(t *testing.T) {
	var reported atomic.Int32
	s := NewServer(nil,
		WithWS("127.0.0.1:0", "/ws"),
		WithErrorHandler(func(tr Transport, _ error) {
			if tr == TransportWS {
				reported.Add(1)
			}
		}),
	)
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	r := s.run.Load()
	wsLn := r.listeners.Load().ws
	// Exercise duplicate notification without relying on when Serve returns.
	r.listenerFailed(TransportWS, io.ErrClosedPipe)
	r.listenerFailed(TransportWS, net.ErrClosed)
	if s.Addr(TransportWS) != nil {
		t.Fatal("WS listener still published")
	}
	if reported.Load() != 1 {
		t.Fatalf("reported %d times", reported.Load())
	}
	result := make(chan error, 1)
	go func() {
		conn, err := wsLn.Accept()
		if conn != nil {
			_ = conn.Close()
		}
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("expected closed WS listener, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Accept still blocked after listener failure")
	}
}
