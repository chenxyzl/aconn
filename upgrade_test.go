package aconn

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gobwas/ws"
)

// Control exactly which bytes net/http has read ahead, independent of TCP segmentation.
type upgradeWriter struct {
	*httptest.ResponseRecorder
	conn   net.Conn
	prefix []byte
}

func (w *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	r := bufio.NewReader(bytes.NewReader(w.prefix))
	if _, err := r.Peek(len(w.prefix)); err != nil {
		return nil, nil, err
	}
	return w.conn, bufio.NewReadWriter(r, bufio.NewWriter(w.Body)), nil
}

func TestRejectedUpgradeClosesConn(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	cfg := defaultServerConfig()
	r := serverRun{ctx: t.Context(), cfg: &cfg}
	w := &upgradeWriter{ResponseRecorder: httptest.NewRecorder(), conn: local}
	r.upgradeWS(w, httptest.NewRequest(http.MethodGet, "/ws", nil))
	if !bytes.HasPrefix(w.Body.Bytes(), []byte("HTTP/1.1 400")) {
		t.Fatalf("response: %s", w.Body)
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after rejection, got %v", err)
	}
}

func TestUpgradeReadAhead(t *testing.T) {
	frame := func(s string) []byte { return ws.MustCompileFrame(ws.MaskFrame(ws.NewBinaryFrame([]byte(s)))) }
	first := frame("first")
	wire := append(first, frame("next")...)
	for _, split := range []int{0, 1, len(first) - 1, len(first), len(first) + 2, len(wire)} {
		func() {
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			cfg := defaultServerConfig()
			cfg.readTimeout = time.Second
			var got []string
			r := serverRun{ctx: t.Context(), cfg: &cfg, handler: HandlerFuncs{Packet: func(_ Conn, p []byte) error {
				got = append(got, string(p))
				if len(got) == 2 {
					return io.EOF
				}
				return nil
			}}}
			req := httptest.NewRequest(http.MethodGet, "/ws", nil)
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Sec-WebSocket-Version", "13")
			req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			w := &upgradeWriter{ResponseRecorder: httptest.NewRecorder(), conn: local, prefix: wire[:split]}
			r.upgradeWS(w, req)
			if !bytes.HasPrefix(w.Body.Bytes(), []byte("HTTP/1.1 101")) {
				t.Fatalf("response: %s", w.Body)
			}
			if split < len(wire) {
				_ = peer.SetWriteDeadline(time.Now().Add(time.Second))
				if _, err := peer.Write(wire[split:]); err != nil {
					t.Fatalf("split %d: %v", split, err)
				}
			}
			r.wg.Wait()
			if len(got) != 2 || got[0] != "first" || got[1] != "next" {
				t.Fatalf("split %d: got %q", split, got)
			}
		}()
	}
}

func TestWSTextMessageError(t *testing.T) {
	for _, state := range []ws.State{ws.StateClientSide, ws.StateServerSide} {
		for _, payload := range []string{"", "hello"} {
			f := ws.NewTextFrame([]byte(payload))
			if state.ServerSide() {
				f = ws.MaskFrame(f)
			}
			_, err := readWSMessage(bytes.NewReader(ws.MustCompileFrame(f)), io.Discard, state, 64)
			if !errors.Is(err, ErrUnsupportedMessageType) {
				t.Fatalf("state %v, text %q: %v", state, payload, err)
			}
		}
	}
}
