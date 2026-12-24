package aconn

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

type wsWireAdapter struct{}

// wsutil emits each control reply in one Write. Copy it before handing
// it to the single writer, since wsutil reuses its buffer on return.
type wsControlWriter func(outboundFrame) error

func (send wsControlWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	kind := controlFrame
	if ws.OpCode(p[0]&15) == ws.OpClose {
		kind = closeFrame
	}
	if err := send(outboundFrame{data: bytes.Clone(p), kind: kind}); err != nil {
		return 0, err
	}
	return len(p), nil
}

// A Close reply is the last write. Give the writer a bounded interval
// to drain earlier frames and close the socket, even with a full queue.
func queueClose[T any](queue chan<- T, frame T, done <-chan struct{}, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = DefaultWriteTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case queue <- frame:
	case <-done:
		return ErrClosed
	case <-timer.C:
		return context.DeadlineExceeded
	}
	select {
	case <-done:
		return nil
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

func (wsWireAdapter) readPacket(raw net.Conn, ctrl io.Writer, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	return readWSMessage(raw, ctrl, ws.StateServerSide, maxBytes)
}

// Limit decoded message bytes across all fragments. Control frames and
// framing overhead are independent of the application payload budget.
func readWSMessage(src io.Reader, dst io.Writer, state ws.State, maxBytes int) ([]byte, error) {
	control := wsutil.ControlFrameHandler(dst, state)
	rd := wsutil.Reader{Source: src, State: state, OnIntermediate: control}
	for {
		h, err := rd.NextFrame()
		if err != nil {
			return nil, err
		}
		if h.OpCode.IsControl() {
			if err := control(h, &rd); err != nil {
				return nil, err
			}
			continue
		}
		if h.OpCode != ws.OpBinary {
			return nil, ErrUnsupportedMessageType
		}
		if h.Length > int64(maxBytes) {
			return nil, ErrPacketTooLarge
		}
		if h.Fin {
			if h.Length == 0 {
				return nil, ErrEmptyPacket
			}
			data := make([]byte, int(h.Length))
			if _, err := io.ReadFull(&rd, data); err != nil {
				return nil, err
			}
			return data, nil
		}
		data, err := io.ReadAll(io.LimitReader(&rd, int64(maxBytes)+1))
		if len(data) > maxBytes {
			return nil, ErrPacketTooLarge
		}
		if err != nil {
			return nil, err
		}
		if len(data) == 0 {
			return nil, ErrEmptyPacket
		}
		return data, nil
	}
}

func (wsWireAdapter) encodePayload(payload []byte, maxBytes int) (outboundFrame, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	if len(payload) == 0 {
		return outboundFrame{}, ErrEmptyPacket
	}
	if len(payload) > maxBytes {
		return outboundFrame{}, ErrPacketTooLarge
	}
	return outboundFrame{data: bytes.Clone(payload)}, nil
}

func (wsWireAdapter) writeFrame(raw net.Conn, frame outboundFrame) error {
	if frame.kind == dataFrame {
		return wsutil.WriteServerBinary(raw, frame.data)
	}
	_, err := raw.Write(frame.data)
	return err
}

func (a wsWireAdapter) writeBatch(raw net.Conn, batch []outboundFrame) error {
	for _, frame := range batch {
		if err := a.writeFrame(raw, frame); err != nil {
			return err
		}
	}
	return nil
}

func (s *serverRun) bindWS() (net.Listener, *http.Server, error) {
	mux, err := s.wsMux()
	if err != nil {
		return nil, nil, err
	}
	cfg := s.cfg.ws
	ln, err := listenTCP(cfg.addr, cfg.tlsConfig, cfg.files)
	if err != nil {
		return nil, nil, err
	}
	httpSrv := &http.Server{
		Handler:           mux,
		BaseContext:       func(net.Listener) context.Context { return s.ctx },
		ReadHeaderTimeout: s.cfg.ws.readHeaderTimeout,
	}
	return ln, httpSrv, nil
}

// ServeMux reports invalid and conflicting patterns by panicking. Convert
// registration failures into Start errors so all listeners can roll back.
func (s *serverRun) wsMux() (mux *http.ServeMux, err error) {
	defer func() {
		if v := recover(); v != nil {
			mux = nil
			err = fmt.Errorf("aconn: invalid HTTP route: %v", v)
		}
	}()
	mux = http.NewServeMux()
	for pattern, handler := range s.cfg.ws.routes {
		mux.HandleFunc(pattern, handler)
	}
	mux.HandleFunc(s.cfg.ws.path, s.upgradeWS)
	return mux, nil
}

// Only upgrades with read-ahead need a wrapper. Drain the HTTP prefix
// once, then read from the socket without retaining the HTTP buffers.
type prefixedConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixedConn) Read(p []byte) (int, error) {
	if len(c.prefix) == 0 {
		return c.Conn.Read(p)
	}
	n := copy(p, c.prefix)
	c.prefix = c.prefix[n:]
	if len(c.prefix) == 0 {
		c.prefix = nil
	}
	return n, nil
}

func (s *serverRun) upgradeWS(w http.ResponseWriter, r *http.Request) {
	if s.ctx.Err() != nil {
		http.Error(w, "server unavailable", http.StatusServiceUnavailable)
		return
	}
	var userData any
	if s.cfg.ws.upgradeHook != nil {
		ud, code, err := s.cfg.ws.upgradeHook(r)
		if err != nil {
			if code <= 0 {
				code = http.StatusForbidden
			}
			http.Error(w, err.Error(), code)
			return
		}
		userData = ud
	}
	// Register before hijacking, while HTTP Shutdown still tracks this handler.
	s.wg.Add(1)
	rawConn, rw, _, err := ws.UpgradeHTTP(r, w)
	if err != nil {
		// UpgradeHTTP can reject the handshake after taking ownership from net/http.
		if rawConn != nil {
			_ = rawConn.Close()
		}
		s.wg.Done()
		return
	}
	if n := rw.Reader.Buffered(); n > 0 {
		prefix, _ := rw.Reader.Peek(n)
		rawConn = &prefixedConn{Conn: rawConn, prefix: bytes.Clone(prefix)}
	}
	go func() {
		defer s.wg.Done()
		s.serveConn(TransportWS, rawConn, wsWireAdapter{}, userData)
	}()
}
