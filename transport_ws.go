package aconn

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

type wsWireAdapter struct {
	batchWriter
	reader wsutil.Reader
	client bool
	prefix []byte
}

func (a *wsWireAdapter) bindControl(send func(outboundFrame) error) {
	a.init(ws.StateServerSide, send)
}

func (a *wsWireAdapter) init(state ws.State, send wsControlWriter) {
	a.client = state.ClientSide()
	a.reader = wsutil.Reader{State: state, OnIntermediate: wsutil.ControlFrameHandler(send, state)}
}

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

func (a *wsWireAdapter) readPacket(src io.Reader, maxBytes int) ([]byte, error) {
	if a.reader.Source == nil {
		if len(a.prefix) > 0 {
			src = io.MultiReader(bytes.NewReader(a.prefix), src)
			a.prefix = nil
		}
		a.reader.Source = src
	}
	return readMessage(&a.reader, maxBytes)
}

// Limit the complete binary message, excluding frame headers and control traffic.
func readMessage(rd *wsutil.Reader, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	for {
		h, err := rd.NextFrame()
		if err != nil {
			return nil, err
		}
		if h.OpCode.IsControl() {
			if err := rd.OnIntermediate(h, rd); err != nil {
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
			return readPayload(rd, int(h.Length))
		}
		data, err := io.ReadAll(io.LimitReader(rd, int64(min(maxBytes, math.MaxInt-1))+1))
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

func (a *wsWireAdapter) encodePayload(payload []byte, maxBytes int) (outboundFrame, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	if len(payload) == 0 {
		return outboundFrame{}, ErrEmptyPacket
	}
	if len(payload) > maxBytes {
		return outboundFrame{}, ErrPacketTooLarge
	}
	// Reserve space for the header and mask in the owned payload allocation.
	n := len(payload)
	header := ws.HeaderSize(ws.Header{Length: int64(n), Masked: a.client})
	if header < 0 || n > math.MaxInt-header {
		return outboundFrame{}, ErrPacketTooLarge
	}
	data := make([]byte, header+n)
	data[0] = 0x80 | byte(ws.OpBinary)
	switch {
	case n < 126:
		data[1] = byte(n)
	case n <= math.MaxUint16:
		data[1] = 126
		binary.BigEndian.PutUint16(data[2:], uint16(n))
	default:
		data[1] = 127
		binary.BigEndian.PutUint64(data[2:], uint64(n))
	}
	copy(data[header:], payload)
	if a.client {
		data[1] |= 0x80
		var mask [4]byte
		rand.Read(mask[:])
		copy(data[header-4:], mask[:])
		ws.Cipher(data[header:], mask, 0)
	}
	return outboundFrame{data: data}, nil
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
		Handler:             mux,
		BaseContext:         func(net.Listener) context.Context { return s.ctx },
		ReadHeaderTimeout:   cfg.readHeaderTimeout,
		IdleTimeout:         cfg.idleTimeout,
		MaxHeaderValueCount: cfg.maxHeaderValues,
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

func (s *serverRun) upgradeWS(w http.ResponseWriter, r *http.Request) {
	if !s.admit(TransportWS) {
		http.Error(w, "server unavailable", http.StatusServiceUnavailable)
		return
	}
	handedOff := false
	defer func() {
		if !handedOff {
			s.release()
		}
	}()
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
	defer s.wg.Done()
	rawConn, rw, _, err := ws.UpgradeHTTP(r, w)
	if err != nil {
		// UpgradeHTTP can reject the handshake after taking ownership from net/http.
		if rawConn != nil {
			_ = rawConn.Close()
		}
		s.report(TransportWS, err)
		return
	}
	adapter := &wsWireAdapter{}
	if n := rw.Reader.Buffered(); n > 0 {
		prefix, _ := rw.Reader.Peek(n)
		adapter.prefix = bytes.Clone(prefix)
	}
	handedOff = true
	s.wg.Go(func() {
		defer s.release()
		s.serveConn(TransportWS, rawConn, adapter, userData)
	})
}
