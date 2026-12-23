package aconn

import (
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

type wsWireAdapter struct{}

func (wsWireAdapter) readPacket(raw net.Conn, ctrl *controlQueueWriter, deadline time.Time, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPacketSize
	}
	if !deadline.IsZero() {
		if err := raw.SetReadDeadline(deadline); err != nil {
			return nil, err
		}
	}
	rw := struct {
		io.Reader
		io.Writer
	}{
		Reader: io.LimitReader(raw, int64(maxBytes)+64),
		Writer: ctrl,
	}
	data, op, err := wsutil.ReadClientData(rw)
	if err != nil {
		return nil, err
	}
	if op != ws.OpBinary || len(data) == 0 {
		return nil, ErrEmptyPacket
	}
	if len(data) > maxBytes {
		return nil, ErrPacketTooLarge
	}
	return data, nil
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
	cp := make([]byte, len(payload))
	copy(cp, payload)
	return outboundFrame{data: cp, raw: false}, nil
}

func (wsWireAdapter) writeBatch(raw net.Conn, batch []outboundFrame, deadline time.Time) error {
	if !deadline.IsZero() {
		if err := raw.SetWriteDeadline(deadline); err != nil {
			return err
		}
	}
	for _, item := range batch {
		if item.raw {
			if _, err := raw.Write(item.data); err != nil {
				return err
			}
			continue
		}
		if err := wsutil.WriteServerBinary(raw, item.data); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) bindWS() (net.Listener, *http.Server, error) {
	rawLn, err := net.Listen("tcp", s.cfg.ws.addr)
	if err != nil {
		return nil, nil, err
	}
	tlsCfg, err := resolveTLSConfig(s.cfg.ws.tlsConfig, s.cfg.ws.tlsCertFile, s.cfg.ws.tlsKeyFile)
	if err != nil {
		_ = rawLn.Close()
		return nil, nil, err
	}
	ln := rawLn
	if tlsCfg != nil {
		ln = tls.NewListener(rawLn, tlsCfg)
	}
	mux := http.NewServeMux()
	mux.HandleFunc(s.cfg.ws.path, func(w http.ResponseWriter, r *http.Request) {
		if s.state.Load() != stateRunning {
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
		rawConn, _, _, err := ws.UpgradeHTTP(r, w)
		if err != nil {
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serveConn(TransportWS, rawConn, wsWireAdapter{}, userData)
		}()
	})
	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: s.cfg.ws.readHeaderTimeout,
	}
	return ln, httpSrv, nil
}
