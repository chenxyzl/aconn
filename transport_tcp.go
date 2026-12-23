package aconn

import (
	"crypto/tls"
	"net"
	"time"
)

type streamWireAdapter struct {
	codec Codec
}

func (a streamWireAdapter) readPacket(raw net.Conn, _ *controlQueueWriter, deadline time.Time, maxBytes int) ([]byte, error) {
	if !deadline.IsZero() {
		if err := raw.SetReadDeadline(deadline); err != nil {
			return nil, err
		}
	}
	return a.codec.ReadPacket(raw, maxBytes)
}

func (a streamWireAdapter) encodePayload(payload []byte, maxBytes int) (outboundFrame, error) {
	frame, err := a.codec.EncodePacket(payload, maxBytes)
	if err != nil {
		return outboundFrame{}, err
	}
	return outboundFrame{data: frame}, nil
}

func (streamWireAdapter) writeBatch(raw net.Conn, batch []outboundFrame, deadline time.Time) error {
	if !deadline.IsZero() {
		if err := raw.SetWriteDeadline(deadline); err != nil {
			return err
		}
	}
	if len(batch) == 1 {
		_, err := raw.Write(batch[0].data)
		return err
	}
	bufs := make(net.Buffers, len(batch))
	for i := range batch {
		bufs[i] = batch[i].data
	}
	_, err := bufs.WriteTo(raw)
	return err
}

func (s *Server) bindTCP() (net.Listener, error) {
	rawLn, err := net.Listen("tcp", s.cfg.tcp.addr)
	if err != nil {
		return nil, err
	}
	tlsCfg, err := resolveTLSConfig(s.cfg.tcp.tlsConfig, s.cfg.tcp.tlsCertFile, s.cfg.tcp.tlsKeyFile)
	if err != nil {
		_ = rawLn.Close()
		return nil, err
	}
	if tlsCfg != nil {
		return tls.NewListener(rawLn, tlsCfg), nil
	}
	return rawLn, nil
}

func (s *Server) acceptTCP(ln net.Listener) {
	defer s.wg.Done()
	adapter := streamWireAdapter{codec: s.cfg.codec}
	for {
		rawConn, err := ln.Accept()
		if err != nil {
			return
		}
		if tc, ok := rawConn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			if s.cfg.tcp.keepAlive > 0 {
				_ = tc.SetKeepAlive(true)
				_ = tc.SetKeepAlivePeriod(s.cfg.tcp.keepAlive)
			}
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.serveConn(TransportTCP, c, adapter, nil)
		}(rawConn)
	}
}
