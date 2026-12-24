package aconn

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"
)

// One adapter per connection. Only the reader touches header and only
// the writer touches buffers. Concurrent Send calls only use codec.
type streamWireAdapter struct {
	codec  Codec
	header [4]byte
	batchWriter
}

func (a *streamWireAdapter) readPacket(raw io.Reader, maxBytes int) ([]byte, error) {
	return readStreamPacket(a.codec, raw, maxBytes, &a.header)
}

func (a *streamWireAdapter) encodePayload(payload []byte, maxBytes int) (outboundFrame, error) {
	frame, err := a.codec.EncodePacket(payload, maxBytes)
	if err != nil {
		return outboundFrame{}, err
	}
	return outboundFrame{data: frame}, nil
}

func listenTCP(addr string, cfg *tls.Config, files *tlsFiles) (net.Listener, error) {
	secure, err := resolveTLSConfig(cfg, files)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if secure != nil {
		return tls.NewListener(ln, secure), nil
	}
	return ln, nil
}

func (s *serverRun) acceptTCP(ln net.Listener) {
	var delay time.Duration
	for s.ctx.Err() == nil {
		c, err := ln.Accept()
		if err != nil {
			ne, ok := errors.AsType[net.Error](err)
			if errors.Is(err, net.ErrClosed) || !ok || !ne.Temporary() {
				s.listenerFailed(TransportTCP, err)
				return
			}
			s.report(TransportTCP, err)
			delay = min(time.Second, max(5*time.Millisecond, 2*delay))
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(delay):
			}
			continue
		}
		delay = 0
		if !s.admit(TransportTCP) {
			_ = c.Close()
			continue
		}
		underlying := c
		if secure, ok := c.(*tls.Conn); ok {
			underlying = secure.NetConn()
		}
		if tc, ok := underlying.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			if s.cfg.tcp.keepAlive > 0 {
				_ = tc.SetKeepAlive(true)
				_ = tc.SetKeepAlivePeriod(s.cfg.tcp.keepAlive)
			}
		}
		s.wg.Go(func() {
			defer s.release()
			// Only expose established TLS sessions to application callbacks.
			if secure, ok := c.(*tls.Conn); ok {
				if err := s.handshakeTCP(secure); err != nil {
					s.report(TransportTCP, err)
					_ = c.Close()
					return
				}
			}
			s.serveConn(TransportTCP, c, &streamWireAdapter{codec: s.cfg.codec}, nil)
		})
	}
}

func (s *serverRun) handshakeTCP(c *tls.Conn) error {
	ctx := s.ctx
	if s.cfg.tcp.handshakeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.tcp.handshakeTimeout)
		defer cancel()
	}
	return c.HandshakeContext(ctx)
}
