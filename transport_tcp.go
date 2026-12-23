package aconn

import (
	"context"
	"crypto/tls"
	"io"
	"net"
)

// One adapter per connection. Only the reader touches header and only
// the writer touches buffers. Concurrent Send calls only use codec.
type streamWireAdapter struct {
	codec   Codec
	header  [4]byte
	buffers net.Buffers
}

func (a *streamWireAdapter) readPacket(raw net.Conn, _ io.Writer, maxBytes int) ([]byte, error) {
	return readStreamPacket(a.codec, raw, maxBytes, &a.header)
}

func (a *streamWireAdapter) encodePayload(payload []byte, maxBytes int) (outboundFrame, error) {
	frame, err := a.codec.EncodePacket(payload, maxBytes)
	if err != nil {
		return outboundFrame{}, err
	}
	return outboundFrame{data: frame}, nil
}

func (*streamWireAdapter) writeFrame(raw net.Conn, frame outboundFrame) error {
	_, err := raw.Write(frame.data)
	return err
}

func (a *streamWireAdapter) writeBatch(raw net.Conn, batch []outboundFrame) error {
	if cap(a.buffers) < len(batch) {
		a.buffers = make(net.Buffers, len(batch))
	}
	bufs := a.buffers[:len(batch)]
	for i := range batch {
		bufs[i] = batch[i].data
	}
	// WriteTo advances its receiver, including on partial writes. Keep the
	// original slice to release every payload reference and restore capacity.
	a.buffers = bufs
	_, err := a.buffers.WriteTo(raw)
	clear(bufs)
	a.buffers = bufs[:0]
	return err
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
	for {
		c, err := ln.Accept()
		if err != nil {
			return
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
			// Only expose established TLS sessions to application callbacks.
			if secure, ok := c.(*tls.Conn); ok {
				if err := s.handshakeTCP(secure); err != nil {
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
	if s.cfg.readTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.readTimeout)
		defer cancel()
	}
	return c.HandshakeContext(ctx)
}
