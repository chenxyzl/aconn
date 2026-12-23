package aconn

import (
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

type clientWriteReq struct {
	outboundFrame
	deadline time.Time
	done     chan error
}

// ClientConn is a symmetric, lock-free packet client over WS, TCP(/TLS), or KCP.
// All outbound writes (including WebSocket Pong/Close control frames) serialize through
// a single background writeLoop over a bounded channel, requiring zero user-space mutexes.
type ClientConn struct {
	raw       net.Conn
	reader    io.Reader
	transport Transport
	codec     Codec
	header    [4]byte
	maxBytes  int
	writeCh   chan clientWriteReq
	doneCh    chan struct{}
	closed    atomic.Bool
}

// WrapClientConn wraps an already-established net.Conn as a lock-free ClientConn.
func WrapClientConn(raw net.Conn, transport Transport, opts ...DialOption) *ClientConn {
	cfg := applyDialOptions(opts)
	return newClientConn(raw, transport, cfg)
}

func newClientConn(raw net.Conn, transport Transport, cfg dialConfig) *ClientConn {
	c := &ClientConn{
		reader:    raw,
		raw:       raw,
		transport: transport,
		codec:     cfg.codec,
		maxBytes:  cfg.maxPacketSize,
		writeCh:   make(chan clientWriteReq, cfg.sendQueueSize),
		doneCh:    make(chan struct{}),
	}
	go c.writeLoop()
	return c
}

func (c *ClientConn) enqueue(req clientWriteReq) error {
	if req.kind == closeFrame {
		defer c.Close()
		return queueClose(c.writeCh, req, c.doneCh, DefaultWriteTimeout)
	}
	select {
	case <-c.doneCh:
		return ErrClosed
	case c.writeCh <- req:
		return nil
	default:
		return ErrSendQueueFull
	}
}

func (c *ClientConn) write(req clientWriteReq) error {
	if err := c.raw.SetWriteDeadline(req.deadline); err != nil {
		return err
	}
	if c.transport == TransportWS && req.kind == dataFrame {
		return wsutil.WriteClientBinary(c.raw, req.data)
	}
	_, err := c.raw.Write(req.data)
	return err
}

func (c *ClientConn) writeLoop() {
	for {
		select {
		case <-c.doneCh:
			return
		case req := <-c.writeCh:
			err := c.write(req)
			if req.done != nil {
				req.done <- err
			}
			if req.kind == closeFrame || (req.kind == controlFrame && err != nil) {
				_ = c.Close()
				return
			}
		}
	}
}

func (c *ClientConn) sendControl(frame outboundFrame) error {
	return c.enqueue(clientWriteReq{outboundFrame: frame, deadline: time.Now().Add(DefaultWriteTimeout)})
}

// ReadPacket reads one packet. Use a single reader per connection.
// A zero deadline clears the previous read deadline.
func (c *ClientConn) ReadPacket(deadline time.Time, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = c.maxBytes
	}
	if err := c.raw.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	if c.transport == TransportWS {
		return readWSMessage(c.reader, wsControlWriter(c.sendControl), ws.StateClientSide, maxBytes)
	}
	return readStreamPacket(c.codec, c.raw, maxBytes, &c.header)
}

// WritePacket frames and synchronously writes a binary packet via the single-writer loop.
func (c *ClientConn) WritePacket(payload []byte, deadline time.Time) error {
	if c.closed.Load() {
		return ErrClosed
	}
	var frame outboundFrame
	var err error
	if c.transport == TransportWS {
		frame, err = wsWireAdapter{}.encodePayload(payload, c.maxBytes)
	} else {
		frame.data, err = c.codec.EncodePacket(payload, c.maxBytes)
	}
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	req := clientWriteReq{outboundFrame: frame, deadline: deadline, done: done}
	if err := c.enqueue(req); err != nil {
		return err
	}
	select {
	case <-c.doneCh:
		return ErrClosed
	case err := <-done:
		return err
	}
}

func (c *ClientConn) RemoteAddr() net.Addr { return c.raw.RemoteAddr() }
func (c *ClientConn) Transport() Transport { return c.transport }

func (c *ClientConn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(c.doneCh)
	return c.raw.Close()
}
