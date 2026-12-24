package aconn

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"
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
	adapter   wireAdapter
	transport Transport
	maxBytes  int
	writeCh   chan clientWriteReq
	doneCh    chan struct{}
	closed    atomic.Bool
}

// WrapClientConn wraps an already-established net.Conn as a lock-free ClientConn.
func WrapClientConn(raw net.Conn, transport Transport, opts ...DialOption) *ClientConn {
	cfg := applyDialOptions(opts)
	return newClientConn(raw, transport, cfg, nil)
}

func newClientConn(raw net.Conn, transport Transport, cfg dialConfig, prefix []byte) *ClientConn {
	c := &ClientConn{
		raw:       raw,
		transport: transport,
		maxBytes:  cfg.maxPacketSize,
		writeCh:   make(chan clientWriteReq, cfg.sendQueueSize),
		doneCh:    make(chan struct{}),
	}
	if transport == TransportWS {
		a := &wsWireAdapter{prefix: prefix}
		a.init(ws.StateClientSide, c.sendControl)
		c.adapter = a
	} else {
		c.adapter = &streamWireAdapter{codec: cfg.codec}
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
	return c.adapter.writeFrame(c.raw, req.outboundFrame)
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
			if req.kind == closeFrame || err != nil {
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
	return c.adapter.readPacket(c.raw, maxBytes)
}

// WritePacket frames and synchronously writes a binary packet via the single-writer loop.
func (c *ClientConn) WritePacket(payload []byte, deadline time.Time) error {
	if c.closed.Load() {
		return ErrClosed
	}
	frame, err := c.adapter.encodePayload(payload, c.maxBytes)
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
		// A failed writer publishes the original error before closing doneCh.
		select {
		case err := <-done:
			return err
		default:
			return ErrClosed
		}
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
