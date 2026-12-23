package aconn

import (
	"context"
	"net"
	"sync/atomic"
	"time"
)

// Conn represents a single client connection over WS, TCP, or KCP.
// All methods are safe for concurrent use without user-space mutexes.
type Conn interface {
	ID() uint64
	Transport() Transport
	RemoteAddr() net.Addr
	Context() context.Context
	// Send enqueues payload onto the connection's single-writer bounded queue.
	// It never blocks on network I/O and safely copies/frames payload before returning.
	Send(payload []byte) error
	// Close idempotently terminates the connection and cancels its Context.
	Close() error
	UserData() any
	SetUserData(v any)
}

type outboundFrame struct {
	data []byte
	raw  bool // true for raw WebSocket control frames (Pong/Close) already framed by wsutil
}

type wireAdapter interface {
	readPacket(raw net.Conn, controlWriter *controlQueueWriter, deadline time.Time, maxBytes int) ([]byte, error)
	encodePayload(payload []byte, maxBytes int) (outboundFrame, error)
	writeBatch(raw net.Conn, batch []outboundFrame, deadline time.Time) error
}

// controlQueueWriter routes WebSocket control frames (Pong/Close) generated during read
// into the exact same single-writer outbound queue, keeping net.Conn.Write strictly single-writer.
type controlQueueWriter struct {
	c *connImpl
}

func (w *controlQueueWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	cp := make([]byte, len(p))
	copy(cp, p)
	if err := w.c.enqueue(outboundFrame{data: cp, raw: true}); err != nil {
		return 0, err
	}
	return len(p), nil
}

type connImpl struct {
	id           uint64
	transport    Transport
	raw          net.Conn
	adapter      wireAdapter
	ctx          context.Context
	cancel       context.CancelFunc
	sendCh       chan outboundFrame
	doneCh       chan struct{}
	writeDone    chan struct{}
	closed       atomic.Bool
	userData     atomic.Pointer[any]
	maxBytes     int
	readTimeout  time.Duration
	writeTimeout time.Duration
	slowPolicy   SlowConsumerPolicy
}

func newConn(
	parentCtx context.Context,
	id uint64,
	transport Transport,
	raw net.Conn,
	adapter wireAdapter,
	cfg *serverConfig,
	initialUserData any,
) *connImpl {
	ctx, cancel := context.WithCancel(parentCtx)
	c := &connImpl{
		id:           id,
		transport:    transport,
		raw:          raw,
		adapter:      adapter,
		ctx:          ctx,
		cancel:       cancel,
		sendCh:       make(chan outboundFrame, cfg.sendQueueSize),
		doneCh:       make(chan struct{}),
		writeDone:    make(chan struct{}),
		maxBytes:     cfg.maxPacketSize,
		readTimeout:  cfg.readTimeout,
		writeTimeout: cfg.writeTimeout,
		slowPolicy:   cfg.slowPolicy,
	}
	if initialUserData != nil {
		c.SetUserData(initialUserData)
	}
	return c
}

func (c *connImpl) ID() uint64               { return c.id }
func (c *connImpl) Transport() Transport     { return c.transport }
func (c *connImpl) RemoteAddr() net.Addr     { return c.raw.RemoteAddr() }
func (c *connImpl) Context() context.Context { return c.ctx }

func (c *connImpl) UserData() any {
	ptr := c.userData.Load()
	if ptr == nil {
		return nil
	}
	return *ptr
}

func (c *connImpl) SetUserData(v any) {
	if v == nil {
		c.userData.Store(nil)
		return
	}
	c.userData.Store(&v)
}

func (c *connImpl) Send(payload []byte) error {
	if c.closed.Load() {
		return ErrClosed
	}
	frame, err := c.adapter.encodePayload(payload, c.maxBytes)
	if err != nil {
		return err
	}
	return c.enqueue(frame)
}

func (c *connImpl) enqueue(frame outboundFrame) error {
	select {
	case <-c.doneCh:
		return ErrClosed
	default:
	}
	select {
	case <-c.doneCh:
		return ErrClosed
	case c.sendCh <- frame:
		return nil
	default:
		if c.slowPolicy == SlowConsumerClose {
			_ = c.Close()
		}
		return ErrSendQueueFull
	}
}

func (c *connImpl) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(c.doneCh)
	c.cancel()
	return c.raw.Close()
}

const maxWriteBatch = 64

func (c *connImpl) writeLoop() {
	defer close(c.writeDone)
	batch := make([]outboundFrame, 0, maxWriteBatch)
	for {
		select {
		case <-c.doneCh:
			return
		case first := <-c.sendCh:
			batch = append(batch[:0], first)
			for len(batch) < maxWriteBatch {
				select {
				case next := <-c.sendCh:
					batch = append(batch, next)
				default:
					goto flush
				}
			}
		flush:
			var deadline time.Time
			if c.writeTimeout > 0 {
				deadline = time.Now().Add(c.writeTimeout)
			}
			if err := c.adapter.writeBatch(c.raw, batch, deadline); err != nil {
				_ = c.Close()
				return
			}
		}
	}
}

func (c *connImpl) run(handler Handler) {
	go c.writeLoop()
	if err := handler.OnOpen(c); err != nil {
		_ = c.Close()
		<-c.writeDone
		return
	}
	ctrl := &controlQueueWriter{c: c}
	var readErr error
	for {
		var deadline time.Time
		if c.readTimeout > 0 {
			deadline = time.Now().Add(c.readTimeout)
		}
		payload, err := c.adapter.readPacket(c.raw, ctrl, deadline, c.maxBytes)
		if err != nil {
			readErr = err
			break
		}
		if err := handler.OnPacket(c, payload); err != nil {
			readErr = err
			break
		}
	}
	_ = c.Close()
	<-c.writeDone
	handler.OnClose(c, readErr)
}
