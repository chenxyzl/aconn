package aconn

import (
	"context"
	"io"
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

type frameKind uint8

const (
	dataFrame frameKind = iota
	controlFrame
	closeFrame
)

type outboundFrame struct {
	data []byte
	kind frameKind
}

type wireAdapter interface {
	readPacket(src io.Reader, maxBytes int) ([]byte, error)
	encodePayload(payload []byte, maxBytes int) (outboundFrame, error)
	writeFrame(raw net.Conn, frame outboundFrame) error
	writeBatch(raw net.Conn, batch []outboundFrame) error
}

type connImpl struct {
	id           uint64
	transport    Transport
	raw          net.Conn
	adapter      wireAdapter
	ctx          context.Context
	cancel       context.CancelFunc
	sendCh       chan outboundFrame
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
		writeDone:    make(chan struct{}),
		maxBytes:     cfg.maxPacketSize,
		readTimeout:  cfg.readTimeout,
		writeTimeout: cfg.writeTimeout,
		slowPolicy:   cfg.slowPolicy,
	}
	if a, ok := adapter.(interface {
		bindControl(func(outboundFrame) error)
	}); ok {
		a.bindControl(c.enqueue)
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
	if c.ctx.Err() != nil {
		return ErrClosed
	}
	if frame.kind == closeFrame {
		return queueClose(c.sendCh, frame, c.ctx.Done(), c.writeTimeout)
	}
	select {
	case <-c.ctx.Done():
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
	c.cancel()
	return c.raw.Close()
}

const maxWriteBatch = 64

// Only the writer consumes sendCh. Snapshot the queued count to size
// the scratch space without waiting for more frames.
func (c *connImpl) collectBatch(batch []outboundFrame, first outboundFrame, n int) []outboundFrame {
	if cap(batch) < n {
		batch = make([]outboundFrame, 0, n)
	}
	batch = append(batch[:0], first)
	for len(batch) < n && batch[len(batch)-1].kind != closeFrame {
		batch = append(batch, <-c.sendCh)
	}
	return batch
}

func (c *connImpl) writeLoop() {
	defer close(c.writeDone)
	defer c.Close()
	var batch []outboundFrame
	for {
		var first outboundFrame
		select {
		case <-c.ctx.Done():
			return
		case first = <-c.sendCh:
		}

		if c.writeTimeout > 0 {
			if err := c.raw.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
				return
			}
		}

		pending := len(c.sendCh)
		if pending == 0 || first.kind == closeFrame {
			if err := c.adapter.writeFrame(c.raw, first); err != nil || first.kind == closeFrame {
				return
			}
			continue
		}

		batch = c.collectBatch(batch, first, min(pending+1, maxWriteBatch))
		terminal := batch[len(batch)-1].kind == closeFrame
		err := c.adapter.writeBatch(c.raw, batch)
		clear(batch)
		if err != nil || terminal {
			return
		}
	}
}

func (c *connImpl) readLoop(handler Handler) error {
	for {
		if c.readTimeout > 0 {
			if err := c.raw.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
				return err
			}
		}
		payload, err := c.adapter.readPacket(c.raw, c.maxBytes)
		if err != nil {
			return err
		}
		if err := handler.OnPacket(c, payload); err != nil {
			return err
		}
	}
}

func (c *connImpl) run(handler Handler) {
	go c.writeLoop()
	var readErr error
	opened := false
	defer func() {
		_ = c.Close()
		<-c.writeDone
		if opened {
			handler.OnClose(c, readErr)
		}
	}()
	if err := handler.OnOpen(c); err != nil {
		return
	}
	opened = true
	readErr = c.readLoop(handler)
}
