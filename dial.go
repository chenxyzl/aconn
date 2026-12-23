package aconn

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	kcp "github.com/xtaci/kcp-go/v5"
)

type dialConfig struct {
	timeout       time.Duration
	tlsConfig     *tls.Config
	headers       http.Header
	kcpSecret     string
	kcpDataShards int
	kcpParShards  int
	kcpConfigure  func(*kcp.UDPSession)
	codec         Codec
	maxPacketSize int
	sendQueueSize int
}

func defaultDialConfig() dialConfig {
	return dialConfig{
		timeout:       DefaultDialTimeout,
		kcpConfigure:  ConfigureKCP,
		codec:         LengthPrefixed32(),
		maxPacketSize: DefaultMaxPacketSize,
		sendQueueSize: DefaultSendQueueSize,
	}
}

// DialOption configures Dial, DialWS, DialTCP, DialKCP, and WrapClientConn.
type DialOption func(*dialConfig)

func WithDialTimeout(d time.Duration) DialOption {
	return func(c *dialConfig) {
		if d > 0 {
			c.timeout = d
		}
	}
}

func WithDialTLS(cfg *tls.Config) DialOption {
	return func(c *dialConfig) { c.tlsConfig = cfg }
}

func WithDialHeaders(h http.Header) DialOption {
	return func(c *dialConfig) { c.headers = h }
}

func WithDialKCPKey(secret string) DialOption {
	return func(c *dialConfig) { c.kcpSecret = secret }
}

func WithDialKCPFEC(dataShards, parityShards int) DialOption {
	return func(c *dialConfig) {
		c.kcpDataShards = dataShards
		c.kcpParShards = parityShards
	}
}

func WithDialKCPConfig(fn func(*kcp.UDPSession)) DialOption {
	return func(c *dialConfig) {
		if fn != nil {
			c.kcpConfigure = fn
		}
	}
}

func WithDialCodec(codec Codec) DialOption {
	return func(c *dialConfig) {
		if codec != nil {
			c.codec = codec
		}
	}
}

func WithDialMaxPacketSize(n int) DialOption {
	return func(c *dialConfig) {
		if n > 0 {
			c.maxPacketSize = n
		}
	}
}

type clientWriteReq struct {
	data     []byte
	raw      bool
	deadline time.Time
	done     chan error
}

type clientControlWriter struct {
	c *ClientConn
}

func (w *clientControlWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	cp := make([]byte, len(p))
	copy(cp, p)
	req := clientWriteReq{data: cp, raw: true, deadline: time.Now().Add(DefaultWriteTimeout)}
	select {
	case <-w.c.doneCh:
		return 0, ErrClosed
	case w.c.writeCh <- req:
		return len(p), nil
	default:
		return 0, ErrSendQueueFull
	}
}

// ClientConn is a symmetric, lock-free packet client over WS, TCP(/TLS), or KCP.
// All outbound writes (including WebSocket Pong/Close control frames) serialize through
// a single background writeLoop over a bounded channel, requiring zero user-space mutexes.
type ClientConn struct {
	raw       net.Conn
	transport Transport
	codec     Codec
	maxBytes  int
	writeCh   chan clientWriteReq
	doneCh    chan struct{}
	closed    atomic.Bool
}

// WrapClientConn wraps an already-established net.Conn as a lock-free ClientConn.
func WrapClientConn(raw net.Conn, transport Transport, opts ...DialOption) *ClientConn {
	cfg := defaultDialConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	c := &ClientConn{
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

func (c *ClientConn) writeLoop() {
	for {
		select {
		case <-c.doneCh:
			return
		case req := <-c.writeCh:
			if !req.deadline.IsZero() {
				if err := c.raw.SetWriteDeadline(req.deadline); err != nil {
					if req.done != nil {
						req.done <- err
					}
					continue
				}
			}
			var err error
			if c.transport == TransportWS && !req.raw {
				err = wsutil.WriteClientBinary(c.raw, req.data)
			} else {
				_, err = c.raw.Write(req.data)
			}
			if req.done != nil {
				req.done <- err
			}
		}
	}
}

// ReadPacket reads the next complete binary packet from the peer.
func (c *ClientConn) ReadPacket(deadline time.Time, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = c.maxBytes
	}
	if !deadline.IsZero() {
		if err := c.raw.SetReadDeadline(deadline); err != nil {
			return nil, err
		}
	}
	if c.transport == TransportWS {
		rw := struct {
			io.Reader
			io.Writer
		}{
			Reader: io.LimitReader(c.raw, int64(maxBytes)+64),
			Writer: &clientControlWriter{c: c},
		}
		data, op, err := wsutil.ReadServerData(rw)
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
	return c.codec.ReadPacket(c.raw, maxBytes)
}

// WritePacket frames and synchronously writes a binary packet via the single-writer loop.
func (c *ClientConn) WritePacket(payload []byte, deadline time.Time) error {
	if c.closed.Load() {
		return ErrClosed
	}
	var data []byte
	if c.transport == TransportWS {
		if len(payload) == 0 {
			return ErrEmptyPacket
		}
		if len(payload) > c.maxBytes {
			return ErrPacketTooLarge
		}
		data = make([]byte, len(payload))
		copy(data, payload)
	} else {
		var err error
		data, err = c.codec.EncodePacket(payload, c.maxBytes)
		if err != nil {
			return err
		}
	}
	done := make(chan error, 1)
	req := clientWriteReq{data: data, deadline: deadline, done: done}
	select {
	case <-c.doneCh:
		return ErrClosed
	case c.writeCh <- req:
	default:
		return ErrSendQueueFull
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

// Dial connects to a remote endpoint using the specified transport (WS, TCP, or KCP).
func Dial(ctx context.Context, transport Transport, addr string, opts ...DialOption) (*ClientConn, error) {
	switch transport {
	case TransportWS:
		return DialWS(ctx, addr, opts...)
	case TransportTCP:
		return DialTCP(ctx, addr, opts...)
	case TransportKCP:
		return DialKCP(ctx, addr, opts...)
	default:
		return nil, ErrUnsupportedTransport
	}
}

// DialWS opens a WebSocket (ws:// or wss://) client connection.
func DialWS(ctx context.Context, rawURL string, opts ...DialOption) (*ClientConn, error) {
	cfg := defaultDialConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d := ws.Dialer{
		Timeout:   cfg.timeout,
		TLSConfig: cfg.tlsConfig,
	}
	if len(cfg.headers) > 0 {
		d.Header = ws.HandshakeHeaderHTTP(cfg.headers)
	}
	raw, _, _, err := d.Dial(ctx, rawURL)
	if err != nil {
		return nil, err
	}
	return WrapClientConn(raw, TransportWS, opts...), nil
}

// DialTCP opens a stream-framed TCP (or TLS 1.2+ when WithDialTLS is set) client connection.
func DialTCP(ctx context.Context, addr string, opts ...DialOption) (*ClientConn, error) {
	cfg := defaultDialConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d := &net.Dialer{Timeout: cfg.timeout}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := raw.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	var conn net.Conn = raw
	if cfg.tlsConfig != nil {
		tcfg := cfg.tlsConfig.Clone()
		if tcfg.MinVersion == 0 {
			tcfg.MinVersion = tls.VersionTLS12
		}
		if tcfg.ServerName == "" && !tcfg.InsecureSkipVerify {
			if host, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
				tcfg.ServerName = host
			}
		}
		tconn := tls.Client(raw, tcfg)
		if err := tconn.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		conn = tconn
	}
	return WrapClientConn(conn, TransportTCP, opts...), nil
}

// DialKCP opens a stream-framed KCP/UDP client session with optional AES-256 and FEC.
func DialKCP(_ context.Context, addr string, opts ...DialOption) (*ClientConn, error) {
	cfg := defaultDialConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	block, err := NewKCPBlockCrypt(cfg.kcpSecret)
	if err != nil {
		return nil, err
	}
	sess, err := kcp.DialWithOptions(addr, block, cfg.kcpDataShards, cfg.kcpParShards)
	if err != nil {
		return nil, err
	}
	if cfg.kcpConfigure != nil {
		cfg.kcpConfigure(sess)
	}
	return WrapClientConn(sess, TransportKCP, opts...), nil
}
