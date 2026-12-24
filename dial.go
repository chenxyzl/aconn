package aconn

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"github.com/gobwas/ws"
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

func applyDialOptions(opts []DialOption) dialConfig {
	cfg := defaultDialConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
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
	cfg := applyDialOptions(opts)
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	d := ws.Dialer{
		TLSConfig: cfg.tlsConfig,
	}
	if len(cfg.headers) > 0 {
		d.Header = ws.HandshakeHeaderHTTP(cfg.headers)
	}
	raw, br, _, err := d.Dial(ctx, rawURL)
	if err != nil {
		return nil, err
	}
	var buffered []byte
	if br != nil {
		// The upgrade response and first frames can share a TCP read.
		prefix, _ := br.Peek(br.Buffered())
		buffered = bytes.Clone(prefix)
		ws.PutReader(br)
	}
	return newClientConn(raw, TransportWS, cfg, buffered), nil
}

// DialTCP opens a stream-framed TCP (or TLS 1.2+ when WithDialTLS is set) client connection.
func DialTCP(ctx context.Context, addr string, opts ...DialOption) (*ClientConn, error) {
	cfg := applyDialOptions(opts)
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	d := &net.Dialer{}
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
	return newClientConn(conn, TransportTCP, cfg, nil), nil
}

// DialKCP opens a stream-framed KCP/UDP client session with optional AES-256 and FEC.
func DialKCP(ctx context.Context, addr string, opts ...DialOption) (*ClientConn, error) {
	cfg := applyDialOptions(opts)
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Resolve with the caller's context before handing a numeric address to KCP.
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if host == "" {
		host = "127.0.0.1"
	}
	ip, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(ip) == 0 {
		return nil, &net.AddrError{Err: "no addresses", Addr: addr}
	}
	remote := ip[0]
	for _, candidate := range ip {
		if candidate.IP.To4() != nil {
			remote = candidate
			break
		}
	}
	addr = net.JoinHostPort(remote.String(), port)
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
	if err := ctx.Err(); err != nil {
		_ = sess.Close()
		return nil, err
	}
	return newClientConn(sess, TransportKCP, cfg, nil), nil
}

// WithDialSendQueueSize bounds the client's single-writer queue.
func WithDialSendQueueSize(n int) DialOption {
	return func(c *dialConfig) {
		if n > 0 {
			c.sendQueueSize = n
		}
	}
}
