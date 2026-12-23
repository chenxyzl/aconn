package aconn

import (
	"crypto/tls"
	"net/http"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
)

// WSUpgradeHook runs before upgrading an HTTP request to WebSocket.
// Returning a non-nil error rejects the HTTP request with statusCode (default 403 if <= 0).
// Any non-nil userData returned is attached to the Conn before Handler.OnOpen is called.
type WSUpgradeHook func(r *http.Request) (userData any, statusCode int, err error)

type wsConfig struct {
	enabled           bool
	addr              string
	path              string
	tlsConfig         *tls.Config
	tlsCertFile       string
	tlsKeyFile        string
	upgradeHook       WSUpgradeHook
	readHeaderTimeout time.Duration
}

type tcpConfig struct {
	enabled     bool
	addr        string
	tlsConfig   *tls.Config
	tlsCertFile string
	tlsKeyFile  string
	keepAlive   time.Duration
}

type kcpConfig struct {
	enabled      bool
	addr         string
	secret       string
	dataShards   int
	parityShards int
	configure    func(*kcp.UDPSession)
}

type serverConfig struct {
	ws            wsConfig
	tcp           tcpConfig
	kcp           kcpConfig
	codec         Codec
	maxPacketSize int
	readTimeout   time.Duration
	writeTimeout  time.Duration
	sendQueueSize int
	slowPolicy    SlowConsumerPolicy
}

func defaultServerConfig() serverConfig {
	return serverConfig{
		codec:         LengthPrefixed32(),
		maxPacketSize: DefaultMaxPacketSize,
		readTimeout:   DefaultReadTimeout,
		writeTimeout:  DefaultWriteTimeout,
		sendQueueSize: DefaultSendQueueSize,
		slowPolicy:    SlowConsumerClose,
	}
}

// ServerOption configures a multi-protocol Server.
type ServerOption func(*serverConfig)

// WSOption configures the WebSocket listener on a Server.
type WSOption func(*wsConfig)

// TCPOption configures the TCP listener on a Server.
type TCPOption func(*tcpConfig)

// KCPOption configures the KCP/UDP listener on a Server.
type KCPOption func(*kcpConfig)

// WithWS enables the WebSocket (WS/WSS) listener at addr and HTTP path (default "/ws").
func WithWS(addr, path string, opts ...WSOption) ServerOption {
	return func(c *serverConfig) {
		if path == "" {
			path = "/ws"
		}
		c.ws = wsConfig{
			enabled:           true,
			addr:              addr,
			path:              path,
			readHeaderTimeout: 5 * time.Second,
		}
		for _, opt := range opts {
			if opt != nil {
				opt(&c.ws)
			}
		}
	}
}

func WithWSTLS(cfg *tls.Config) WSOption {
	return func(c *wsConfig) { c.tlsConfig = cfg }
}

func WithWSTLSFiles(certFile, keyFile string) WSOption {
	return func(c *wsConfig) {
		c.tlsCertFile = certFile
		c.tlsKeyFile = keyFile
	}
}

func WithWSUpgradeHook(hook WSUpgradeHook) WSOption {
	return func(c *wsConfig) { c.upgradeHook = hook }
}

func WithWSReadHeaderTimeout(d time.Duration) WSOption {
	return func(c *wsConfig) {
		if d > 0 {
			c.readHeaderTimeout = d
		}
	}
}

// WithTCP enables the TCP (optionally TLS 1.2+) listener at addr.
func WithTCP(addr string, opts ...TCPOption) ServerOption {
	return func(c *serverConfig) {
		c.tcp = tcpConfig{
			enabled:   true,
			addr:      addr,
			keepAlive: 30 * time.Second,
		}
		for _, opt := range opts {
			if opt != nil {
				opt(&c.tcp)
			}
		}
	}
}

func WithTCPTLS(cfg *tls.Config) TCPOption {
	return func(c *tcpConfig) { c.tlsConfig = cfg }
}

func WithTCPTLSFiles(certFile, keyFile string) TCPOption {
	return func(c *tcpConfig) {
		c.tlsCertFile = certFile
		c.tlsKeyFile = keyFile
	}
}

func WithTCPKeepAlive(d time.Duration) TCPOption {
	return func(c *tcpConfig) { c.keepAlive = d }
}

// WithKCP enables the KCP/UDP listener at addr.
func WithKCP(addr string, opts ...KCPOption) ServerOption {
	return func(c *serverConfig) {
		c.kcp = kcpConfig{
			enabled:   true,
			addr:      addr,
			configure: ConfigureKCP,
		}
		for _, opt := range opts {
			if opt != nil {
				opt(&c.kcp)
			}
		}
	}
}

func WithKCPKey(secret string) KCPOption {
	return func(c *kcpConfig) { c.secret = secret }
}

func WithKCPFEC(dataShards, parityShards int) KCPOption {
	return func(c *kcpConfig) {
		c.dataShards = dataShards
		c.parityShards = parityShards
	}
}

func WithKCPConfig(fn func(*kcp.UDPSession)) KCPOption {
	return func(c *kcpConfig) {
		if fn != nil {
			c.configure = fn
		}
	}
}

func WithCodec(codec Codec) ServerOption {
	return func(c *serverConfig) {
		if codec != nil {
			c.codec = codec
		}
	}
}

func WithMaxPacketSize(n int) ServerOption {
	return func(c *serverConfig) {
		if n > 0 {
			c.maxPacketSize = n
		}
	}
}

func WithReadTimeout(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.readTimeout = d }
}

func WithWriteTimeout(d time.Duration) ServerOption {
	return func(c *serverConfig) { c.writeTimeout = d }
}

func WithSendQueueSize(n int) ServerOption {
	return func(c *serverConfig) {
		if n > 0 {
			c.sendQueueSize = n
		}
	}
}

func WithSlowConsumerPolicy(policy SlowConsumerPolicy) ServerOption {
	return func(c *serverConfig) { c.slowPolicy = policy }
}

func resolveTLSConfig(cfg *tls.Config, certFile, keyFile string) (*tls.Config, error) {
	if cfg != nil {
		cp := cfg.Clone()
		if cp.MinVersion == 0 {
			cp.MinVersion = tls.VersionTLS12
		}
		return cp, nil
	}
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		return &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}, nil
	}
	return nil, nil
}
