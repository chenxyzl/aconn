// Package aconn provides a lock-free, multi-protocol binary packet connection layer
// supporting WebSocket (WS/WSS), TCP (/TLS), and KCP (/UDP+AES+FEC) simultaneously
// behind a single Server and uniform Conn / Handler API.
package aconn

import (
	"errors"
	"time"
)

// Transport identifies the wire protocol of a connection or listener.
type Transport string

const (
	TransportWS  Transport = "ws"
	TransportTCP Transport = "tcp"
	TransportKCP Transport = "kcp"
)

const (
	DefaultMaxPacketSize = 64 << 10 // 64 KiB
	DefaultSendQueueSize = 256
	DefaultReadTimeout   = 30 * time.Second
	DefaultWriteTimeout  = 3 * time.Second
	DefaultDialTimeout   = 8 * time.Second
)

// SlowConsumerPolicy defines what Send does when a connection's bounded send queue is full.
type SlowConsumerPolicy uint8

const (
	// SlowConsumerClose closes the lagging connection and returns ErrSendQueueFull.
	SlowConsumerClose SlowConsumerPolicy = iota
	// SlowConsumerDrop rejects the packet with ErrSendQueueFull without closing the connection.
	SlowConsumerDrop
)

var (
	ErrConnectionLimit        = errors.New("aconn: connection limit reached")
	ErrClosed                 = errors.New("aconn: connection closed")
	ErrSendQueueFull          = errors.New("aconn: send queue full")
	ErrUnsupportedMessageType = errors.New("aconn: unsupported WebSocket message type")
	ErrEmptyPacket            = errors.New("aconn: empty packet")
	ErrPacketTooLarge         = errors.New("aconn: packet exceeds max size")
	ErrUnsupportedTransport   = errors.New("aconn: unsupported transport")
	ErrNoTransportEnabled     = errors.New("aconn: at least one transport (WS, TCP, or KCP) must be enabled")
	ErrAlreadyStarted         = errors.New("aconn: server already started")
)

// Stats reports lock-free active connection counts per transport.
type Stats struct {
	WS    int64
	TCP   int64
	KCP   int64
	Total int64
}
