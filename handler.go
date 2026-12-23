package aconn

// Handler processes connection lifecycle events and inbound binary packets.
// For any given Conn, callbacks are invoked strictly serially:
// OnOpen -> zero or more OnPacket -> OnClose (called once if OnOpen returned nil).
type Handler interface {
	// OnOpen is invoked once when a new connection is accepted.
	// Returning a non-nil error rejects and closes the connection without calling OnPacket or OnClose.
	OnOpen(c Conn) error
	// OnPacket is invoked for each decoded binary message from the peer.
	// Returning a non-nil error closes the connection and passes that error to OnClose.
	OnPacket(c Conn, payload []byte) error
	// OnClose is invoked once after the connection's read and write loops terminate.
	OnClose(c Conn, err error)
}

// HandlerFuncs adapts ordinary functions into a Handler. Nil callbacks are treated as no-ops.
type HandlerFuncs struct {
	Open   func(c Conn) error
	Packet func(c Conn, payload []byte) error
	Close  func(c Conn, err error)
}

func (h HandlerFuncs) OnOpen(c Conn) error {
	if h.Open != nil {
		return h.Open(c)
	}
	return nil
}

func (h HandlerFuncs) OnPacket(c Conn, payload []byte) error {
	if h.Packet != nil {
		return h.Packet(c, payload)
	}
	return nil
}

func (h HandlerFuncs) OnClose(c Conn, err error) {
	if h.Close != nil {
		h.Close(c, err)
	}
}
