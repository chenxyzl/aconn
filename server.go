package aconn

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"

	kcp "github.com/xtaci/kcp-go/v5"
)

const (
	stateIdle int32 = iota
	stateRunning
	stateClosed
)

// Server accepts binary packet connections simultaneously over any combination of
// WebSocket (WS/WSS), TCP (/TLS), and KCP (/UDP+AES+FEC) with zero user-space mutexes.
type Server struct {
	cfg     serverConfig
	handler Handler

	state      atomic.Int32
	nextConnID atomic.Uint64
	wsConns    atomic.Int64
	tcpConns   atomic.Int64
	kcpConns   atomic.Int64

	rootCtx    context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup

	wsLn    net.Listener
	wsSrv   *http.Server
	tcpLn   net.Listener
	kcpLn   *kcp.Listener
	wsAddr  net.Addr
	tcpAddr net.Addr
	kcpAddr net.Addr
}

// NewServer constructs a multi-protocol Server with the given Handler and options.
func NewServer(handler Handler, opts ...ServerOption) *Server {
	cfg := defaultServerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if handler == nil {
		handler = HandlerFuncs{}
	}
	return &Server{
		cfg:     cfg,
		handler: handler,
	}
}

// Start binds all enabled listeners (WS, TCP, KCP) and begins accepting connections.
// If any listener fails to bind, already-bound listeners are rolled back and an error is returned.
func (s *Server) Start(ctx context.Context) error {
	if !s.cfg.ws.enabled && !s.cfg.tcp.enabled && !s.cfg.kcp.enabled {
		return ErrNoTransportEnabled
	}
	if !s.state.CompareAndSwap(stateIdle, stateRunning) {
		return ErrAlreadyStarted
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.rootCtx, s.rootCancel = context.WithCancel(ctx)

	rollback := func() {
		if s.wsLn != nil {
			_ = s.wsLn.Close()
			s.wsLn = nil
			s.wsSrv = nil
			s.wsAddr = nil
		}
		if s.tcpLn != nil {
			_ = s.tcpLn.Close()
			s.tcpLn = nil
			s.tcpAddr = nil
		}
		if s.kcpLn != nil {
			_ = s.kcpLn.Close()
			s.kcpLn = nil
			s.kcpAddr = nil
		}
		s.rootCancel()
		s.state.Store(stateIdle)
	}

	if s.cfg.ws.enabled {
		ln, srv, err := s.bindWS()
		if err != nil {
			rollback()
			return err
		}
		s.wsLn = ln
		s.wsSrv = srv
		s.wsAddr = ln.Addr()
	}
	if s.cfg.tcp.enabled {
		ln, err := s.bindTCP()
		if err != nil {
			rollback()
			return err
		}
		s.tcpLn = ln
		s.tcpAddr = ln.Addr()
	}
	if s.cfg.kcp.enabled {
		ln, err := s.bindKCP()
		if err != nil {
			rollback()
			return err
		}
		s.kcpLn = ln
		s.kcpAddr = ln.Addr()
	}

	if s.wsSrv != nil {
		s.wg.Add(1)
		go func(srv *http.Server, ln net.Listener) {
			defer s.wg.Done()
			_ = srv.Serve(ln)
		}(s.wsSrv, s.wsLn)
	}
	if s.tcpLn != nil {
		s.wg.Add(1)
		go s.acceptTCP(s.tcpLn)
	}
	if s.kcpLn != nil {
		s.wg.Add(1)
		go s.acceptKCP(s.kcpLn)
	}
	return nil
}

// Serve starts all enabled listeners, blocks until ctx is canceled, and then performs Shutdown.
func (s *Server) Serve(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		return err
	}
	<-s.rootCtx.Done()
	return s.Shutdown(context.Background())
}

// Shutdown stops all listeners, closes all active connections via root context cancellation,
// and waits for accept/read/write goroutines to finish or ctx to expire.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.state.Swap(stateClosed) != stateRunning {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.wsSrv != nil {
		_ = s.wsSrv.Shutdown(ctx)
	}
	if s.tcpLn != nil {
		_ = s.tcpLn.Close()
	}
	if s.kcpLn != nil {
		_ = s.kcpLn.Close()
	}
	// Trigger context.AfterFunc on every active Conn to unblock read/write loops without any lock.
	s.rootCancel()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Addr returns the bound network address for the requested transport, or nil if not enabled/started.
func (s *Server) Addr(t Transport) net.Addr {
	if s.state.Load() == stateIdle {
		return nil
	}
	switch t {
	case TransportWS:
		return s.wsAddr
	case TransportTCP:
		return s.tcpAddr
	case TransportKCP:
		return s.kcpAddr
	default:
		return nil
	}
}

// Stats returns active connection counts per transport.
func (s *Server) Stats() Stats {
	wsN := s.wsConns.Load()
	tcpN := s.tcpConns.Load()
	kcpN := s.kcpConns.Load()
	return Stats{
		WS:    wsN,
		TCP:   tcpN,
		KCP:   kcpN,
		Total: wsN + tcpN + kcpN,
	}
}

func (s *Server) counterFor(t Transport) *atomic.Int64 {
	switch t {
	case TransportWS:
		return &s.wsConns
	case TransportTCP:
		return &s.tcpConns
	case TransportKCP:
		return &s.kcpConns
	default:
		return nil
	}
}

func (s *Server) serveConn(transport Transport, raw net.Conn, adapter wireAdapter, initialUserData any) {
	if s.state.Load() != stateRunning {
		_ = raw.Close()
		return
	}
	counter := s.counterFor(transport)
	if counter != nil {
		counter.Add(1)
		defer counter.Add(-1)
	}
	id := s.nextConnID.Add(1)
	c := newConn(s.rootCtx, id, transport, raw, adapter, &s.cfg, initialUserData)
	// Automatically close this connection when Server.Shutdown cancels rootCtx (zero connection map lock).
	stopAfter := context.AfterFunc(s.rootCtx, func() {
		_ = c.Close()
	})
	defer stopAfter()

	c.run(s.handler)
}
