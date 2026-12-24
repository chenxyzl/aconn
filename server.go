package aconn

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"

	kcp "github.com/xtaci/kcp-go/v5"
)

// Server accepts WS, TCP and KCP connections through a common Handler.
type Server struct {
	cfg     serverConfig
	handler Handler
	run     atomic.Pointer[serverRun]
}

// Each Start attempt owns its resources. Shutdown may cancel ctx even
// during binding. Only a failed attempt can be replaced.
type serverRun struct {
	cfg     *serverConfig
	handler Handler
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	wg      sync.WaitGroup

	// Publish the complete listener set in one step after all binds succeed.
	listeners atomic.Pointer[listeners]

	slots                       atomic.Int64
	nextConnID                  atomic.Uint64
	wsConns, tcpConns, kcpConns atomic.Int64
}

type listeners struct {
	ws, tcp                        net.Listener
	kcp                            *kcp.Listener
	http                           *http.Server
	failedWS, failedTCP, failedKCP atomic.Bool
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

// Start binds all enabled listeners before accepting connections.
// Canceling ctx initiates shutdown. Call Shutdown to wait for completion.
func (s *Server) Start(ctx context.Context) error {
	if !s.cfg.ws.enabled && !s.cfg.tcp.enabled && !s.cfg.kcp.enabled {
		return ErrNoTransportEnabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &serverRun{
		cfg:     &s.cfg,
		handler: s.handler,
		ctx:     ctx,
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	if !s.run.CompareAndSwap(nil, r) {
		cancel()
		return ErrAlreadyStarted
	}

	var l listeners
	if err := r.bind(&l); err != nil {
		cancel()
		l.close()
		close(r.done)
		s.run.Store(nil)
		return err
	}
	r.listeners.Store(&l)
	if l.ws != nil {
		r.wg.Go(func() {
			if err := l.http.Serve(l.ws); err != nil {
				r.listenerFailed(TransportWS, err)
			}
		})
	}
	if l.tcp != nil {
		r.wg.Go(func() { r.acceptTCP(l.tcp) })
	}
	if l.kcp != nil {
		r.wg.Go(func() { r.acceptKCP(l.kcp) })
	}

	// Register only after launching all accept loops. An earlier cancellation
	// also triggers this callback, without racing Wait against the first Go.
	context.AfterFunc(ctx, func() {
		l.close()
		r.wg.Wait()
		close(r.done)
	})
	return nil
}

func (r *serverRun) bind(l *listeners) error {
	var err error
	if r.cfg.ws.enabled {
		l.ws, l.http, err = r.bindWS()
		if err != nil {
			return err
		}
	}
	if r.cfg.tcp.enabled {
		cfg := r.cfg.tcp
		l.tcp, err = listenTCP(cfg.addr, cfg.tlsConfig, cfg.files)
		if err != nil {
			return err
		}
	}
	if r.cfg.kcp.enabled {
		l.kcp, err = r.bindKCP()
		if err != nil {
			return err
		}
	}
	return nil
}

func (l *listeners) close() {
	if l.tcp != nil {
		_ = l.tcp.Close()
	}
	if l.kcp != nil {
		_ = l.kcp.Close()
	}
	if l.ws != nil {
		_ = l.ws.Close()
		_ = l.http.Shutdown(context.Background())
	}
}

// Serve starts the server and waits for shutdown to finish.
func (s *Server) Serve(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		return err
	}
	<-s.run.Load().done
	return nil
}

// Shutdown requests shutdown once and waits for all connections to exit.
// A timeout only limits this caller's wait. Later calls can keep waiting.
func (s *Server) Shutdown(ctx context.Context) error {
	r := s.run.Load()
	if r == nil {
		return nil
	}
	r.cancel()
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Addr returns the bound address while the requested transport is running.
func (s *Server) Addr(t Transport) net.Addr {
	r := s.run.Load()
	if r == nil || r.ctx.Err() != nil {
		return nil
	}
	l := r.listeners.Load()
	if l == nil {
		return nil
	}
	switch {
	case t == TransportWS && l.ws != nil && !l.failedWS.Load():
		return l.ws.Addr()
	case t == TransportTCP && l.tcp != nil && !l.failedTCP.Load():
		return l.tcp.Addr()
	case t == TransportKCP && l.kcp != nil && !l.failedKCP.Load():
		return l.kcp.Addr()
	default:
		return nil
	}
}

// Stats returns active connection counts per transport.
func (s *Server) Stats() Stats {
	r := s.run.Load()
	if r == nil {
		return Stats{}
	}
	wsN := r.wsConns.Load()
	tcpN := r.tcpConns.Load()
	kcpN := r.kcpConns.Load()
	return Stats{
		WS:    wsN,
		TCP:   tcpN,
		KCP:   kcpN,
		Total: wsN + tcpN + kcpN,
	}
}

func (r *serverRun) counterFor(t Transport) *atomic.Int64 {
	switch t {
	case TransportWS:
		return &r.wsConns
	case TransportTCP:
		return &r.tcpConns
	case TransportKCP:
		return &r.kcpConns
	default:
		return nil
	}
}

func (r *serverRun) serveConn(transport Transport, raw net.Conn, adapter wireAdapter, initialUserData any) {
	if r.ctx.Err() != nil {
		_ = raw.Close()
		return
	}
	counter := r.counterFor(transport)
	if counter != nil {
		counter.Add(1)
		defer counter.Add(-1)
	}
	id := r.nextConnID.Add(1)
	c := newConn(r.ctx, id, transport, raw, adapter, r.cfg, initialUserData)

	stopAfter := context.AfterFunc(r.ctx, func() {
		_ = c.Close()
	})
	defer stopAfter()

	c.run(r.handler)
}

func (r *serverRun) report(t Transport, err error) {
	if r.cfg.onError != nil && r.ctx.Err() == nil {
		r.cfg.onError(t, err)
	}
}

// A terminal listener error takes only the affected transport out of service.
func (r *serverRun) listenerFailed(t Transport, err error) {
	if r.ctx.Err() != nil {
		return
	}
	if l := r.listeners.Load(); l != nil {
		switch t {
		case TransportTCP:
			if !l.failedTCP.CompareAndSwap(false, true) {
				return
			}
			if l.tcp != nil {
				_ = l.tcp.Close()
			}
		case TransportKCP:
			if !l.failedKCP.CompareAndSwap(false, true) {
				return
			}
			if l.kcp != nil {
				_ = l.kcp.Close()
			}
		case TransportWS:
			if !l.failedWS.CompareAndSwap(false, true) {
				return
			}
			if l.ws != nil {
				_ = l.ws.Close()
			}
		}
	}
	r.report(t, err)
}

func (r *serverRun) admit(t Transport) bool {
	if r.ctx.Err() != nil {
		return false
	}
	if limit := int64(r.cfg.maxConnections); limit > 0 {
		for {
			n := r.slots.Load()
			if n >= limit {
				r.report(t, ErrConnectionLimit)
				return false
			}
			if r.slots.CompareAndSwap(n, n+1) {
				break
			}
		}
	}
	return true
}

func (r *serverRun) release() {
	if r.cfg.maxConnections > 0 {
		r.slots.Add(-1)
	}
}
