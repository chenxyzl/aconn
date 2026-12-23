package aconn

import (
	kcp "github.com/xtaci/kcp-go/v5"
)

func (s *serverRun) bindKCP() (*kcp.Listener, error) {
	block, err := NewKCPBlockCrypt(s.cfg.kcp.secret)
	if err != nil {
		return nil, err
	}
	cfg := s.cfg.kcp
	return kcp.ListenWithOptions(cfg.addr, block, cfg.dataShards, cfg.parityShards)
}

func (s *serverRun) acceptKCP(ln *kcp.Listener) {
	for {
		sess, err := ln.AcceptKCP()
		if err != nil {
			return
		}
		if s.cfg.kcp.configure != nil {
			s.cfg.kcp.configure(sess)
		}
		s.wg.Go(func() { s.serveConn(TransportKCP, sess, &streamWireAdapter{codec: s.cfg.codec}, nil) })
	}
}
