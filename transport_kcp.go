package aconn

import (
	kcp "github.com/xtaci/kcp-go/v5"
)

func (s *Server) bindKCP() (*kcp.Listener, error) {
	block, err := NewKCPBlockCrypt(s.cfg.kcp.secret)
	if err != nil {
		return nil, err
	}
	return kcp.ListenWithOptions(s.cfg.kcp.addr, block, s.cfg.kcp.dataShards, s.cfg.kcp.parityShards)
}

func (s *Server) acceptKCP(ln *kcp.Listener) {
	defer s.wg.Done()
	adapter := streamWireAdapter{codec: s.cfg.codec}
	for {
		sess, err := ln.AcceptKCP()
		if err != nil {
			return
		}
		if s.cfg.kcp.configure != nil {
			s.cfg.kcp.configure(sess)
		}
		s.wg.Add(1)
		go func(udps *kcp.UDPSession) {
			defer s.wg.Done()
			s.serveConn(TransportKCP, udps, adapter, nil)
		}(sess)
	}
}
