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
			// No accept deadline is installed. kcp-go latches socket read failures.
			s.listenerFailed(TransportKCP, err)
			return
		}
		if !s.admit(TransportKCP) {
			_ = sess.Close()
			continue
		}
		if s.cfg.kcp.configure != nil {
			s.cfg.kcp.configure(sess)
		}
		s.wg.Go(func() {
			defer s.release()
			s.serveConn(TransportKCP, sess, &streamWireAdapter{codec: s.cfg.codec}, nil)
		})
	}
}
