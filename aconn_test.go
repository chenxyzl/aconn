package aconn

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func selfSignedTLSConfig(t *testing.T) (serverTLS, clientTLS *tls.Config) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
	pool := x509.NewCertPool()
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool.AddCert(parsed)
	return &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}, &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
			ServerName: "127.0.0.1",
		}
}

func TestSimultaneousWSTCPKCPServerAndShutdown(t *testing.T) {
	srvTLS, cliTLS := selfSignedTLSConfig(t)
	kcpSecret := "aconn-test-kcp-secret"

	var closedCount atomic.Int32
	var wsUserDataOK atomic.Bool

	handler := HandlerFuncs{
		Open: func(c Conn) error {
			if c.Transport() == TransportWS {
				if ud, ok := c.UserData().(string); ok && ud == "guest-ok" {
					wsUserDataOK.Store(true)
				}
			}
			return nil
		},
		Packet: func(c Conn, payload []byte) error {
			resp := append([]byte(string(c.Transport())+":"), payload...)
			return c.Send(resp)
		},
		Close: func(c Conn, err error) {
			closedCount.Add(1)
		},
	}

	srv := NewServer(handler,
		WithWS("127.0.0.1:0", "/ws",
			WithWSTLS(srvTLS),
			WithWSRoute("/readyz", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}),
			WithWSUpgradeHook(func(r *http.Request) (any, int, error) {
				if r.Header.Get("X-Token") != "valid" {
					return nil, http.StatusUnauthorized, errors.New("missing token")
				}
				return "guest-ok", 0, nil
			}),
		),
		WithTCP("127.0.0.1:0", WithTCPTLS(srvTLS)),
		WithKCP("127.0.0.1:0", WithKCPKey(kcpSecret), WithKCPFEC(4, 2)),
		WithReadTimeout(10*time.Second),
		WithWriteTimeout(3*time.Second),
		WithSendQueueSize(128),
	)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	wsAddr := srv.Addr(TransportWS).String()
	tcpAddr := srv.Addr(TransportTCP).String()
	kcpAddr := srv.Addr(TransportKCP).String()

	// 0) Extra HTTP route (/readyz) mounted on the same WSS listener
	httpCli := &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS}, Timeout: 3 * time.Second}
	resp, err := httpCli.Get("https://" + wsAddr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 from /readyz, got %d", resp.StatusCode)
	}

	// 1) Unauthorized WS upgrade rejected before OnOpen
	if _, err := DialWS(context.Background(), "wss://"+wsAddr+"/ws", WithDialTLS(cliTLS)); err == nil {
		t.Fatal("expected WS upgrade without X-Token to fail")
	}

	// 2) Connect WS (WSS), TCP (TLS), and KCP (AES+FEC) simultaneously!
	hdr := http.Header{"X-Token": []string{"valid"}}
	wsCli, err := Dial(context.Background(), TransportWS, "wss://"+wsAddr+"/ws", WithDialTLS(cliTLS), WithDialHeaders(hdr))
	if err != nil {
		t.Fatalf("DialWS failed: %v", err)
	}
	defer wsCli.Close()

	tcpCli, err := Dial(context.Background(), TransportTCP, tcpAddr, WithDialTLS(cliTLS))
	if err != nil {
		t.Fatalf("DialTCP failed: %v", err)
	}
	defer tcpCli.Close()

	kcpCli, err := Dial(context.Background(), TransportKCP, kcpAddr, WithDialKCPKey(kcpSecret), WithDialKCPFEC(4, 2))
	if err != nil {
		t.Fatalf("DialKCP failed: %v", err)
	}
	defer kcpCli.Close()

	// Round-trip over all 3 transports
	for _, tc := range []struct {
		cli  *ClientConn
		want string
	}{
		{wsCli, "ws:hello-ws"},
		{tcpCli, "tcp:hello-tcp"},
		{kcpCli, "kcp:hello-kcp"},
	} {
		msg := "hello-" + string(tc.cli.Transport())
		if err := tc.cli.WritePacket([]byte(msg), time.Now().Add(3*time.Second)); err != nil {
			t.Fatalf("%s WritePacket failed: %v", tc.cli.Transport(), err)
		}
		got, err := tc.cli.ReadPacket(time.Now().Add(3*time.Second), 0)
		if err != nil {
			t.Fatalf("%s ReadPacket failed: %v", tc.cli.Transport(), err)
		}
		if string(got) != tc.want {
			t.Fatalf("%s reply mismatch: got %q want %q", tc.cli.Transport(), string(got), tc.want)
		}
	}

	if !wsUserDataOK.Load() {
		t.Fatal("expected WSUpgradeHook userData to propagate to OnOpen")
	}
	stats := srv.Stats()
	if stats.WS != 1 || stats.TCP != 1 || stats.KCP != 1 || stats.Total != 3 {
		t.Fatalf("unexpected active stats: %+v", stats)
	}

	// 3) Graceful Shutdown closes all 3 active connections via context.AfterFunc without locks
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if closedCount.Load() != 3 {
		t.Fatalf("expected 3 OnClose callbacks, got %d", closedCount.Load())
	}
	if after := srv.Stats(); after.Total != 0 {
		t.Fatalf("expected 0 active connections after Shutdown, got %+v", after)
	}
}

func TestConcurrentLockFreeSendAcrossAllTransports(t *testing.T) {
	const (
		senders       = 8
		msgsPerSender = 25
		totalExpected = senders * msgsPerSender
	)

	connCh := make(chan Conn, 3)
	srv := NewServer(HandlerFuncs{
		Open: func(c Conn) error {
			connCh <- c
			return nil
		},
	},
		WithWS("127.0.0.1:0", "/ws"),
		WithTCP("127.0.0.1:0"),
		WithKCP("127.0.0.1:0", WithKCPKey("race-key")),
		WithSendQueueSize(512),
	)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(context.Background())

	clients := []*ClientConn{}
	wsCli, err := DialWS(context.Background(), "ws://"+srv.Addr(TransportWS).String()+"/ws")
	if err != nil {
		t.Fatal(err)
	}
	defer wsCli.Close()
	clients = append(clients, wsCli)

	tcpCli, err := DialTCP(context.Background(), srv.Addr(TransportTCP).String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcpCli.Close()
	clients = append(clients, tcpCli)

	kcpCli, err := DialKCP(context.Background(), srv.Addr(TransportKCP).String(), WithDialKCPKey("race-key"))
	if err != nil {
		t.Fatal(err)
	}
	defer kcpCli.Close()
	clients = append(clients, kcpCli)

	// Wait for KCP handshake trigger packet so AcceptKCP fires
	if err := kcpCli.WritePacket([]byte("ping"), time.Now().Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}

	serverConns := make(map[Transport]Conn, 3)
	for len(serverConns) < 3 {
		select {
		case c := <-connCh:
			serverConns[c.Transport()] = c
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for all 3 server connections, got %d", len(serverConns))
		}
	}

	// Fan out concurrent Send() calls across all 3 transports simultaneously
	var wg sync.WaitGroup
	for _, cli := range clients {
		sc := serverConns[cli.Transport()]
		wg.Add(1)
		go func(c *ClientConn, sConn Conn) {
			defer wg.Done()
			var swg sync.WaitGroup
			for g := 0; g < senders; g++ {
				swg.Add(1)
				go func(gid int) {
					defer swg.Done()
					buf := make([]byte, 32)
					for i := 0; i < msgsPerSender; i++ {
						n := copy(buf, fmt.Sprintf("%s:%02d:%03d", sConn.Transport(), gid, i))
						if err := sConn.Send(buf[:n]); err != nil {
							t.Errorf("%s Send error: %v", sConn.Transport(), err)
							return
						}
						// Immediately overwrite buf to verify Send copied payload safely!
						for k := range buf {
							buf[k] = 'X'
						}
					}
				}(g)
			}
			received := 0
			for received < totalExpected {
				pkt, err := c.ReadPacket(time.Now().Add(5*time.Second), 0)
				if err != nil {
					t.Errorf("%s ReadPacket failed after %d/%d: %v", c.Transport(), received, totalExpected, err)
					break
				}
				if bytes.Contains(pkt, []byte("XXXX")) {
					t.Errorf("%s payload corrupted by caller buffer reuse: %q", c.Transport(), string(pkt))
				}
				received++
			}
			swg.Wait()
		}(cli, sc)
	}
	wg.Wait()
}

func TestSlowConsumerBackpressurePolicies(t *testing.T) {
	t.Run("SlowConsumerDrop", func(t *testing.T) {
		p1, p2 := net.Pipe()
		defer p1.Close()
		defer p2.Close()

		cfg := defaultServerConfig()
		cfg.sendQueueSize = 2
		cfg.slowPolicy = SlowConsumerDrop
		c := newConn(context.Background(), 1, TransportTCP, p1, &streamWireAdapter{codec: LengthPrefixed32()}, &cfg, nil)
		defer c.Close()

		// Without writeLoop running, sendCh fills deterministically after 2 packets
		if err := c.Send([]byte("a")); err != nil {
			t.Fatal(err)
		}
		if err := c.Send([]byte("b")); err != nil {
			t.Fatal(err)
		}
		if err := c.Send([]byte("c")); !errors.Is(err, ErrSendQueueFull) {
			t.Fatalf("expected ErrSendQueueFull, got %v", err)
		}
		if c.closed.Load() {
			t.Fatal("SlowConsumerDrop must not close connection")
		}
	})

	t.Run("SlowConsumerClose", func(t *testing.T) {
		p1, p2 := net.Pipe()
		defer p1.Close()
		defer p2.Close()

		cfg := defaultServerConfig()
		cfg.sendQueueSize = 1
		cfg.slowPolicy = SlowConsumerClose
		c := newConn(context.Background(), 2, TransportTCP, p1, &streamWireAdapter{codec: LengthPrefixed32()}, &cfg, nil)
		defer c.Close()

		if err := c.Send([]byte("a")); err != nil {
			t.Fatal(err)
		}
		if err := c.Send([]byte("b")); !errors.Is(err, ErrSendQueueFull) {
			t.Fatalf("expected ErrSendQueueFull, got %v", err)
		}
		if !c.closed.Load() {
			t.Fatal("SlowConsumerClose must close lagging connection")
		}
	})
}

func TestCodecValidationAndRejectOnOpen(t *testing.T) {
	codec := LengthPrefixed32()
	if _, err := codec.EncodePacket(nil, 1024); !errors.Is(err, ErrEmptyPacket) {
		t.Fatalf("expected ErrEmptyPacket, got %v", err)
	}
	if _, err := codec.EncodePacket(make([]byte, 1025), 1024); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("expected ErrPacketTooLarge, got %v", err)
	}

	var onCloseCalled atomic.Bool
	srv := NewServer(HandlerFuncs{
		Open:  func(c Conn) error { return errors.New("banned") },
		Close: func(c Conn, err error) { onCloseCalled.Store(true) },
	}, WithTCP("127.0.0.1:0"))
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(context.Background())

	cli, err := DialTCP(context.Background(), srv.Addr(TransportTCP).String())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if _, err := cli.ReadPacket(time.Now().Add(time.Second), 0); err == nil {
		t.Fatal("expected rejected connection to be closed by server")
	}
	if onCloseCalled.Load() {
		t.Fatal("OnClose must not be called when OnOpen returns error")
	}
}
