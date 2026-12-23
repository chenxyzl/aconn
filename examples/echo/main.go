// 运行 go run ./examples/echo，在本机启动服务并分别验证三种协议。
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/chenxyzl/aconn"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	// 端口填 0，让系统为每个监听器分配可用端口。
	const local = "127.0.0.1:0"
	server := aconn.NewServer(aconn.HandlerFuncs{
		Packet: func(c aconn.Conn, payload []byte) error {
			return c.Send(payload)
		},
	}, aconn.WithWS(local, "/ws"), aconn.WithTCP(local), aconn.WithKCP(local))
	ctx := context.Background()
	if err := server.Start(ctx); err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if stopErr := server.Shutdown(shutdown); err == nil {
			err = stopErr
		}
	}()
	for _, transport := range []aconn.Transport{aconn.TransportWS, aconn.TransportTCP, aconn.TransportKCP} {
		addr := server.Addr(transport).String()
		if transport == aconn.TransportWS {
			addr = "ws://" + addr + "/ws"
		}
		if err := echo(ctx, transport, addr); err != nil {
			return fmt.Errorf("%s: %w", transport, err)
		}
	}
	return nil
}

func echo(ctx context.Context, transport aconn.Transport, addr string) error {
	client, err := aconn.Dial(ctx, transport, addr)
	if err != nil {
		return err
	}
	defer client.Close()
	deadline := time.Now().Add(3 * time.Second)
	if err := client.WritePacket([]byte("hello"), deadline); err != nil {
		return err
	}
	// maxBytes 为 0 时沿用客户端配置的包大小限制。
	reply, err := client.ReadPacket(deadline, 0)
	if err != nil {
		return err
	}
	fmt.Printf("%s -> %s\n", transport, reply)
	return nil
}
