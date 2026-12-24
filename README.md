# aconn

`aconn` 是一个轻量、无业务锁（zero user-space mutex）、同时支持 **WebSocket（WS/WSS）**、**TCP（/TLS）** 与 **KCP（/UDP+AES-256+FEC）** 的二进制数据包连接层 Go 库。

## 特性

- **三协议同时接入**：单个 `aconn.Server` 并行监听 WebSocket、TCP 与 KCP，上层只需实现一套 3 方法 `Handler` 接口。
- **用户态零锁设计**：
  - 每条连接采用 **单写者 `writeLoop` + 标准有界队列**，所有并发 `Send`（含 WebSocket Ping/Close 控制帧）均投递至同一写通道，彻底消除连接写锁。
  - TCP/KCP 自动合并队列中积压帧，使用 `net.Buffers`（`writev`）批量写出。
  - 优雅关闭基于 Go 标准 `context.AfterFunc` 联动全部活跃连接，无需全局连接表大锁。
  - 慢消费者背压策略可配置（默认自动断开慢连接 `SlowConsumerClose`，或丢弃返回 `ErrSendQueueFull`）。
- **对称客户端**：内置 `Dial` / `DialWS` / `DialTCP` / `DialKCP`，共用编解码、TLS 与 KCP 参数。

## 快速开始

在仓库根目录运行 [三协议回显示例](examples/echo/main.go)。它在本机分配临时端口，启动一个服务端，依次用三个客户端发送消息，最后关闭监听器并等待连接退出。

```sh
go run ./examples/echo
```

预期输出为

```text
ws -> hello
tcp -> hello
kcp -> hello
```

### 使用约定

- `Start(ctx)` 在监听器就绪后返回。取消 `ctx` 会启动关闭流程。需要等待所有连接回调结束时，在回调外调用 `Shutdown`，并传入独立的超时上下文。等待超时后，清理会继续，可以再次调用 `Shutdown` 等待。
- 同一连接的回调按顺序执行。TCP 启用 TLS 时，握手成功后才会调用 `OnOpen`。客户端每条连接只用一个协程调用 `ReadPacket`，可以并发调用 `WritePacket`。
- `Conn.Send` 成功表示消息已进入发送队列。立即调用 `Close` 可能丢弃排队中的消息。需要确认送达时，请等待对端的业务应答。
- 客户端读写传入 `time.Time{}` 会清除对应方向之前设置的截止时间。`WithDialTimeout` 覆盖 TCP 建连和 TLS 握手。KCP 基于 UDP，拨号成功只表示本地会话已创建，建议为首次读取设置截止时间。
- 默认单包上限为 64 KiB。WebSocket 按重组后的二进制消息大小计算，控制帧和帧头不计入限额。
- WebSocket 仅接受非空二进制消息。文本消息返回 `ErrUnsupportedMessageType`，空二进制消息返回 `ErrEmptyPacket`，超限消息返回 `ErrPacketTooLarge`。服务端通过 `OnClose` 通知业务层，客户端通过 `ReadPacket` 返回错误。

### 服务端（同时监听 WS + TCP + KCP）

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/chenxyzl/aconn"
)

func main() {
	handler := aconn.HandlerFuncs{
		Open: func(c aconn.Conn) error {
			log.Printf("connected id=%d transport=%s addr=%s", c.ID(), c.Transport(), c.RemoteAddr())
			return nil
		},
		Packet: func(c aconn.Conn, payload []byte) error {
			return c.Send(payload) // Echo back safely from any goroutine
		},
		Close: func(c aconn.Conn, err error) {
			log.Printf("closed id=%d err=%v", c.ID(), err)
		},
	}

	srv := aconn.NewServer(handler,
		aconn.WithWS(":8443", "/ws"),
		aconn.WithTCP(":8444"),
		aconn.WithKCP(":8445", aconn.WithKCPKey("my-secret"), aconn.WithKCPFEC(10, 3)),
		aconn.WithMaxPacketSize(64<<10),
		aconn.WithReadTimeout(30*time.Second),
		aconn.WithWriteTimeout(3*time.Second),
		aconn.WithSendQueueSize(256),
	)

	if err := srv.Serve(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

### 客户端

```go
ctx := context.Background()
c, err := aconn.Dial(ctx, aconn.TransportKCP, "127.0.0.1:8445",
	aconn.WithDialKCPKey("my-secret"),
	aconn.WithDialKCPFEC(10, 3),
)
if err != nil {
	log.Fatal(err)
}
defer c.Close()

if err := c.WritePacket([]byte("hello"), time.Now().Add(3*time.Second)); err != nil {
	log.Fatal(err)
}
reply, err := c.ReadPacket(time.Now().Add(3*time.Second), 0)
if err != nil {
	log.Fatal(err)
}
log.Printf("reply: %s", reply)
```
