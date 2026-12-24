# aconn 复核收尾修改报告

- **日期**：2026-12-24
- **增量基线**：当前 Git 暂存区（上一轮 Go 1.27 实施结果），本轮全部代码改动位于当前工作区未暂存差异中（`git diff` 可直接查看完整增量）
- **决策约束**：
  - 保留 Go 1.27.0 升级（含 `WithWSMaxHeaderValues` 与 `synctest.Sleep`），不考虑降级兼容；
  - `WSUpgradeHook` 返回的业务拒绝错误不上报给 `WithErrorHandler`；
  - 清理仓库内非必要临时报告文件（已删除并从暂存区移除 `REVIEW.md`、`GEMINI_REVIEW_RESPONSE.md`、`docs/`）。

---

## 一、代码与文档变更清单

| 文件 | 变更内容 | 原因与边界说明 |
|---|---|---|
| [`transport_ws.go`](transport_ws.go#L86-L92) | `readMessage` 入口补回 `if maxBytes <= 0 { maxBytes = DefaultMaxPacketSize }` | 与 `readLengthPrefixed32`、`EncodePacket`、`wsWireAdapter.encodePayload` 保持一致；避免内部或测试路径传入 `maxBytes <= 0` 时所有非空 WS 帧误报 `ErrPacketTooLarge`。 |
| [`transport_ws.go`](transport_ws.go#L217-L225) | `upgradeWS` 中 `upgradeHook` 返回错误时不再调用 `s.report(TransportWS, err)` | 鉴权/业务拒绝（401/403 等）由调用方钩子主动返回，避免公网非法探测将 `ErrorHandler` 打吵；`ws.UpgradeHTTP` 协议级升级错误与准入超限仍正常上报。 |
| [`server.go`](server.go#L261-L291) | `listenerFailed` 对 `TransportWS` 补上关闭 `l.ws`，并将三协议的 `failed*` 改为 `CompareAndSwap(false, true)` + 非空保护 | 与 TCP/KCP 分支语义对齐，防止 `http.Serve` 因非关闭类永久错误退出后底层监听 socket 滞留至 `Shutdown`；CAS 同时保证同一监听器失败最多关闭和上报一次（幂等，防止 `http.Serve` 返回时重复触发）。 |
| [`README.md`](README.md#L51) | 更新 `WithErrorHandler` 表格说明，移除「及升级钩子错误」 | 与实际行为保持一致。 |
| [`wire_test.go`](wire_test.go#L63-L66) | 在 `TestReusedReaderControlAndFragments` 中补充 `a.readPacket(&src, 0)` 断言 | 验证 `maxBytes <= 0` 回退至 `DefaultMaxPacketSize`。 |
| [`reliability_test.go`](reliability_test.go#L236-L282) | 新增 `TestWSUpgradeHookNotReported` 与 `TestWSListenerFailureClosesSocket` | 验证 `upgradeHook` 拒绝不触发 `WithErrorHandler`；验证 WS 监听器失败后立即关闭底层 `net.Listener`、`Addr(TransportWS)` 返回 `nil` 且仅上报一次。 |

---

## 二、仓库卫生清理

- 已从工作区删除并执行 `git reset` 移出暂存区：
  - `REVIEW.md`
  - `GEMINI_REVIEW_RESPONSE.md`
  - `docs/benchmarks/fc03013.txt`、`docs/benchmarks/go127.txt`（及空目录 `docs/`）
- 提示：本报告文件 `FOLLOWUP_REPORT.md` 仅供本次交叉 Review 使用，最终 `git commit` 前记得删除。

---

## 三、验证结果

以下检查均在当前工作区通过：

```sh
go vet ./...
go test -race -count=5 ./...
go test -cover -count=1 .
go mod tidy -diff
go run ./examples/echo
gofmt -l .
git diff --check
```

- `go test -race -count=5 ./...`：全部通过（含新增用例）
- `go test -cover -count=1 .`：根包语句覆盖率 `86.6%`
- `go vet` / `go mod tidy -diff` / `gofmt -l .` / `git diff --check`：均无告警或差异
- `go run ./examples/echo`：`ws` / `tcp` / `kcp` 均正常回显 `hello`

---

## 四、建议复核关注点

1. `server.go` 中 `listenerFailed` 使用 `CompareAndSwap(false, true)` 后，当 `TestWSListenerFailureClosesSocket` 直接触发 `r.listenerFailed(TransportWS, ...)` 关闭 `l.ws` 时，后台 `l.http.Serve(l.ws)` 退出会再次进入 `listenerFailed`，CAS 会直接拦截避免二次上报；请核查是否还存在其他与 `Shutdown` 并发关闭 `l.ws` 的竞态边界。
2. `TestWSUpgradeHookNotReported` 与 `README.md`、`options.go` 中 `WithErrorHandler` 注释描述是否完全对齐。
3. 最终提交前确认是否需要 `git add -u` 合并本轮 5 个文件的增量并删除 `FOLLOWUP_REPORT.md`。
