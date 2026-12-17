# KitQuay · 器材借用台

**An all-or-nothing loan queue for shared equipment.** A camera and microphone requested together move through the desk together. Older, overlapping requests keep priority. Independent requests still make progress.

借一套相机和麦克风，相机还没还，麦克风要不要先给后面的人？KitQuay 用一条能解释清楚的规则处理这种情况。它提供中文操作台、HTTP API、实时状态流和可恢复的本地日志。

Go 1.23+ · 仅依赖标准库 · Windows / Linux / macOS · MIT

## 两分钟试用

```sh
go run . -journal= -hold 90s
```

打开 [127.0.0.1:8048](http://127.0.0.1:8048)，点 **载入排队示例**。示例会在当前空闲借用台发出真实请求。上面的启动方式只在内存保留数据。

| 单号 | 申请 | 初始状态 | 为什么 |
| --- | --- | --- | --- |
| 001 | 相机 | 借用中 | 已确认取件 |
| 002 | 相机、麦克风 | 排队中 | 等 001 归还相机 |
| 003 | 麦克风 | 排队中 | 002 先到，对麦克风有优先权 |
| 004 | 补光灯 | 待取件 | 与前面三单无交集 |

1. 归还 001。002 的两件设备同时进入待取件，003 的等待原因随之改变。
2. 取消 002 或让取件期限到期。003 会得到完整的取件时间。
3. 打开第二个标签页，观察两个窗口如何通过 Server-Sent Events 跟上同一版本。

默认 `go run .` 会在工作目录创建 `kitquay.journal`。使用相同库存和保留时间重启可恢复借用记录。自定义示例：

```sh
go run . -items camera,mic,tripod -hold 2m -port 8049 -journal studio.journal
```

每个器材编号代表一件实物。自定义库存只在包含 `camera`、`mic` 和 `light` 时显示演示按钮。

## 状态和公平性

```mermaid
stateDiagram-v2
    [*] --> waiting: enqueue
    waiting --> held: entire bundle available
    held --> out: collect
    out --> returned: return
    held --> expired: deadline
    held --> cancelled: cancel
    waiting --> cancelled: cancel
```

[queue.go](queue.go) 先标记所有借出或待取设备，再按申请顺序扫描等待队列。每个尚未分配的设备都记住首先提出申请的单号。只有整套都没有阻挡时才发放保留。返回的 `blocked_by` 列出设备、占先单号和状态，支持解释 A 等 B、B 等 C 的情况。

这个选择允许设备短时空闲，以免大套装长期被小单插队。优先权可以沿相交的申请传递。若借用人一直不归还，系统无法保证等待上限。已取件的设备只能手动归还。单次调度扫描所有历史票据和活跃申请中的器材，时间为 O(票据数 + 活跃器材引用数)。

## HTTP

```sh
curl -X POST http://127.0.0.1:8048/v1/tickets \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: studio-take-01' \
  -d '{"borrower":"Lin","items":["mic","camera"]}'

curl -X POST -H 'Idempotency-Key: pickup-01' http://127.0.0.1:8048/v1/tickets/1/collect
curl -X POST -H 'Idempotency-Key: back-01' http://127.0.0.1:8048/v1/tickets/1/return
curl http://127.0.0.1:8048/v1/state
curl -N http://127.0.0.1:8048/v1/events
```

以上命令在 Bash 下可直接运行，假设空白借用台。也可用页面操作。所有写请求都要带 `Idempotency-Key`，建议使用 UUID。动作请求不带正文。

| 方法与路径 | 行为 |
| --- | --- |
| `POST /v1/tickets` | 新建申请，首次成功返回 201 和包含版本、票据的收据 |
| `POST /v1/tickets/{id}/collect` | 在截止时间之前取件 |
| `POST /v1/tickets/{id}/cancel` | 取消排队或待取件申请 |
| `POST /v1/tickets/{id}/return` | 归还整套器材 |
| `GET /v1/state` | 当前库存、全部票据、最近 24 条状态变化 |
| `GET /v1/events` | SSE `snapshot` 事件，版本号作为事件 ID |

- 同一键和等价内容会返回**原始收据**、HTTP 200 和 `Idempotency-Replayed: true`，即使这张单已过期。器材顺序会规范化。想查看最新状态请读 `/v1/state`。
- 已成功的键不可用于其他动作。键冲突或非法状态转换返回 409，未知单号返回 404，格式错误返回 400，超出 4096 字节的请求返回 413。校验失败不占用键。
- SSE 传输可替换的全量快照。慢客户端可以跨过中间版本，断线后带 `Last-Event-ID` 重连。当版本相同时只收到心跳，变更后收到新快照。

## 崩溃边界

[engine.go](engine.go) 在同一把锁内完成到期处理、请求校验、日志追加与 Sync、状态迁移和唤醒。写入失败时停止接受进一步操作。客户端遇到结果不明时用相同键重试。快照和通知通道在同一临界区内取得，写网络响应时不持锁。

[journal.go](journal.go) 记录策略、版本号、事件时间、动作和幂等键的 SHA-256 摘要。重放时依据记录时间恢复，启动后再处理离线期间到期的保留。完整行校验失败、状态跳转不合法或策略不匹配都会阻止启动。仅当已有有效文件头时才截断未写完的最后一行。校验和用于发现意外损坏，不能抵抗恶意改写。

**使用边界**　服务绑定 IPv4 回环地址，面向单人本地借用台。没有账号授权或多机协调。日志含明文借用代号，请使用化名，不要对外暴露端口。单机文件锁只允许一个写入者。历史记录与幂等收据会持续增长，长周期运行需要另行设计快照、归档和键保留策略。

## Verify

```sh
go test ./...
go test -race ./...
go vet ./...
go test -cover ./...
```

The race detector needs a supported Go platform and a C compiler. Tests include 96 simultaneous writers, randomized schedules with a separate fairness oracle, real HTTP streams, stale pickup attempts, process-lock exclusion, corrupt journal records and simulated disk failures. When changing a scheduling rule, add a deterministic clock-driven example and a replay test.

[MIT License](LICENSE)
