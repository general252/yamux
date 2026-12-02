# yamux over Mongoose — 设计说明

## 1. 目标与兼容性

本库在单个 TCP / TLS 连接上提供多条逻辑流，协议与 `hashicorp/yamux` v0 兼容：

- 12 字节大端帧头；客户端使用奇数 StreamID，服务端使用偶数 StreamID，0 保留给会话。
- 帧类型只有 4 种；SYN / ACK / FIN / RST 通过 Flags 位携带，可附加在 DATA 或 WINDOW_UPDATE 帧上。
- 每条流独立流控，初始窗口 256 KB；`WINDOW_UPDATE.Length` 是增量而不是载荷长度。
- `PING.Length` 是 ping ID，`GOAWAY.Length` 是错误码，二者均无载荷。

TLS 由 Mongoose 透明处理：应用在 `MG_EV_ACCEPT` / `MG_EV_CONNECT` 中调用 `mg_tls_init()` 后，yamux 看到的仍然是明文 `MG_EV_READ`，`mg_send()` 写出的数据由 Mongoose 自动加密。

## 2. 协议帧结构

偏移（字节）：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 1 | Version | 固定为 0 |
| 1 | 1 | Type | 0=DATA, 1=WINDOW_UPDATE, 2=PING, 3=GOAWAY |
| 2 | 2 | Flags | bit0=SYN, bit1=ACK, bit2=FIN, bit3=RST |
| 4 | 4 | StreamID | 客户端奇数、服务端偶数；会话级帧为 0 |
| 8 | 4 | Length | 含义随 Type 变化，见下表 |
| 12 | N | Payload | 仅 DATA 帧存在，长度等于 Length |

| Type | Length 含义 | 是否有载荷 |
|---|---|---|
| DATA | 本帧 payload 字节数 | 是 |
| WINDOW_UPDATE | 发送窗口增量 | 否 |
| PING | opaque ping ID，响应原样回显 | 否 |
| GOAWAY | 0=Normal, 1=ProtocolError, 2=InternalError | 否 |

编码/解码 API：`yamux_header_encode()`、`yamux_header_decode()`、`yamux_frame_encode()`、`yamux_frame_decode()`、`yamux_frame_size()`。解码器返回 `1` 表示完整帧，`0` 表示需要更多字节，`-1` 表示非法帧头。

## 3. 状态机设计

### 3.1 会话（Session）

```
      MG_EV_CONNECT / MG_EV_ACCEPT
                 |
                 v
            +----------+
            |  ACTIVE  |<----------+
            +----------+           |
              |     |             |
   yamux_goaway|     |GOAWAY 收到  |本地仍可收流尾
              v     v             |
        +---------+  +----------+  |
        | GOAWAY  |  | REMOTE_  |  |
        | (本地)  |  | GOAWAY   |--+
        +---------+  +----------+
              \          /
               \        /
                v      v
             +------------+
             |   CLOSED   |
             +------------+
```

- `ACTIVE`：可创建/接受流；定时发送 PING。
- `GOAWAY (本地)`：拒绝新入站流（回 RST），等待已发送帧排空后按配置关闭连接。
- `REMOTE GOAWAY`：禁止再创建流；已有流继续收发直到结束。
- `CLOSED`：底层 `MG_EV_CLOSE` 时向所有残留流派发 `YAMUX_EV_STREAM_CLOSED`，释放会话。

### 3.2 流（Stream）

```
                    open / accept
                         |
        +----------------+----------------+
        |                                 |
   SYN_SENT (本地)                  SYN_RECEIVED (远端)
        |  ACK                            |  本地发数据或 accept
        v                                 v
  ESTABLISHED <---------------------------+
        |        \                  /
        |         \                /
   FIN 发送      FIN 接收      RST 收到/发送
        v          v              v
 LOCAL_CLOSED  REMOTE_CLOSED   RESET
        \          /
         \        /  对端 FIN / 本地 close
          v      v
        CLOSED  -> 从会话表移除并派发 CLOSED 事件
```

- `LOCAL_CLOSED`：本端不再写，但仍可读；若等待远端 FIN 超过 `stream_close_timeout_ms`，发送 RST 并回收。
- `REMOTE_CLOSED`：对端已 FIN；本地调用 `yamux_stream_close()` 后进入 `CLOSED`。
- `RESET`：硬关闭，丢弃收发缓冲并立即回收。
- `INIT` 为内部分配态，本地打开时立即发送 SYN 窗口更新并进入 `SYN_SENT`。

FIN 可以附加在最后一个 DATA 帧上；若队列仍有数据，`yamux_stream_close()` 只设置 `close_after_tx`，调度器在最后一片数据上打 FIN，保证顺序。

## 4. 流控、优先级与背压

### 4.1 窗口机制

- 每条流维护 `recv_window`（我们授予对端的额度）与 `send_window`（对端授予我们的额度）。
- 双方初始都假定 256 KB。`max_window > 256 KB` 时，在 SYN / SYN+ACK 的 WINDOW_UPDATE 帧中把差额作为增量告知对端。
- 收到 DATA：`recv_window -= length`；应用调用 `yamux_stream_read()` 后按 `max_window - 未读字节数` 计算增量，达到 `max_window/2` 时发送 WINDOW_UPDATE。
- 发送 DATA：`yamux_stream_write()` 只接受 `min(send_window, 流队列余量)` 字节并立即预留额度；因此入队不会超额。
- `yamux_stream_writable()` 返回当前可写字节数；`YAMUX_ERR_NO_WINDOW` 表示对端额度耗尽，`YAMUX_ERR_BUSY` 表示本地队列已满。等待 `YAMUX_EV_WINDOW_UPDATE` / `YAMUX_EV_WRITABLE` 后重试。

### 4.2 优先级与公平性

- `yamux_open_stream(s, priority, udata)` 指定 0..3 的优先级（0 最高）。
- `yx_flush()` 多轮遍历：每轮按优先级从高到低，每个流最多发送一个 `max_frame_size` 分片；同级流使用轮转游标，避免单条大流长期霸占带宽。
- 会话级发送预算由 `conn_tx_high_water - c->send.len` 决定；预算耗尽即停止本轮发送。

### 4.3 背压

- 流级：`stream_tx_high_water` / `stream_tx_low_water` 触发 `YAMUX_EV_BACKPRESSURE` / `YAMUX_EV_WRITABLE`。
- 连接级：`c->send.len >= conn_tx_high_water` 时设置 Mongoose 的 `c->is_full = 1` 暂停 socket 读取；降到低水位后恢复。这把 TCP 背压沿窗口机制传导到对端。
- 事件回调中不要阻塞；应使用“读走数据 / 等待窗口事件后继续写”的模式（见示例）。

## 5. 心跳、超时与异常恢复

- `keepalive_ms > 0` 时通过 `mg_timer_expired()` 在 `MG_EV_POLL` 中周期性发送 PING（Length=ID，SYN 置位），同一时刻只允许一个未完成 PING。
- 收到 PING SYN 立即回 PING ACK；ACK 匹配后派发 `YAMUX_EV_PING`（含 RTT）。超过 `keepalive_timeout_ms` 未收到 ACK 视为连接故障。
- `stream_open_timeout_ms`：SYN 长时间未 ACK 视为对端故障，发送 GOAWAY(ProtocolError) 并排空关闭连接。
- `stream_close_timeout_ms`：本端 FIN 后等待对端 FIN，超时则发送该流 RST 并回收资源。
- 协议错误（非法版本/类型、重复 StreamID、窗口溢出、接收窗口超限、帧过大、非法 GOAWAY）统一走 `yx_fail()`：派发 `YAMUX_EV_ERROR`，发送 GOAWAY(ProtocolError)，然后排空关闭。
- 底层 `MG_EV_ERROR` / `MG_EV_CLOSE` 或 WS CLOSE 控制帧：标记会话关闭，向所有残留流派发 CLOSED 事件，释放流表与会话。
- 通过 `yamux_connect()` 创建的客户端会话若设置 `auto_reconnect = true`，会在异常断开后按 `reconnect_min_ms` 起、以 2 倍递增、不超过 `reconnect_max_ms` 的退避策略自动重建连接；连接成功或收到 `MG_EV_CONNECT` / `MG_EV_WS_OPEN` 后计数清零。应用主动调用 `yamux_session_close()` 会抑制重连。
- 重连只重建传输与会话，不自动恢复旧流；应用应在新的 `YAMUX_EV_TRANSPORT_READY` 事件中重新打开业务流。

## 6. Mongoose 事件循环集成

- **TCP**：`yamux_attach()` 将自身安装为 `c->pfn`，保留并链式调用原有 `pfn`。`MG_EV_READ` 把 `c->recv` 全量搬入 `frame_rx`，逐帧解析后清空；跨多次 READ 的半帧自动拼接。
- **WebSocket**：不能替换 `mg_ws_cb`（否则握手、解帧、掩码与控制帧都会失效）。`yamux_ws_upgrade()` / `yamux_connect()` 改为接管 `c->fn`，保留应用原网络回调。`MG_EV_WS_MSG` 中的二进制消息直接送入同一个 `yx_read_bytes()`；发送统一走 `mg_ws_send(..., WEBSOCKET_OP_BINARY)`。握手前产生的 SYN 等控制帧暂存在 `tx_pending`，收到 `MG_EV_WS_OPEN` 后由 `yx_flush()` 优先发出。
- `MG_EV_WRITE` / `MG_EV_POLL`：调用 `yx_flush()`、`yx_tick()` 处理待发帧、优先级、背压、心跳和超时。TCP 与 WS 共用同一套逻辑。
- `MG_EV_CLOSE`：清理会话并恢复原有 `pfn` 或 `fn`。所有 API 必须在运行 `mg_mgr_poll()` 的同一线程/任务中调用；回调内不得阻塞。

### 6.1 协议类型与选择策略

| 场景 | 显式配置 | URL | 说明 |
|---|---|---|---|
| 内网 / 低延迟 / 无代理 | `cfg.transport = YAMUX_TRANSPORT_TCP` | `tcp://` | 默认，零额外帧开销，完全向后兼容 |
| 仅允许 HTTP/HTTPS 出口、存在防火墙或反向代理 | `cfg.transport = YAMUX_TRANSPORT_WEBSOCKET` | `ws://` / `wss://` | 复用 80/443 端口与现有代理基础设施 |

协议**永不自动探测**；调用方必须显式设置 `transport`。库会校验 URL 前缀与配置是否一致，避免误用。默认配置仍为 TCP，旧代码无需修改。

## 7. 模块结构

```
include/yamux.h          公开 API：帧结构、传输配置、事件、流/会话操作
src/yamux_frame.c        帧编解码、配置默认值、枚举字符串
src/yamux.c              帧处理、流/会话状态机、流控、优先级、心跳、错误恢复
src/yamux_mongoose.c     TCP c->pfn / WS c->fn 双适配、attach/upgrade/connect、重连
examples/echo.c          多流 TCP echo 服务端（含背压处理）
examples/client.c        多优先级 TCP 客户端
examples/ws_echo.c       WebSocket echo 服务端（HTTP Upgrade 流程）
examples/ws_client.c     WebSocket 多流客户端
tests/test_yamux.c       TCP 帧编解码单测 + loopback 集成测试
tests/test_yamux_ws.c    WebSocket 建链、窗口流控与半关闭集成测试
vendor/mongoose/         Mongoose 7.x 源码（git submodule 风格的本地副本）
vendor/yamux-reference/  官方 Go 实现，仅作为协议参考
```

## 8. 使用示例

服务端：

```c
static void on_net(struct mg_connection *c, int ev, void *ed) {
  if (ev == MG_EV_ACCEPT) {
    struct yamux_config cfg;
    yamux_config_init(&cfg);
    cfg.is_client = false;              // 服务端使用偶数 StreamID
    yamux_attach(c, &cfg, on_yamux_event, NULL);
  }
}
mg_listen(&mgr, "tcp://0.0.0.0:9000", on_net, NULL);
```

客户端：

```c
struct yamux_config cfg;
yamux_config_init(&cfg);                // 默认 is_client = true
c = yamux_connect(&mgr, "tcp://127.0.0.1:9000", &cfg,
                  on_yamux_event, NULL, NULL, NULL);
// 在 MG_EV_CONNECT 中：
st = yamux_open_stream(yamux_session_from_conn(c), 0, user_data);
size_t n;
yamux_stream_write(st, "hello", 5, &n);
// 在 YAMUX_EV_STREAM_DATA 中调用 yamux_stream_read()
// 结束时调用 yamux_stream_close(st)
```

WebSocket 服务端（在 `MG_EV_HTTP_MSG` 中升级）：

```c
if (ev == MG_EV_HTTP_MSG) {
  struct mg_http_message *hm = ev_data;
  struct yamux_config cfg;
  yamux_config_init(&cfg);
  cfg.is_client = false;
  cfg.transport = YAMUX_TRANSPORT_WEBSOCKET;
  cfg.ws_subprotocol = "yamux";
  if (mg_match(hm->uri, mg_str("/yamux"), NULL)) {
    yamux_ws_upgrade(c, hm, &cfg, on_yamux_event, NULL);
  }
}
mg_http_listen(&mgr, "ws://0.0.0.0:9001", on_net, NULL);
```

WebSocket 客户端：

```c
struct yamux_config cfg;
yamux_config_init(&cfg);
cfg.transport = YAMUX_TRANSPORT_WEBSOCKET;
cfg.ws_subprotocol = "yamux";
cfg.auto_reconnect = true;
c = yamux_connect(&mgr, "ws://127.0.0.1:9001/yamux", &cfg,
                  on_yamux_event, NULL, on_net, NULL);
// 在 YAMUX_EV_TRANSPORT_READY 中打开流；重连后也会再次收到该事件
```

事件回调统一签名：

```c
void on_yamux_event(struct yamux_session *s, int ev,
                    const struct yamux_event_data *ed, void *user_data);
```

`YAMUX_EV_STREAM_CLOSED` / `YAMUX_EV_STREAM_RESET` 之后，`ed->stream` 指针立即失效，不能再使用。

## 10. 构建与验证

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
# 测试 1：帧编解码 + TCP 3 流 * 300KB 回显 + 心跳
# 测试 2：WebSocket Upgrade + 2 流 * 300KB 回显 + 窗口更新 + 半关闭
```

或使用 MinGW Makefile：

```sh
make
make test
```

已验证项：

- 官方 `hashicorp/yamux` Go 客户端连接本库 echo 服务端并成功回显，证明帧格式与握手兼容。
- TCP 与 WebSocket 两种承载均完成并发流回显、窗口更新与 FIN 半关闭测试。
- `yamux_ws_echo` / `yamux_ws_client` 示例端到端联调通过。
- 帧编解码单测覆盖完整帧、半帧和非法版本。

## 11. 已知边界

- 单线程模型：不提供跨线程锁；跨线程调用需通过 Mongoose 的 `mg_wakeup()` 把操作投递到事件循环线程。
- 自动重连只恢复传输与会话，不恢复旧流；应用需在 `YAMUX_EV_TRANSPORT_READY` 中重建业务流。
- WebSocket 发送固定使用 BINARY 操作码；接收同时接受 BINARY 与 TEXT，避免代理改写操作码导致误判。
- StreamID 使用 31 位可用空间，达到上限后 `yamux_open_stream()` 返回 NULL。
- 最大入站帧长度受 `max_frame_size` 限制（默认 256 KB，且不小于 `max_window`）。
- WebSocket 握手依赖 Mongoose 的 `mg_ws_cb` 保持安装，因此本库只接管 `c->fn`，不会替换 `c->pfn`。
