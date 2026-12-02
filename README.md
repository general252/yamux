# yamux over Mongoose

一个用 C99 实现的 yamux 流多路复用库，构建在 [Mongoose](https://github.com/cesanta/mongoose) 事件驱动 I/O 之上。可在单条 TCP 或 WebSocket 连接上并发承载多条逻辑流，协议与 [hashicorp/yamux](https://github.com/hashicorp/yamux) v0 兼容。

## 特性

- **协议兼容**：12 字节大端帧头，`hashicorp/yamux` 官方 Go 客户端可直接与本库互通。
- **双承载**：原生 TCP / TLS，以及 WebSocket（`ws://` / `wss://`），复用 80/443 端口与现有代理设施。
- **流级流控**：每条流独立收发窗口（默认 256 KB），`WINDOW_UPDATE` 增量通告，短写入语义明确。
- **优先级调度**：4 级优先级（0 最高），同级流轮转，避免大流独占带宽。
- **背压传导**：流级与连接级高低水位，通过暂停 socket 读取把压力传回对端。
- **心跳与超时**：PING/PONG、SYN 超时、FIN 超时、协议错误统一走 GOAWAY。
- **异常恢复**：客户端可选的指数退避自动重连。
- **单线程模型**：与 `mg_mgr_poll()` 同线程运行，无需额外锁。

## 协议概览

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 1 | Version | 固定为 0 |
| 1 | 1 | Type | 0=DATA, 1=WINDOW_UPDATE, 2=PING, 3=GOAWAY |
| 2 | 2 | Flags | bit0=SYN, bit1=ACK, bit2=FIN, bit3=RST |
| 4 | 4 | StreamID | 客户端奇数、服务端偶数；0 为会话级帧 |
| 8 | 4 | Length | 载荷长度 / 窗口增量 / ping ID / GOAWAY 错误码 |
| 12 | N | Payload | 仅 DATA 帧存在 |

完整的状态机、流控与调度设计见 [DESIGN.md](DESIGN.md)。

## 目录结构

```
include/yamux.h          公开 API：配置、事件、帧结构、流与会话操作
src/yamux_frame.c        帧编解码、配置默认值、枚举字符串
src/yamux.c              帧处理、状态机、流控、优先级、心跳、错误恢复
src/yamux_mongoose.c     TCP c->pfn / WS c->fn 双适配、attach/upgrade/connect、重连
examples/echo.c          TCP 多流 echo 服务端
examples/client.c        TCP 多优先级客户端
examples/ws_echo.c       WebSocket echo 服务端
examples/ws_client.c     WebSocket 多流客户端
tests/test_yamux.c       TCP 帧编解码单测 + loopback 集成测试
tests/test_yamux_ws.c    WebSocket 建链、流控与半关闭集成测试
vendor/mongoose/         Mongoose 7.x（submodule）
vendor/yamux-reference/  官方 Go 实现，仅作协议参考
```

## 构建

依赖 C99 编译器与 CMake ≥ 3.16。首次克隆后需要拉取 submodule：

```sh
git submodule update --init --recursive
```

CMake：

```sh
cmake -S . -B build
cmake --build build
```

MinGW Makefile：

```sh
make
make test
```

Windows 下需链接 `ws2_32`（CMake 与 Makefile 均已处理）。

## 运行示例

```sh
# 终端 1：TCP echo 服务端，默认 tcp://127.0.0.1:9000
./build/yamux_echo

# 终端 2：打开 3 条不同优先级的流并回显
./build/yamux_client
```

WebSocket：

```sh
# 终端 1：服务端监听 ws://127.0.0.1:9001，路径 /yamux
./build/yamux_ws_echo

# 终端 2
./build/yamux_ws_client
```

两者均接受一个可选的 URL 参数，例如 `./build/yamux_client tcp://10.0.0.5:9000`。

## 快速上手

服务端（TCP）：

```c
static void on_net(struct mg_connection *c, int ev, void *ed) {
  if (ev == MG_EV_ACCEPT) {
    struct yamux_config cfg;
    yamux_config_init(&cfg);
    cfg.is_client = false;              /* 服务端使用偶数 StreamID */
    yamux_attach(c, &cfg, on_yamux_event, NULL);
  }
}
mg_listen(&mgr, "tcp://0.0.0.0:9000", on_net, NULL);
```

客户端：

```c
struct yamux_config cfg;
yamux_config_init(&cfg);                /* 默认 is_client = true */
c = yamux_connect(&mgr, "tcp://127.0.0.1:9000", &cfg,
                  on_yamux_event, NULL, NULL, NULL);
/* 在 MG_EV_CONNECT 中打开流 */
st = yamux_open_stream(yamux_session_from_conn(c), 0, user_data);
size_t n;
yamux_stream_write(st, "hello", 5, &n);
/* 在 YAMUX_EV_STREAM_DATA 中调用 yamux_stream_read() */
yamux_stream_close(st);
```

WebSocket 服务端（在 `MG_EV_HTTP_MSG` 中升级）：

```c
struct yamux_config cfg;
yamux_config_init(&cfg);
cfg.is_client = false;
cfg.transport = YAMUX_TRANSPORT_WEBSOCKET;
cfg.ws_subprotocol = "yamux";
yamux_ws_upgrade(c, hm, &cfg, on_yamux_event, NULL);
```

WebSocket 客户端：

```c
cfg.transport = YAMUX_TRANSPORT_WEBSOCKET;
cfg.ws_subprotocol = "yamux";
yamux_connect(&mgr, "ws://127.0.0.1:9001/yamux", &cfg,
              on_yamux_event, NULL, on_net, NULL);
```

统一事件回调签名：

```c
void on_yamux_event(struct yamux_session *s, int ev,
                    const struct yamux_event_data *ed, void *user_data);
```

## API 速查

完整定义与注释见 [include/yamux.h](include/yamux.h)。

### 会话

| 函数 | 说明 |
|---|---|
| `yamux_config_init(cfg)` | 填充默认配置 |
| `yamux_attach(c, cfg, handler, ud)` | 挂载到已有 TCP 连接（替换并链式调用 `c->pfn`） |
| `yamux_ws_upgrade(c, hm, cfg, handler, ud)` | WebSocket 服务端握手并挂载会话 |
| `yamux_connect(mgr, url, cfg, handler, ud, net_fn, net_ud)` | 客户端便捷连接，按 `cfg->transport` 选择 TCP/WS |
| `yamux_detach(s)` | 卸载会话但不关闭底层连接 |
| `yamux_session_from_conn(c)` / `yamux_session_conn(s)` | 连接与会话互查 |
| `yamux_session_transport(s)` | 查询当前承载类型 |
| `yamux_ping(s, &id)` | 主动发送心跳 |
| `yamux_goaway(s, code, close_conn)` | 优雅下线 |
| `yamux_session_close(s)` / `yamux_session_is_closed(s)` | 关闭 / 查询会话 |
| `yamux_session_num_streams(s)` | 当前流数量 |

### 流

| 函数 | 说明 |
|---|---|
| `yamux_open_stream(s, priority, ud)` | 打开流，优先级 0..3 |
| `yamux_accept_stream(s)` | 从入站队列取出流并回 SYN+ACK |
| `yamux_stream_read(st, buf, len, &n)` | 读取数据，非阻塞 |
| `yamux_stream_write(st, buf, len, &n)` | 写入数据，可能短写入，见返回码 |
| `yamux_stream_close(st)` | 半关闭，待发数据排空后附 FIN |
| `yamux_stream_reset(st)` | 发送 RST 并立即回收 |
| `yamux_stream_writable(st)` / `readable(st)` / `pending(st)` | 可写 / 可读 / 待发字节数 |
| `yamux_stream_id(st)` / `state(st)` / `priority(st)` | 流属性查询 |
| `yamux_stream_set_user_data(st, ud)` / `user_data(st)` | 应用数据存取 |

### 帧编解码与工具

| 函数 | 说明 |
|---|---|
| `yamux_header_encode/decode` | 12 字节帧头编解码 |
| `yamux_frame_encode` / `yamux_frame_decode` / `yamux_frame_size` | 整帧编解码；`decode` 返回 1 完整、0 需更多字节、-1 非法 |
| `yamux_error_str` / `yamux_state_str` / `yamux_event_str` / `yamux_transport_str` | 枚举转字符串 |

### 返回码

`YAMUX_OK`、`YAMUX_ERR_INVALID`、`YAMUX_ERR_NO_MEMORY`、`YAMUX_ERR_CLOSED`、`YAMUX_ERR_NO_WINDOW`、`YAMUX_ERR_BUSY`、`YAMUX_ERR_PROTOCOL`、`YAMUX_ERR_TIMEOUT`、`YAMUX_ERR_GOAWAY`、`YAMUX_ERR_TRANSPORT`。

写操作返回 `YAMUX_ERR_NO_WINDOW` 表示对端额度耗尽，`YAMUX_ERR_BUSY` 表示本地队列已满；等待 `YAMUX_EV_WINDOW_UPDATE` / `YAMUX_EV_WRITABLE` 后重试。

## 事件

| 事件 | 触发时机 |
|---|---|
| `YAMUX_EV_STREAM_ACCEPTED` | 收到远端 SYN，需调用 `yamux_accept_stream()` |
| `YAMUX_EV_STREAM_OPENED` | 主动打开的流收到 ACK |
| `YAMUX_EV_STREAM_DATA` | 有新数据可读 |
| `YAMUX_EV_STREAM_EOF` | 收到远端 FIN，入站方向结束 |
| `YAMUX_EV_STREAM_CLOSED` | 双向结束，流指针即将失效 |
| `YAMUX_EV_STREAM_RESET` | 收到 RST，流指针即将失效 |
| `YAMUX_EV_WINDOW_UPDATE` | 对端增加了我方发送额度 |
| `YAMUX_EV_PING` | 收到心跳响应，可读取 RTT |
| `YAMUX_EV_GOAWAY` | 本地发出或远端发来 GOAWAY |
| `YAMUX_EV_BACKPRESSURE` | 本地发送队列达到高水位 |
| `YAMUX_EV_WRITABLE` | 本地发送队列回落到低水位 |
| `YAMUX_EV_ERROR` | 协议错误或传输层错误 |
| `YAMUX_EV_TRANSPORT_READY` | TCP 挂载完成或 WS 收到 101，可开始收发帧 |

`YAMUX_EV_STREAM_CLOSED` / `YAMUX_EV_STREAM_RESET` 之后 `ed->stream` 立即失效，不得再使用。

## 主要配置项

| 字段 | 默认 | 说明 |
|---|---|---|
| `is_client` | `true`（初始化后） | 客户端用奇流号，服务端用偶流号 |
| `transport` | `YAMUX_TRANSPORT_TCP` | 必须显式设置为 TCP 或 WebSocket，不做自动探测 |
| `ws_subprotocol` | `NULL` | 可选子协议，如 `"yamux"` |
| `auto_reconnect` | `false` | 异常断开后自动重连，仅客户端 |
| `reconnect_min_ms` / `reconnect_max_ms` | 500 / 5000 | 重连指数退避区间 |
| `initial_window` / `max_window` | 256 KB | 对端初始额度 / 本端最大接收窗口 |
| `accept_backlog` | 见默认值 | 等待应用 accept 的入站流上限 |
| `keepalive_ms` / `keepalive_timeout_ms` | 0 / 见默认值 | 心跳周期（0 关闭）与应答超时 |
| `stream_open_timeout_ms` | 见默认值 | SYN 未 ACK 的超时，0 关闭 |
| `stream_close_timeout_ms` | 见默认值 | 等待对端 FIN 的超时，超时发 RST |
| `max_frame_size` | 256 KB | 入站 DATA 帧上限，不小于 `max_window` |
| `stream_tx_high_water` / `low_water` | 见默认值 | 单流背压水位 |
| `conn_tx_high_water` / `low_water` | 见默认值 | 连接级背压水位，控制 socket 读取暂停 |

## 测试

```sh
cmake --build build
ctest --test-dir build --output-on-failure
```

- `test_yamux`：帧编解码单测 + TCP 3 流 × 300 KB 回显 + 心跳。
- `test_yamux_ws`：WebSocket Upgrade + 2 流 × 300 KB 回显 + 窗口更新 + 半关闭。

## 已知边界

- 单线程模型，不提供跨线程锁；跨线程操作需通过 `mg_wakeup()` 投递到事件循环线程。
- 自动重连只重建传输与会话，不恢复旧流，需在 `YAMUX_EV_TRANSPORT_READY` 中重建业务流。
- WebSocket 发送固定使用 BINARY 操作码，接收同时接受 BINARY 与 TEXT。
- StreamID 使用 31 位空间，耗尽后 `yamux_open_stream()` 返回 `NULL`。
- 回调内不得阻塞，应采用“读走数据 / 等窗口事件后继续写”的模式。

设计细节、状态机与调度策略请参阅 [DESIGN.md](DESIGN.md)。
