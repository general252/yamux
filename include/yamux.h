/* 面向 Mongoose 事件驱动 I/O 的 yamux 多路复用库。
 * 协议与 hashicorp/yamux v0 兼容，帧头固定为 12 字节大端序。
 * 本头文件只声明公开 API；内部状态与调度逻辑位于 src/ 目录。 */
#ifndef YAMUX_H
#define YAMUX_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

struct mg_connection;
struct mg_http_message;
struct mg_mgr;
struct yamux_session;
struct yamux_stream;

#define YAMUX_VERSION 0
#define YAMUX_HEADER_SIZE 12u
#define YAMUX_DEFAULT_WINDOW (256u * 1024u)
#define YAMUX_MIN_WINDOW (256u * 1024u)
#define YAMUX_MAX_STREAMS 0x7ffffffeu

/* 帧类型，取自 yamux 协议规范。Length 字段的含义随类型而变：
 * DATA 表示载荷字节数，WINDOW_UPDATE 表示窗口增量，
 * PING 表示标识符，GOAWAY 表示错误码。 */
enum yamux_frame_type {
  YAMUX_FRAME_DATA = 0,
  YAMUX_FRAME_WINDOW_UPDATE = 1,
  YAMUX_FRAME_PING = 2,
  YAMUX_FRAME_GOAWAY = 3
};

/* 帧标志位。SYN/ACK/FIN/RST 可以附着在 DATA 或 WINDOW_UPDATE 帧上，
 * 用于完成流的建立、确认、半关闭和硬复位。 */
enum yamux_flag {
  YAMUX_FLAG_SYN = 0x1,
  YAMUX_FLAG_ACK = 0x2,
  YAMUX_FLAG_FIN = 0x4,
  YAMUX_FLAG_RST = 0x8
};

/* GOAWAY 错误码，存放在 GOAWAY 帧的 Length 字段中。 */
enum yamux_goaway_code {
  YAMUX_GOAWAY_NORMAL = 0,
  YAMUX_GOAWAY_PROTOCOL_ERROR = 1,
  YAMUX_GOAWAY_INTERNAL_ERROR = 2
};

/* 底层传输类型，必须由配置显式指定，默认 TCP 保持向后兼容。
 * TCP 直接使用字节流；WebSocket 把每个 yamux 帧封装为二进制消息。 */
enum yamux_transport {
  YAMUX_TRANSPORT_TCP = 0,
  YAMUX_TRANSPORT_WEBSOCKET
};

/* 流生命周期状态，与 hashicorp/yamux 保持一致。
 * 本地与对端各自可独立发送 FIN，因此存在两个半关闭状态。 */
enum yamux_stream_state {
  YAMUX_STREAM_INIT = 0,
  YAMUX_STREAM_SYN_SENT,
  YAMUX_STREAM_SYN_RECEIVED,
  YAMUX_STREAM_ESTABLISHED,
  YAMUX_STREAM_LOCAL_CLOSED,
  YAMUX_STREAM_REMOTE_CLOSED,
  YAMUX_STREAM_CLOSED,
  YAMUX_STREAM_RESET
};

/* API 返回码。写操作可能只写入部分字节，这是流控下的正常行为。 */
enum yamux_error {
  YAMUX_OK = 0,
  YAMUX_ERR_INVALID = -1,
  YAMUX_ERR_NO_MEMORY = -2,
  YAMUX_ERR_CLOSED = -3,
  YAMUX_ERR_NO_WINDOW = -4,
  YAMUX_ERR_BUSY = -5,
  YAMUX_ERR_PROTOCOL = -6,
  YAMUX_ERR_TIMEOUT = -7,
  YAMUX_ERR_GOAWAY = -8,
  YAMUX_ERR_TRANSPORT = -9 /* WebSocket 握手、关闭帧或底层传输故障 */
};

/* 投递给事件回调的事件类型。收到 CLOSED/RESET 后不得再使用 ed->stream。 */
enum yamux_event {
  YAMUX_EV_STREAM_ACCEPTED = 0, /* 收到远端 SYN，需调用 yamux_accept_stream() */
  YAMUX_EV_STREAM_OPENED,       /* 主动打开的流收到 ACK */
  YAMUX_EV_STREAM_DATA,         /* 有新数据，需调用 yamux_stream_read() */
  YAMUX_EV_STREAM_EOF,          /* 收到远端 FIN，入站方向结束 */
  YAMUX_EV_STREAM_CLOSED,       /* 双向结束，流指针即将失效 */
  YAMUX_EV_STREAM_RESET,        /* 收到 RST，流指针即将失效 */
  YAMUX_EV_WINDOW_UPDATE,       /* 对端增加了我方发送额度 */
  YAMUX_EV_PING,                /* 收到心跳响应，可读取 RTT */
  YAMUX_EV_GOAWAY,              /* 本地发出或远端发来 GOAWAY */
  YAMUX_EV_BACKPRESSURE,        /* 本地发送队列达到高水位 */
  YAMUX_EV_WRITABLE,            /* 本地发送队列回落到低水位 */
  YAMUX_EV_ERROR,               /* 协议错误或传输层错误 */
  YAMUX_EV_TRANSPORT_READY      /* TCP 挂载完成或 WS 收到 101，可开始收发帧 */
};

/* 优先级共 4 级，0 最高；同级流按轮转顺序发送，避免大流独占带宽。 */
#define YAMUX_PRIO_COUNT 4u

/* 12 字节帧头，字段均按网络字节序编码。 */
struct yamux_header {
  uint8_t version;      /* 协议版本，当前为 0 */
  uint8_t type;         /* 帧类型 */
  uint16_t flags;       /* SYN/ACK/FIN/RST 组合 */
  uint32_t stream_id;   /* 流编号，0 表示会话级帧 */
  uint32_t length;      /* 载荷长度或控制值，含义由 type 决定 */
};

/* 事件附带的临时数据。data 只在 DATA 事件回调期间有效。 */
struct yamux_event_data {
  struct yamux_stream *stream; /* 会话级事件为 NULL */
  const uint8_t *data;         /* DATA 事件的载荷起始地址 */
  size_t len;                  /* DATA 载荷长度，或错误文本长度 */
  uint32_t code;               /* GOAWAY 码或错误码 */
  uint32_t ping_id;            /* 心跳标识符 */
  uint32_t rtt_ms;             /* 心跳往返时延 */
};

/* 统一事件回调签名。所有回调都在 mg_mgr_poll() 所在线程执行。 */
typedef void (*yamux_event_handler)(struct yamux_session *s, int ev,
                                    const struct yamux_event_data *ed,
                                    void *user_data);

/* 会话配置。所有字节阈值均为“预留额度”，不是对端窗口大小。 */
struct yamux_config {
  bool is_client;                     /* 客户端使用奇流号，服务端使用偶流号 */
  int transport;                      /* 显式选择 TCP 或 WebSocket，默认 TCP */
  const char *ws_subprotocol;         /* 可选 WebSocket 子协议，如 "yamux" */
  bool auto_reconnect;                /* 连接异常断开后是否自动重连，默认关闭 */
  uint32_t reconnect_min_ms;          /* 重连退避下限，默认 500 ms */
  uint32_t reconnect_max_ms;          /* 重连退避上限，默认 5000 ms */
  uint32_t initial_window;            /* 对端初始额度，默认 256 KB */
  uint32_t max_window;                /* 本端可通告的最大接收窗口 */
  uint16_t accept_backlog;            /* 等待应用 accept 的入站流上限 */
  uint32_t keepalive_ms;              /* 心跳周期，0 表示关闭 */
  uint32_t keepalive_timeout_ms;      /* 心跳应答超时，超过则判定连接故障 */
  uint32_t stream_open_timeout_ms;    /* 等待 SYN 的 ACK 超时，0 表示关闭 */
  uint32_t stream_close_timeout_ms;   /* 等待对端 FIN 的超时，超时发 RST */
  uint32_t max_frame_size;            /* 入站 DATA 帧最大长度 */
  uint32_t stream_tx_high_water;      /* 单流待发字节高水位，触发背压 */
  uint32_t stream_tx_low_water;       /* 单流待发字节低水位，恢复可写 */
  uint32_t conn_tx_high_water;        /* 连接发送缓冲高水位，暂停 socket 读 */
  uint32_t conn_tx_low_water;         /* 连接发送缓冲低水位，恢复 socket 读 */
};

/* --------------------------------------------------------------------------
 * 帧编解码：纯函数，不依赖 Mongoose，便于单测或接入其他传输层。
 * -------------------------------------------------------------------------- */

void yamux_config_init(struct yamux_config *cfg);
void yamux_header_encode(uint8_t dst[YAMUX_HEADER_SIZE], uint8_t type,
                         uint16_t flags, uint32_t stream_id, uint32_t length);
int yamux_header_decode(const uint8_t src[YAMUX_HEADER_SIZE],
                        struct yamux_header *h);
size_t yamux_frame_encode(uint8_t *dst, size_t dst_len,
                          const struct yamux_header *h, const void *payload);
size_t yamux_frame_size(const struct yamux_header *h);
/* 返回 1 表示缓冲区内已有完整帧，0 表示还需要更多字节，-1 表示帧头非法。
 * *payload 指向 src 内部，调用方不得在会话使用期间改动该缓冲区。 */
int yamux_frame_decode(const uint8_t *src, size_t len,
                       struct yamux_header *h, const uint8_t **payload);

/* --------------------------------------------------------------------------
 * 会话生命周期与 Mongoose 集成。
 * -------------------------------------------------------------------------- */

/* 把会话挂到已有 TCP 连接上：库会替换 c->pfn 并链式调用原处理器。
 * 重复调用返回同一会话；所有 API 必须在 mg_mgr_poll() 线程中调用。 */
struct yamux_session *yamux_attach(struct mg_connection *c,
                                   const struct yamux_config *cfg,
                                   yamux_event_handler handler, void *user_data);

/* WebSocket 服务端：在 MG_EV_HTTP_MSG 中先校验路径，再调用本函数完成握手
 * 并在同一连接上挂载会话。内部会调用 mg_ws_upgrade()，因此不要再手工升级。
 * cfg->transport 必须为 YAMUX_TRANSPORT_WEBSOCKET；返回 NULL 表示升级失败。 */
struct yamux_session *yamux_ws_upgrade(struct mg_connection *c,
                                       struct mg_http_message *hm,
                                       const struct yamux_config *cfg,
                                       yamux_event_handler handler,
                                       void *user_data);

/* 卸载会话但不关闭底层连接；所有流立即失效，不会派发关闭事件。 */
void yamux_detach(struct yamux_session *s);
struct mg_connection *yamux_session_conn(const struct yamux_session *s);
struct yamux_session *yamux_session_from_conn(const struct mg_connection *c);

/* 客户端便捷函数：按 cfg->transport 选择 mg_connect() 或 mg_ws_connect()。
 * TCP 用 tcp://；WebSocket 用 ws:// 或 wss://。DNS/连接/WS 事件均转发给 net_fn；
 * 为 NULL 时使用默认日志处理器。URL 会被保存用于自动重连。 */
struct mg_connection *yamux_connect(struct mg_mgr *mgr, const char *url,
                                    const struct yamux_config *cfg,
                                    yamux_event_handler handler, void *user_data,
                                    void (*net_fn)(struct mg_connection *, int,
                                                   void *),
                                    void *net_user_data);

/* 查询当前会话使用的传输类型，返回 yamux_transport 枚举值。 */
int yamux_session_transport(const struct yamux_session *s);
/* 把传输类型或事件、错误值转换为便于打印的英文字符串。 */
const char *yamux_transport_str(int transport);

/* --------------------------------------------------------------------------
 * 流 API：全部非阻塞，且必须在 mg_mgr_poll() 线程中调用。
 * -------------------------------------------------------------------------- */

/* 分配奇/偶流号并发送 SYN 帧；priority 为 0..3，数值越小优先级越高。 */
struct yamux_stream *yamux_open_stream(struct yamux_session *s,
                                       uint8_t priority, void *user_data);
/* 从入站队列取出一个流，并发送 SYN+ACK 完成握手。 */
struct yamux_stream *yamux_accept_stream(struct yamux_session *s);
void yamux_stream_set_user_data(struct yamux_stream *st, void *user_data);
void *yamux_stream_user_data(const struct yamux_stream *st);
uint32_t yamux_stream_id(const struct yamux_stream *st);
int yamux_stream_state(const struct yamux_stream *st);
uint8_t yamux_stream_priority(const struct yamux_stream *st);
/* 返回仍在本地待发的字节数。 */
size_t yamux_stream_pending(const struct yamux_stream *st);
/* 返回应用可立即读取的字节数。 */
size_t yamux_stream_readable(const struct yamux_stream *st);
/* 返回受本端队列高水位和对端发送窗口共同限制的可写字节数。 */
size_t yamux_stream_writable(const struct yamux_stream *st);

/* 尽可能多地读写，实际字节数写入 *n。写操作可能返回短写入，
 * YAMUX_ERR_NO_WINDOW 表示对端额度耗尽，YAMUX_ERR_BUSY 表示本地队列已满；
 * 等待 WINDOW_UPDATE 或 WRITABLE 事件后重试即可。 */
int yamux_stream_read(struct yamux_stream *st, void *buf, size_t len, size_t *n);
int yamux_stream_write(struct yamux_stream *st, const void *buf, size_t len,
                       size_t *n);
/* 半关闭：待发数据排空后携带 FIN；若对端已 FIN，则立即补发 FIN 并回收流。 */
int yamux_stream_close(struct yamux_stream *st);
/* 硬关闭：发送 RST 并立即回收流。 */
int yamux_stream_reset(struct yamux_stream *st);

/* 会话控制：主动心跳、优雅下线、查询状态。 */
int yamux_ping(struct yamux_session *s, uint32_t *ping_id);
int yamux_goaway(struct yamux_session *s, uint32_t code, bool close_conn);
int yamux_session_close(struct yamux_session *s);
bool yamux_session_is_closed(const struct yamux_session *s);
size_t yamux_session_num_streams(const struct yamux_session *s);

/* 把错误码、状态值和事件值转换为便于打印的英文字符串。 */
const char *yamux_error_str(int err);
const char *yamux_state_str(int state);
const char *yamux_event_str(int ev);

#ifdef __cplusplus
}
#endif
#endif /* YAMUX_H */
