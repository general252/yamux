/* 内部数据结构与模块间函数，不对外暴露。
 * 所有字段只在 mg_mgr_poll() 所在线程访问，因此无需加锁。 */
#ifndef YAMUX_INTERNAL_H
#define YAMUX_INTERNAL_H

#include "mongoose.h"
#include "yamux.h"

/* 单条逻辑流的运行时状态。 */
struct yamux_stream {
  uint32_t id;           /* 流编号，客户端奇数、服务端偶数 */
  int state;             /* yamux_stream_state 之一 */
  uint8_t priority;      /* 0..3，调度时数值越小越优先 */
  uint32_t recv_window;  /* 本端授予对端的接收额度 */
  uint32_t send_window;  /* 对端授予本端的发送额度，入队时即预留 */
  struct mg_iobuf rx;    /* 已解帧、等待应用读取的字节 */
  struct mg_iobuf tx;    /* 等待封装成 DATA 帧的字节 */
  bool local_fin;        /* 本端已发出 FIN */
  bool remote_fin;       /* 对端已发出 FIN */
  bool close_after_tx;   /* 待发数据排空后再补发 FIN */
  bool queued_for_accept;/* 仍在 accept 队列中，尚未交给应用 */
  bool backpressured;    /* 是否已派发过背压事件，用于边沿触发 */
  uint64_t close_deadline_ms; /* 等待对端 FIN 的截止时间，0 表示未设置 */
  uint64_t created_ms;   /* 创建时间，用于 SYN ACK 超时 */
  void *user_data;       /* 应用私有数据 */
  struct yamux_session *s;
  struct yamux_stream *next;        /* 会话流链表 */
  struct yamux_stream *accept_next; /* 入站 accept 队列 */
};

/* WebSocket 适配上下文。WS 不能替换 Mongoose 的 mg_ws_cb（pfn），
 * 因此改为接管 c->fn，并把应用原有的网络回调保存在这里。 */
struct yx_ws_ctx {
  struct yamux_session *s;
  mg_event_handler_t prev_fn;
  void *prev_fn_data;
};

/* 自动重连所需的完整连接参数，独立于会话存在。 */
struct yx_reconnect {
  struct mg_mgr *mgr;
  char *url;                       /* 复制后的 URL */
  char *ws_subprotocol;            /* 复制后的子协议，避免依赖调用方内存 */
  struct yamux_config cfg;         /* 生效配置，包含传输类型 */
  yamux_event_handler handler;
  void *user_data;
  void (*net_fn)(struct mg_connection *, int, void *);
  void *net_user_data;
  uint32_t attempt;                /* 已连续失败次数，用于指数退避 */
};

/* 会话状态：一条底层 Mongoose 连接对应一个会话。 */
struct yamux_session {
  struct mg_connection *c; /* 底层 TCP/TLS 或 WebSocket 连接 */
  struct yamux_config cfg; /* 生效配置（已做边界修正） */
  yamux_event_handler handler;
  void *user_data;
  mg_event_handler_t prev_pfn; /* 挂载前的网络事件处理器 */
  void *prev_pfn_data;
  struct yx_ws_ctx *ws_ctx;    /* 仅 WS 使用，指向 c->fn_data */

  struct mg_iobuf frame_rx; /* 跨多次读取拼接的半帧缓冲 */
  struct mg_iobuf tx_pending; /* WS 握手完成前暂存的控制帧 */
  struct yamux_stream *streams;
  struct yamux_stream *accept_head;
  struct yamux_stream *accept_tail;
  uint16_t accept_count; /* 队列中未被 accept 的流数量 */

  uint32_t next_stream_id; /* 本地下次分配的流号，步长为 2 */
  uint32_t next_ping_id;
  uint32_t ping_id_inflight; /* 0 表示当前没有待应答的心跳 */
  uint64_t ping_sent_ms;

  uint64_t keepalive_expire; /* 下一次心跳到期时间 */
  uint64_t ping_deadline;    /* 当前心跳的应答截止时间 */

  bool local_goaway;  /* 本端已发出 GOAWAY，不再创建流 */
  bool remote_goaway; /* 对端已发出 GOAWAY，不再创建流 */
  bool closed;        /* 会话已终止，不再处理入站帧 */
  bool detaching;     /* 正在卸载，避免重复释放 */
  bool transport_ready; /* TCP 已连接或 WS 已收到 101，可收发 yamux 帧 */
  bool suppress_reconnect; /* 应用主动关闭时不触发自动重连 */
  int last_error;
  uint8_t rr[YAMUX_PRIO_COUNT]; /* 每个优先级独立的轮转游标 */
  struct yx_reconnect *reconnect; /* 由 yamux_connect() 保存，用于自动重连 */
  uint32_t reconnect_attempt;     /* 当前连续失败次数，连接成功后清零 */
};

/* Mongoose 连接事件入口，由 yamux_attach() 安装为 c->pfn。 */
void yx_conn_handler(struct mg_connection *c, int ev, void *ev_data);

/* 传输无关的发送/接收桥接：TCP 直接读写字节流，WS 读写二进制消息。 */
int yx_send_bytes(struct yamux_session *s, const void *buf, size_t len);
void yx_read_bytes(struct yamux_session *s, const uint8_t *buf, size_t len);

/* 统一派发事件给应用回调。 */
void yx_emit(struct yamux_session *s, int ev, struct yamux_stream *st,
             const uint8_t *data, size_t len, uint32_t code, uint32_t ping_id,
             uint32_t rtt_ms);
/* 发送 Length 字段携带控制值且无载荷的帧，例如 SYN、FIN、RST、GOAWAY。 */
int yx_send_value_frame(struct yamux_session *s, uint8_t type, uint16_t flags,
                        uint32_t stream_id, uint32_t value);
/* 按流号查找活跃流，找不到返回 NULL。 */
struct yamux_stream *yx_find_stream(struct yamux_session *s, uint32_t id);
/* 处理一个完整帧，包括建流、状态迁移、流控更新与错误判定。 */
int yx_process_frame(struct yamux_session *s, const struct yamux_header *h,
                     const uint8_t *payload);
/* 按优先级与轮转顺序把各流待发数据封装成帧写入连接发送缓冲。 */
void yx_flush(struct yamux_session *s);
/* 根据发送缓冲水位更新连接与流的背压状态，并派发边沿事件。 */
void yx_update_backpressure(struct yamux_session *s);
/* 读取应用数据后计算窗口增量，达到阈值时发送 WINDOW_UPDATE。 */
void yx_maybe_window_update(struct yamux_stream *st);
/* 从会话链表和 accept 队列移除流，派发终止事件并释放内存。 */
void yx_remove_stream(struct yamux_stream *st, int final_event);
/* 统一故障入口：派发错误事件、发送 GOAWAY 并排空连接。 */
void yx_fail(struct yamux_session *s, int err, uint32_t code,
             const char *message);
/* 事件循环每次轮询时调用：刷新发送、更新背压、检查心跳与超时。 */
void yx_tick(struct yamux_session *s, uint64_t now);

#endif /* YAMUX_INTERNAL_H */
