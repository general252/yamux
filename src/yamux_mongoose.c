/* Mongoose 适配层：同时支持 TCP 字节流与 WebSocket 二进制消息。
 * TCP 通过替换 c->pfn 拦截原始字节；WS 保留 mg_ws_cb，改为接管 c->fn，
 * 两种传输最终都进入同一套 yamux 帧处理与会话状态机。 */
#include "yamux_internal.h"

#include <stdio.h>
#include <string.h>

/* 复制 URL，供自动重连独立持有，避免依赖调用方传入的临时字符串。 */
static char *yx_strdup(const char *src) {
  size_t n;
  char *dst;
  if (src == NULL) return NULL;
  n = strlen(src) + 1;
  dst = (char *) mg_calloc(1, n);
  if (dst != NULL) memcpy(dst, src, n);
  return dst;
}

/* 连接关闭或会话卸载时释放所有残留流。
 * final_event 非 0 时会先向应用派发终止事件，使资源可被正确回收。 */
static void yx_free_all_streams(struct yamux_session *s, int final_event) {
  struct yamux_stream *st, *next;
  for (st = s->streams; st != NULL; st = next) {
    next = st->next;
    if (final_event != 0) {
      if (final_event == YAMUX_EV_STREAM_CLOSED) st->state = YAMUX_STREAM_CLOSED;
      yx_emit(s, final_event, st, NULL, 0, 0, 0, 0);
    }
    mg_iobuf_free(&st->rx);
    mg_iobuf_free(&st->tx);
    mg_free(st);
  }
  s->streams = NULL;
  s->accept_head = NULL;
  s->accept_tail = NULL;
  s->accept_count = 0;
}

/* 把配置项收敛到合法范围，两种传输共用同一套规则。 */
static struct yamux_config yx_normalize_config(const struct yamux_config *cfg) {
  struct yamux_config local;
  if (cfg == NULL) {
    yamux_config_init(&local);
  } else {
    local = *cfg;
  }
  if (local.transport != YAMUX_TRANSPORT_WEBSOCKET)
    local.transport = YAMUX_TRANSPORT_TCP;
  if (local.accept_backlog == 0) local.accept_backlog = 64;
  if (local.initial_window < YAMUX_MIN_WINDOW)
    local.initial_window = YAMUX_MIN_WINDOW;
  if (local.max_window < local.initial_window)
    local.max_window = local.initial_window;
  if (local.max_frame_size == 0) local.max_frame_size = YAMUX_DEFAULT_WINDOW;
  if (local.max_frame_size < local.max_window)
    local.max_frame_size = local.max_window;
  if (local.conn_tx_high_water == 0)
    local.conn_tx_high_water = 1024u * 1024u;
  if (local.conn_tx_low_water >= local.conn_tx_high_water)
    local.conn_tx_low_water = local.conn_tx_high_water / 4;
  if (local.stream_tx_high_water == 0)
    local.stream_tx_high_water = local.max_window;
  if (local.stream_tx_low_water >= local.stream_tx_high_water)
    local.stream_tx_low_water = local.stream_tx_high_water / 4;
  if (local.reconnect_min_ms == 0) local.reconnect_min_ms = 500;
  if (local.reconnect_max_ms < local.reconnect_min_ms)
    local.reconnect_max_ms = local.reconnect_min_ms;
  return local;
}

/* 分配并初始化会话骨架，不安装任何事件钩子。 */
static struct yamux_session *yx_session_new(struct mg_connection *c,
                                            const struct yamux_config *cfg,
                                            yamux_event_handler handler,
                                            void *user_data) {
  struct yamux_session *s;
  struct yamux_config local = yx_normalize_config(cfg);
  s = (struct yamux_session *) mg_calloc(1, sizeof(*s));
  if (s == NULL) return NULL;
  if (!mg_iobuf_init(&s->frame_rx, 0, 512) ||
      !mg_iobuf_init(&s->tx_pending, 0, 512)) {
    mg_iobuf_free(&s->frame_rx);
    mg_iobuf_free(&s->tx_pending);
    mg_free(s);
    return NULL;
  }
  s->c = c;
  s->cfg = local;
  s->handler = handler;
  s->user_data = user_data;
  s->next_stream_id = local.is_client ? 1 : 2; /* 客户端奇、服务端偶 */
  /* TCP 建链时即可收发；WS 必须等 101 响应，由 yx_ws_fn 标记就绪。 */
  s->transport_ready = local.transport == YAMUX_TRANSPORT_TCP;
  return s;
}

/* 把一段已经解帧的连续字节流喂给 yamux 重组器。
 * TCP 传入 c->recv 的内容，WS 传入 MG_EV_WS_MSG 的消息切片。 */
void yx_read_bytes(struct yamux_session *s, const uint8_t *buf, size_t len) {
  struct yamux_header h;
  const uint8_t *payload;
  int rc;

  if (s == NULL || s->closed) return;
  if (len > 0) {
    if (mg_iobuf_add(&s->frame_rx, s->frame_rx.len, buf, len) == 0) {
      yx_fail(s, YAMUX_ERR_NO_MEMORY, YAMUX_GOAWAY_INTERNAL_ERROR,
              "receive buffer oom");
      if (s->c != NULL) s->c->is_closing = 1;
      return;
    }
  }

  while (s->frame_rx.len > 0 && !s->closed) {
    size_t total;
    rc = yamux_frame_decode(s->frame_rx.buf, s->frame_rx.len, &h, &payload);
    if (rc < 0) {
      yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
              "invalid yamux header");
      mg_iobuf_del(&s->frame_rx, 0, s->frame_rx.len);
      break;
    }
    if (rc == 0) break; /* 帧不完整，等待后续数据 */
    if (h.type == YAMUX_FRAME_DATA && h.length > s->cfg.max_frame_size) {
      yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
              "frame too large");
      mg_iobuf_del(&s->frame_rx, 0, s->frame_rx.len);
      break;
    }
    total = yamux_frame_size(&h);
    yx_process_frame(s, &h, payload);
    mg_iobuf_del(&s->frame_rx, 0, total);
  }
  yx_flush(s);
  yx_update_backpressure(s);
}

/* 传输无关的发送桥接：TCP 直接写字节流，WS 封装为二进制消息。
 * WS 握手前控制帧先暂存，TRANSPORT_READY 到达后由 yx_flush 统一发出。 */
int yx_send_bytes(struct yamux_session *s, const void *buf, size_t len) {
  struct mg_connection *c;
  if (s == NULL || buf == NULL || len == 0) return YAMUX_OK;
  c = s->c;
  if (s->closed || c == NULL || c->is_closing) return YAMUX_ERR_CLOSED;
  if (!s->transport_ready) {
    if (mg_iobuf_add(&s->tx_pending, s->tx_pending.len, buf, len) == 0)
      return YAMUX_ERR_NO_MEMORY;
    return YAMUX_OK;
  }
  if (s->cfg.transport == YAMUX_TRANSPORT_WEBSOCKET) {
    if (!c->is_websocket) return YAMUX_ERR_TRANSPORT;
    /* yamux 帧是任意二进制数据，必须使用 BINARY 操作码。 */
    if (mg_ws_send(c, buf, len, WEBSOCKET_OP_BINARY) < len)
      return YAMUX_ERR_NO_MEMORY;
  } else if (!mg_send(c, buf, len)) {
    return YAMUX_ERR_NO_MEMORY;
  }
  return YAMUX_OK;
}

/* 两种传输共用的事件分支：发送刷新、定时检查与错误上报。 */
static bool yx_common_event(struct yamux_session *s,
                            struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_WRITE) {
    yx_flush(s);
    yx_update_backpressure(s);
    return true;
  }
  if (ev == MG_EV_POLL) {
    uint64_t now = ev_data != NULL ? *(uint64_t *) ev_data : mg_millis();
    yx_tick(s, now);
    return true;
  }
  if (ev == MG_EV_ERROR) {
    if (!s->closed) {
      s->last_error = YAMUX_ERR_TRANSPORT;
      s->closed = true;
      yx_emit(s, YAMUX_EV_ERROR, NULL, (const uint8_t *) ev_data,
              ev_data != NULL ? strlen((const char *) ev_data) : 0,
              (uint32_t) YAMUX_ERR_TRANSPORT, 0, 0);
    }
    return true;
  }
  (void) c;
  return false;
}

/* 释放重连描述块。 */
static void yx_free_reconnect(struct yx_reconnect *rc) {
  if (rc == NULL) return;
  mg_free(rc->url);
  mg_free(rc->ws_subprotocol);
  mg_free(rc);
}

/* 计算指数退避：min_ms * 2^attempt，上限由 max_ms 限定。 */
static uint32_t yx_reconnect_delay(const struct yx_reconnect *rc) {
  uint32_t delay = rc->cfg.reconnect_min_ms;
  uint32_t i;
  for (i = 0; i < rc->attempt && delay < rc->cfg.reconnect_max_ms; i++) {
    if (delay > rc->cfg.reconnect_max_ms / 2) {
      delay = rc->cfg.reconnect_max_ms;
      break;
    }
    delay *= 2;
  }
  return delay;
}

/* 重连定时器与调度器的前置声明，二者互相引用。 */
static void yx_reconnect_timer(void *arg);
static void yx_schedule_reconnect_ctx(struct yx_reconnect *rc);

/* 为单个重连描述块创建一次性定时器；定时器到期后自动释放自身。 */
static void yx_schedule_reconnect_ctx(struct yx_reconnect *rc) {
  struct mg_timer *timer;
  if (rc == NULL || rc->mgr == NULL) {
    yx_free_reconnect(rc);
    return;
  }
  timer = (struct mg_timer *) mg_calloc(1, sizeof(*timer));
  if (timer == NULL) {
    yx_free_reconnect(rc);
    return;
  }
  mg_timer_init(&rc->mgr->timers, timer, yx_reconnect_delay(rc),
                MG_TIMER_ONCE | MG_TIMER_AUTODELETE, yx_reconnect_timer, rc);
}

/* 从即将销毁的会话中接管重连描述块，避免随会话一起释放。 */
static void yx_schedule_reconnect(struct yamux_session *s) {
  struct yx_reconnect *rc;
  if (s == NULL || !s->cfg.auto_reconnect || s->suppress_reconnect ||
      s->reconnect == NULL)
    return;
  rc = s->reconnect;
  s->reconnect = NULL;
  yx_schedule_reconnect_ctx(rc);
}

/* 定时器到期后重新连接；新会话会保存新的描述块并继承失败次数。 */
static void yx_reconnect_timer(void *arg) {
  struct yx_reconnect *rc = (struct yx_reconnect *) arg;
  struct mg_connection *c;
  struct yamux_session *s;
  if (rc == NULL) return;
  c = yamux_connect(rc->mgr, rc->url, &rc->cfg, rc->handler, rc->user_data,
                    rc->net_fn, rc->net_user_data);
  if (c != NULL) {
    s = yamux_session_from_conn(c);
    if (s != NULL && s->reconnect != NULL) s->reconnect->attempt = rc->attempt;
    /* 新会话已持有独立描述块，释放本次触发用的旧描述块。 */
    yx_free_reconnect(rc);
  } else {
    /* 创建连接也失败时继续指数退避；本次定时器会自动释放旧描述块。 */
    rc->attempt++;
    yx_schedule_reconnect_ctx(rc);
  }
}

/* 会话终止时的公共清理：派发残留流关闭事件、安排重连并释放资源。 */
static void yx_session_destroy(struct yamux_session *s) {
  struct mg_connection *c = s != NULL ? s->c : NULL;
  if (s == NULL) return;
  if (!s->detaching) {
    s->detaching = true;
    s->closed = true;
    yx_free_all_streams(s, YAMUX_EV_STREAM_CLOSED);
  }
  yx_schedule_reconnect(s);
  if (s->reconnect != NULL) {
    yx_free_reconnect(s->reconnect);
    s->reconnect = NULL;
  }
  if (c != NULL) c->is_full = 0;
  mg_iobuf_free(&s->frame_rx);
  mg_iobuf_free(&s->tx_pending);
  mg_free(s);
}

/* 保存客户端连接参数，供异常断开后的自动重连使用。 */
static void yx_save_reconnect(struct yamux_session *s, struct mg_mgr *mgr,
                              const char *url, const struct yamux_config *cfg,
                              yamux_event_handler handler, void *user_data,
                              void (*net_fn)(struct mg_connection *, int, void *),
                              void *net_user_data) {
  struct yx_reconnect *rc;
  if (s == NULL || !s->cfg.auto_reconnect || url == NULL) return;
  rc = (struct yx_reconnect *) mg_calloc(1, sizeof(*rc));
  if (rc == NULL) return;
  rc->url = yx_strdup(url);
  if (rc->url == NULL) {
    mg_free(rc);
    return;
  }
  rc->mgr = mgr;
  rc->cfg = *cfg;
  if (cfg->ws_subprotocol != NULL) {
    rc->ws_subprotocol = yx_strdup(cfg->ws_subprotocol);
    rc->cfg.ws_subprotocol = rc->ws_subprotocol;
  }
  rc->handler = handler;
  rc->user_data = user_data;
  rc->net_fn = net_fn;
  rc->net_user_data = net_user_data;
  s->reconnect = rc;
}

/* TCP 的 pfn 事件入口：先链式调用原处理器，再执行协议逻辑。 */
void yx_conn_handler(struct mg_connection *c, int ev, void *ev_data) {
  struct yamux_session *s = (struct yamux_session *) (c != NULL
                                                          ? c->pfn_data
                                                          : NULL);
  if (s == NULL) return;
  if (s->prev_pfn != NULL) s->prev_pfn(c, ev, ev_data);
  if (yx_common_event(s, c, ev, ev_data)) return;

  switch (ev) {
    case MG_EV_CONNECT:
      s->reconnect_attempt = 0; /* 连接成功后重置退避计数 */
      break;
    case MG_EV_READ:
      yx_read_bytes(s, c->recv.buf, c->recv.len);
      mg_iobuf_del(&c->recv, 0, c->recv.len);
      break;
    case MG_EV_CLOSE:
      if (c->pfn == yx_conn_handler) {
        c->pfn = s->prev_pfn;
        c->pfn_data = s->prev_pfn_data;
      }
      yx_session_destroy(s);
      break;
    default:
      break;
  }
}

/* WebSocket 的 c->fn 入口。mg_ws_cb 仍作为 pfn 负责握手、解帧、掩码与控制帧；
 * 本函数只处理已经解帧的二进制消息，因此与 TCP 共用完全相同的状态机。 */
static void yx_ws_fn(struct mg_connection *c, int ev, void *ev_data) {
  struct yx_ws_ctx *ctx = c != NULL ? (struct yx_ws_ctx *) c->fn_data : NULL;
  struct yamux_session *s;
  struct mg_ws_message *wm;
  if (ctx == NULL || ctx->s == NULL) return;
  s = ctx->s;
  if (ctx->prev_fn != NULL) ctx->prev_fn(c, ev, ev_data);

  switch (ev) {
    case MG_EV_WS_OPEN:
      if (!s->transport_ready) {
        s->transport_ready = true;
        s->reconnect_attempt = 0;
        yx_emit(s, YAMUX_EV_TRANSPORT_READY, NULL, NULL, 0, 0, 0, 0);
        yx_flush(s); /* 发出握手前暂存的 SYN 等控制帧 */
      }
      return;
    case MG_EV_WS_MSG:
      wm = (struct mg_ws_message *) ev_data;
      /* 发送端固定使用 BINARY；接收端同时容忍 TEXT，便于经过代理转发。 */
      if (wm != NULL) yx_read_bytes(s, (const uint8_t *) wm->data.buf,
                                    wm->data.len);
      return;
    case MG_EV_WS_CTL:
      wm = (struct mg_ws_message *) ev_data;
      if (wm != NULL && (wm->flags & 0x0f) == WEBSOCKET_OP_CLOSE) {
        if (!s->closed) {
          s->last_error = YAMUX_ERR_TRANSPORT;
          s->closed = true;
          yx_emit(s, YAMUX_EV_ERROR, NULL, NULL, 0,
                  (uint32_t) YAMUX_ERR_TRANSPORT, 0, 0);
        }
      }
      return;
    case MG_EV_CLOSE:
      if (c->fn == yx_ws_fn && c->fn_data == ctx) {
        c->fn = ctx->prev_fn;
        c->fn_data = ctx->prev_fn_data;
      }
      yx_session_destroy(s);
      return;
    default:
      break;
  }
  (void) yx_common_event(s, c, ev, ev_data);
}

/* 给已升级或即将升级的 WS 连接安装会话钩子，保留应用原网络回调。 */
static struct yamux_session *yx_attach_ws(struct mg_connection *c,
                                          const struct yamux_config *cfg,
                                          yamux_event_handler handler,
                                          void *user_data, bool ready) {
  struct yamux_session *s;
  struct yx_ws_ctx *ctx;
  if (c == NULL) return NULL;
  if (c->fn == yx_ws_fn && c->fn_data != NULL)
    return ((struct yx_ws_ctx *) c->fn_data)->s;
  s = yx_session_new(c, cfg, handler, user_data);
  if (s == NULL) return NULL;
  ctx = (struct yx_ws_ctx *) mg_calloc(1, sizeof(*ctx));
  if (ctx == NULL) {
    yx_session_destroy(s);
    return NULL;
  }
  ctx->s = s;
  ctx->prev_fn = c->fn;
  ctx->prev_fn_data = c->fn_data;
  s->ws_ctx = ctx;
  c->fn = yx_ws_fn;
  c->fn_data = ctx;
  if (ready) {
    s->transport_ready = true;
    yx_emit(s, YAMUX_EV_TRANSPORT_READY, NULL, NULL, 0, 0, 0, 0);
  }
  return s;
}

/* 把会话挂到已有 TCP 连接；若配置显式选择 WS，则要求连接已完成升级。 */
struct yamux_session *yamux_attach(struct mg_connection *c,
                                   const struct yamux_config *cfg,
                                   yamux_event_handler handler,
                                   void *user_data) {
  struct yamux_session *s;
  int transport = cfg != NULL ? cfg->transport : YAMUX_TRANSPORT_TCP;
  if (c == NULL) return NULL;
  if (c->pfn == yx_conn_handler && c->pfn_data != NULL)
    return (struct yamux_session *) c->pfn_data;
  if (transport == YAMUX_TRANSPORT_WEBSOCKET) {
    if (!c->is_websocket) return NULL; /* 握手请走 yamux_ws_upgrade() */
    return yx_attach_ws(c, cfg, handler, user_data, true);
  }
  s = yx_session_new(c, cfg, handler, user_data);
  if (s == NULL) return NULL;
  s->prev_pfn = c->pfn;
  s->prev_pfn_data = c->pfn_data;
  c->pfn = yx_conn_handler;
  c->pfn_data = s;
  /* TCP 字节流无需额外握手，挂载完成即可缓冲并发送 yamux 帧。 */
  yx_emit(s, YAMUX_EV_TRANSPORT_READY, NULL, NULL, 0, 0, 0, 0);
  return s;
}

/* WebSocket 服务端：先安装钩子再升级，确保 mg_ws_upgrade() 内部同步派发的
 * MG_EV_WS_OPEN 能被本库捕获，从而正确标记传输就绪。 */
struct yamux_session *yamux_ws_upgrade(struct mg_connection *c,
                                       struct mg_http_message *hm,
                                       const struct yamux_config *cfg,
                                       yamux_event_handler handler,
                                       void *user_data) {
  struct yamux_session *s;
  char proto_hdr[160];
  if (c == NULL || hm == NULL || cfg == NULL ||
      cfg->transport != YAMUX_TRANSPORT_WEBSOCKET)
    return NULL;
  s = yx_attach_ws(c, cfg, handler, user_data, false);
  if (s == NULL) return NULL;
  if (cfg->ws_subprotocol != NULL && cfg->ws_subprotocol[0] != '\0') {
    snprintf(proto_hdr, sizeof(proto_hdr), "Sec-WebSocket-Protocol: %s\r\n",
             cfg->ws_subprotocol);
  } else {
    proto_hdr[0] = '\0';
  }
  mg_ws_upgrade(c, hm, "%s", proto_hdr);
  if (c->is_draining) {
    yamux_detach(s);
    return NULL;
  }
  return s;
}

/* 卸载会话并恢复应用原有的 pfn 或 fn，不关闭底层连接。 */
void yamux_detach(struct yamux_session *s) {
  struct mg_connection *c;
  if (s == NULL || s->detaching) return;
  c = s->c;
  s->detaching = true;
  s->closed = true;
  if (c != NULL) {
    if (c->pfn == yx_conn_handler && c->pfn_data == s) {
      c->pfn = s->prev_pfn;
      c->pfn_data = s->prev_pfn_data;
    }
    if (s->ws_ctx != NULL && c->fn == yx_ws_fn && c->fn_data == s->ws_ctx) {
      c->fn = s->ws_ctx->prev_fn;
      c->fn_data = s->ws_ctx->prev_fn_data;
    }
    c->is_full = 0;
  }
  yx_free_all_streams(s, 0);
  mg_free(s->ws_ctx);
  yx_free_reconnect(s->reconnect);
  s->reconnect = NULL;
  mg_iobuf_free(&s->frame_rx);
  mg_iobuf_free(&s->tx_pending);
  mg_free(s);
}

/* 默认网络事件处理器：只记录连接错误。 */
static void yx_default_net_handler(struct mg_connection *c, int ev,
                                   void *ev_data) {
  if (ev == MG_EV_ERROR) {
    MG_ERROR(("yamux connect: %s", (const char *) ev_data));
  }
  (void) c;
}

/* 客户端连接助手：按显式配置选择 TCP 或 WebSocket 传输。 */
struct mg_connection *yamux_connect(struct mg_mgr *mgr, const char *url,
                                    const struct yamux_config *cfg,
                                    yamux_event_handler handler, void *user_data,
                                    void (*net_fn)(struct mg_connection *, int,
                                                   void *),
                                    void *net_user_data) {
  struct mg_connection *c;
  struct yamux_session *s;
  struct yamux_config local;
  void (*fn)(struct mg_connection *, int, void *);
  void *fn_data;
  if (mgr == NULL || url == NULL) return NULL;
  local = yx_normalize_config(cfg);
  fn = net_fn != NULL ? net_fn : yx_default_net_handler;
  fn_data = net_fn != NULL ? net_user_data : NULL;

  if (local.transport == YAMUX_TRANSPORT_WEBSOCKET) {
    char proto_hdr[160];
    if (strncmp(url, "ws://", 5) != 0 && strncmp(url, "wss://", 6) != 0)
      return NULL;
    if (local.ws_subprotocol != NULL && local.ws_subprotocol[0] != '\0') {
      snprintf(proto_hdr, sizeof(proto_hdr), "Sec-WebSocket-Protocol: %s\r\n",
               local.ws_subprotocol);
    } else {
      proto_hdr[0] = '\0';
    }
    c = mg_ws_connect(mgr, url, fn, fn_data, "%s", proto_hdr);
    if (c == NULL) return NULL;
    s = yx_attach_ws(c, &local, handler, user_data, false);
  } else {
    c = mg_connect(mgr, url, fn, fn_data);
    if (c == NULL) return NULL;
    s = yamux_attach(c, &local, handler, user_data);
  }
  if (s == NULL) {
    c->is_closing = 1;
    return NULL;
  }
  yx_save_reconnect(s, mgr, url, &local, handler, user_data, net_fn,
                    net_user_data);
  return c;
}

struct mg_connection *yamux_session_conn(const struct yamux_session *s) {
  return s != NULL ? s->c : NULL;
}

/* 同时支持 TCP（会话挂在 pfn_data）与 WS（会话挂在 fn_data 的上下文里）。 */
struct yamux_session *yamux_session_from_conn(const struct mg_connection *c) {
  struct yx_ws_ctx *ctx;
  if (c == NULL) return NULL;
  if (c->pfn == yx_conn_handler && c->pfn_data != NULL)
    return (struct yamux_session *) c->pfn_data;
  if (c->fn == yx_ws_fn && c->fn_data != NULL) {
    ctx = (struct yx_ws_ctx *) c->fn_data;
    return ctx->s;
  }
  return NULL;
}
