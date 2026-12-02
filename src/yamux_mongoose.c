/* Mongoose 适配层：接管连接事件、重组帧流、挂载与卸载会话。 */
#include "yamux_internal.h"

#include <string.h>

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

/* 把 Mongoose 的 recv 缓冲搬入会话重组缓冲，再逐帧解析。
 * 半帧会保留到下次 READ；非法帧会终止整个会话。 */
static void yx_read(struct yamux_session *s, struct mg_connection *c) {
  struct yamux_header h;
  const uint8_t *payload;
  int rc;

  if (s->closed) {
    mg_iobuf_del(&c->recv, 0, c->recv.len);
    return;
  }
  if (c->recv.len > 0) {
    if (mg_iobuf_add(&s->frame_rx, s->frame_rx.len, c->recv.buf,
                     c->recv.len) == 0) {
      yx_fail(s, YAMUX_ERR_NO_MEMORY, YAMUX_GOAWAY_INTERNAL_ERROR,
              "receive buffer oom");
      c->is_closing = 1;
      return;
    }
    mg_iobuf_del(&c->recv, 0, c->recv.len);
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
    if (rc == 0) break;  /* 帧不完整，等待后续 READ 数据 */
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

/* yamux 的 Mongoose 事件入口。先链式调用原有处理器，再执行协议逻辑：
 * READ 负责重组与解帧，WRITE/POLL 负责发送、心跳和超时，CLOSE 负责清理。 */
void yx_conn_handler(struct mg_connection *c, int ev, void *ev_data) {
  struct yamux_session *s = (struct yamux_session *) (c != NULL
                                                          ? c->pfn_data
                                                          : NULL);
  if (s == NULL) return;
  if (s->prev_pfn != NULL) s->prev_pfn(c, ev, ev_data);

  switch (ev) {
    case MG_EV_READ:
      yx_read(s, c);
      break;
    case MG_EV_WRITE:
      yx_flush(s);
      yx_update_backpressure(s);
      break;
    case MG_EV_POLL: {
      uint64_t now = ev_data != NULL ? *(uint64_t *) ev_data : mg_millis();
      yx_tick(s, now);
      break;
    }
    case MG_EV_ERROR:
      if (!s->closed) {
        s->last_error = YAMUX_ERR_CLOSED;
        s->closed = true;
        yx_emit(s, YAMUX_EV_ERROR, NULL, (const uint8_t *) ev_data,
                ev_data != NULL ? strlen((const char *) ev_data) : 0,
                (uint32_t) YAMUX_ERR_CLOSED, 0, 0);
      }
      break;
    case MG_EV_CLOSE:
      if (!s->detaching) {
        s->detaching = true;
        s->closed = true;
        yx_free_all_streams(s, YAMUX_EV_STREAM_CLOSED);
      }
      if (c->pfn == yx_conn_handler) {
        c->pfn = s->prev_pfn;
        c->pfn_data = s->prev_pfn_data;
      }
      c->is_full = 0;
      mg_iobuf_free(&s->frame_rx);
      mg_free(s);
      break;
    default:
      break;
  }
}

struct yamux_session *yamux_attach(struct mg_connection *c,
                                   const struct yamux_config *cfg,
                                   yamux_event_handler handler,
                                   void *user_data) {
  struct yamux_session *s;
  struct yamux_config local;
  if (c == NULL) return NULL;
  if (c->pfn == yx_conn_handler && c->pfn_data != NULL) {
    return (struct yamux_session *) c->pfn_data; /* 已挂载，直接复用 */
  }

  /* 复制配置后修正非法阈值，确保高低水位与窗口大小关系合理。 */
  if (cfg == NULL) {
    yamux_config_init(&local);
  } else {
    local = *cfg;
  }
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

  s = (struct yamux_session *) mg_calloc(1, sizeof(*s));
  if (s == NULL) return NULL;
  if (!mg_iobuf_init(&s->frame_rx, 0, 512)) {
    mg_free(s);
    return NULL;
  }
  s->c = c;
  s->cfg = local;
  s->handler = handler;
  s->user_data = user_data;
  s->prev_pfn = c->pfn;
  s->prev_pfn_data = c->pfn_data;
  /* 客户端从奇流号开始，服务端从偶流号开始，步长均为 2。 */
  s->next_stream_id = local.is_client ? 1 : 2;
  s->keepalive_expire = 0;

  c->pfn = yx_conn_handler;
  c->pfn_data = s;
  return s;
}

/* 卸载会话并恢复原有网络处理器，不关闭底层连接。 */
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
    c->is_full = 0;
  }
  yx_free_all_streams(s, 0);
  mg_iobuf_free(&s->frame_rx);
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

/* 建立 TCP/TLS 连接并立即挂载 yamux 会话；网络事件仍交给 net_fn。 */
struct mg_connection *yamux_connect(struct mg_mgr *mgr, const char *url,
                                    const struct yamux_config *cfg,
                                    yamux_event_handler handler, void *user_data,
                                    void (*net_fn)(struct mg_connection *, int,
                                                   void *),
                                    void *net_user_data) {
  struct mg_connection *c;
  struct yamux_session *s;
  if (mgr == NULL || url == NULL) return NULL;
  c = mg_connect(mgr, url,
                 net_fn != NULL ? net_fn : yx_default_net_handler,
                 net_fn != NULL ? net_user_data : NULL);
  if (c == NULL) return NULL;
  s = yamux_attach(c, cfg, handler, user_data);
  if (s == NULL) c->is_closing = 1;
  return c;
}
