/* 协议核心：帧处理、流状态机、流控、优先级调度与错误恢复。 */
#include "yamux_internal.h"

#include <limits.h>
#include <string.h>

#define YX_MIN(a, b) ((a) < (b) ? (a) : (b))

/* 创建流并挂入会话链表。收发窗口先从默认 256 KB 起算，
 * 后续若配置了更大的窗口，会通过 SYN/SYN+ACK 的增量通告对端。 */
static struct yamux_stream *yx_new_stream(struct yamux_session *s, uint32_t id,
                                          int state, uint8_t priority) {
  struct yamux_stream *st =
      (struct yamux_stream *) mg_calloc(1, sizeof(*st));
  if (st == NULL) return NULL;
  if (!mg_iobuf_init(&st->rx, 0, 512) || !mg_iobuf_init(&st->tx, 0, 512)) {
    mg_iobuf_free(&st->rx);
    mg_iobuf_free(&st->tx);
    mg_free(st);
    return NULL;
  }
  st->id = id;
  st->state = state;
  st->priority = priority < YAMUX_PRIO_COUNT ? priority : YAMUX_PRIO_COUNT - 1;
  st->recv_window = YAMUX_DEFAULT_WINDOW;
  st->send_window = YAMUX_DEFAULT_WINDOW;
  st->created_ms = mg_millis();
  st->s = s;
  st->next = s->streams;
  s->streams = st;
  return st;
}

/* 构造临时事件数据并调用应用回调；回调不得阻塞事件循环。 */
void yx_emit(struct yamux_session *s, int ev, struct yamux_stream *st,
             const uint8_t *data, size_t len, uint32_t code, uint32_t ping_id,
             uint32_t rtt_ms) {
  struct yamux_event_data ed;
  if (s == NULL || s->handler == NULL) return;
  memset(&ed, 0, sizeof(ed));
  ed.stream = st;
  ed.data = data;
  ed.len = len;
  ed.code = code;
  ed.ping_id = ping_id;
  ed.rtt_ms = rtt_ms;
  s->handler(s, ev, &ed, s->user_data);
}

/* 把已编码的控制帧交给统一发送桥接层。WS 尚未完成握手时，
 * yx_send_bytes() 会先暂存到 tx_pending，待 TRANSPORT_READY 后再发出。 */
static int yx_send_preencoded(struct yamux_session *s,
                              const uint8_t hdr[YAMUX_HEADER_SIZE],
                              const void *payload, size_t len) {
  struct mg_connection *c;
  if (s == NULL || s->closed || (c = s->c) == NULL || c->is_closing) {
    return YAMUX_ERR_CLOSED;
  }
  if (yx_send_bytes(s, hdr, YAMUX_HEADER_SIZE) != YAMUX_OK ||
      (len > 0 && yx_send_bytes(s, payload, len) != YAMUX_OK)) {
    s->last_error = YAMUX_ERR_NO_MEMORY;
    s->closed = true;
    c->is_closing = 1;
    yx_emit(s, YAMUX_EV_ERROR, NULL, NULL, 0, (uint32_t) YAMUX_ERR_NO_MEMORY, 0,
            0);
    return YAMUX_ERR_NO_MEMORY;
  }
  return YAMUX_OK;
}

/* 发送无载荷控制帧：Length 字段直接携带 SYN 窗口增量、PING ID 或 GOAWAY 码。 */
int yx_send_value_frame(struct yamux_session *s, uint8_t type, uint16_t flags,
                        uint32_t stream_id, uint32_t value) {
  uint8_t hdr[YAMUX_HEADER_SIZE];
  yamux_header_encode(hdr, type, flags, stream_id, value);
  return yx_send_preencoded(s, hdr, NULL, 0);
}

/* 按流号线性查找活跃流；流数量有限，线性查找足够高效。 */
struct yamux_stream *yx_find_stream(struct yamux_session *s, uint32_t id) {
  struct yamux_stream *st;
  if (s == NULL) return NULL;
  for (st = s->streams; st != NULL; st = st->next) {
    if (st->id == id) return st;
  }
  return NULL;
}

/* 从会话流链表与 accept 队列同时摘除流，派发终止事件后释放内存。
 * 调用方必须保证之后不再访问该流指针。 */
void yx_remove_stream(struct yamux_stream *st, int final_event) {
  struct yamux_session *s;
  struct yamux_stream **pp, *prev = NULL;
  if (st == NULL) return;
  s = st->s;
  if (s != NULL) {
    for (pp = &s->streams; *pp != NULL; pp = &(*pp)->next) {
      if (*pp == st) {
        *pp = st->next;
        break;
      }
    }
    prev = NULL;
    for (pp = &s->accept_head; *pp != NULL; pp = &(*pp)->accept_next) {
      if (*pp == st) {
        if (prev == NULL) {
          s->accept_head = st->accept_next;
        } else {
          prev->accept_next = st->accept_next;
        }
        if (s->accept_tail == st) s->accept_tail = prev;
        s->accept_count--;
        break;
      }
      prev = *pp;
    }
    if (final_event != 0) yx_emit(s, final_event, st, NULL, 0, 0, 0, 0);
  }
  mg_iobuf_free(&st->rx);
  mg_iobuf_free(&st->tx);
  mg_free(st);
}

/* 应用读走数据后计算可归还的窗口额度。
 * 增量达到半个窗口时才发送 WINDOW_UPDATE，避免过多小控制帧；
 * 入站流的 SYN_RECEIVED 状态会在同一帧上附带 ACK 完成握手。 */
void yx_maybe_window_update(struct yamux_stream *st) {
  uint32_t delta;
  uint16_t flags = 0;
  if (st == NULL || st->s == NULL || st->s->closed) return;
  delta = (uint32_t) (st->s->cfg.max_window > st->rx.len
                          ? st->s->cfg.max_window - st->rx.len
                          : 0);
  if (delta <= st->recv_window) delta = 0;
  else delta -= st->recv_window;

  if (st->state == YAMUX_STREAM_SYN_RECEIVED) {
    flags |= YAMUX_FLAG_ACK;
    st->state = YAMUX_STREAM_ESTABLISHED;
  }
  if (delta < st->s->cfg.max_window / 2 && flags == 0) return;
  st->recv_window += delta;
  yx_send_value_frame(st->s, YAMUX_FRAME_WINDOW_UPDATE, flags, st->id, delta);
}

/* 处理帧上的 ACK/FIN/RST 标志并推进流状态。
 * 返回 -1 表示协议违规；*final_event 记录载荷交付后才应派发的终止事件，
 * 这样带 FIN 的 DATA 帧不会因流被提前回收而丢失数据。 */
static int yx_process_flags(struct yamux_stream *st, uint16_t flags,
                            int *final_event) {
  *final_event = 0;
  if ((flags & YAMUX_FLAG_ACK) != 0 && st->state == YAMUX_STREAM_SYN_SENT) {
    st->state = YAMUX_STREAM_ESTABLISHED;
    yx_emit(st->s, YAMUX_EV_STREAM_OPENED, st, NULL, 0, 0, 0, 0);
  }
  if ((flags & YAMUX_FLAG_FIN) != 0) {
    st->remote_fin = true;
    switch (st->state) {
      case YAMUX_STREAM_SYN_SENT:
      case YAMUX_STREAM_SYN_RECEIVED:
      case YAMUX_STREAM_ESTABLISHED:
        st->state = YAMUX_STREAM_REMOTE_CLOSED;
        yx_emit(st->s, YAMUX_EV_STREAM_EOF, st, NULL, 0, 0, 0, 0);
        break;
      case YAMUX_STREAM_LOCAL_CLOSED:
        st->state = YAMUX_STREAM_CLOSED;
        st->close_deadline_ms = 0;
        *final_event = YAMUX_EV_STREAM_CLOSED;
        break;
      default:
        return -1;
    }
  }
  if ((flags & YAMUX_FLAG_RST) != 0) {
    st->state = YAMUX_STREAM_RESET;
    *final_event = YAMUX_EV_STREAM_RESET;
  }
  return 0;
}

/* 统一的会话级故障入口：先通知应用，再发送 GOAWAY 并进入排空状态。
 * 调用后会话不再处理入站帧，但已排队的数据仍可写出。 */
void yx_fail(struct yamux_session *s, int err, uint32_t code,
             const char *message) {
  struct mg_connection *c;
  if (s == NULL || s->closed) return;
  c = s->c;
  if (s->last_error == YAMUX_OK) s->last_error = err;
  yx_emit(s, YAMUX_EV_ERROR, NULL, (const uint8_t *) message,
          message != NULL ? strlen(message) : 0, (uint32_t) err, 0, 0);
  if (c != NULL && !c->is_closing) {
    uint8_t hdr[YAMUX_HEADER_SIZE];
    yamux_header_encode(hdr, YAMUX_FRAME_GOAWAY, 0, 0, code);
    yx_send_preencoded(s, hdr, NULL, 0);
    c->is_draining = 1;
  }
  s->closed = true;
}

/* 处理一个完整帧：先校验字段，再按类型分派到流、心跳或 GOAWAY 逻辑。 */
int yx_process_frame(struct yamux_session *s, const struct yamux_header *h,
                     const uint8_t *payload) {
  struct yamux_stream *st;
  uint16_t flags;
  uint32_t delta;

  if (s == NULL || h == NULL || s->closed) return YAMUX_ERR_CLOSED;
  if (h->length > s->cfg.max_frame_size ||
      ((h->type == YAMUX_FRAME_PING || h->type == YAMUX_FRAME_GOAWAY) &&
       h->stream_id != 0)) {
    yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
            "invalid frame fields");
    return YAMUX_ERR_PROTOCOL;
  }
  flags = h->flags;

  if (h->type == YAMUX_FRAME_DATA || h->type == YAMUX_FRAME_WINDOW_UPDATE) {
    if ((flags & YAMUX_FLAG_SYN) != 0) {
      if (yx_find_stream(s, h->stream_id) != NULL) {
        yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
                "duplicate stream id");
        return YAMUX_ERR_PROTOCOL;
      }
      if (s->local_goaway || s->remote_goaway ||
          s->accept_count >= s->cfg.accept_backlog) {
        yx_send_value_frame(s, YAMUX_FRAME_WINDOW_UPDATE, YAMUX_FLAG_RST,
                            h->stream_id, 0);
        return YAMUX_OK;  /* 拒绝建流，整帧载荷随帧一起丢弃 */
      }
      st = yx_new_stream(s, h->stream_id, YAMUX_STREAM_SYN_RECEIVED, 0);
      if (st == NULL) {
        yx_fail(s, YAMUX_ERR_NO_MEMORY, YAMUX_GOAWAY_INTERNAL_ERROR, "oom");
        return YAMUX_ERR_NO_MEMORY;
      }
      st->queued_for_accept = true;
      st->accept_next = NULL;
      if (s->accept_tail == NULL) s->accept_head = st;
      else s->accept_tail->accept_next = st;
      s->accept_tail = st;
      s->accept_count++;
      yx_emit(s, YAMUX_EV_STREAM_ACCEPTED, st, NULL, 0, 0, 0, 0);
    }

    st = yx_find_stream(s, h->stream_id);
    if (st == NULL) return YAMUX_OK;  /* 流已回收，忽略迟到帧 */

    /* 先应用标志位与载荷，再处理终止事件，保证 FIN 帧的数据不丢失。 */
    {
      int final_event = 0;
      if (yx_process_flags(st, flags, &final_event) != 0) {
        yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
                "unexpected stream flag");
        return YAMUX_ERR_PROTOCOL;
      }

      if (h->type == YAMUX_FRAME_WINDOW_UPDATE) {
        if (h->length > 0) {
          if (h->length > UINT32_MAX - st->send_window) {
            yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
                    "send window overflow");
            return YAMUX_ERR_PROTOCOL;
          }
          st->send_window += h->length;  /* 归还对端授予的发送额度 */
          yx_emit(s, YAMUX_EV_WINDOW_UPDATE, st, NULL, 0, 0, 0, 0);
        }
      } else if (h->length > 0) {
        if (h->length > st->recv_window) {
          yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
                  "receive window exceeded");
          return YAMUX_ERR_PROTOCOL;
        }
        if (mg_iobuf_add(&st->rx, st->rx.len, payload, h->length) == 0) {
          yx_fail(s, YAMUX_ERR_NO_MEMORY, YAMUX_GOAWAY_INTERNAL_ERROR, "oom");
          return YAMUX_ERR_NO_MEMORY;
        }
        st->recv_window -= h->length;
        yx_emit(s, YAMUX_EV_STREAM_DATA, st, (const uint8_t *) payload,
                h->length, 0, 0, 0);
      }

      if (final_event != 0) yx_remove_stream(st, final_event);
    }
    return YAMUX_OK;
  }

  /* 心跳：收到 SYN 原样回显 ID；收到匹配的 ACK 则计算 RTT 并清除在途标记。 */
  if (h->type == YAMUX_FRAME_PING) {
    if ((flags & YAMUX_FLAG_SYN) != 0) {
      uint8_t hdr[YAMUX_HEADER_SIZE];
      yamux_header_encode(hdr, YAMUX_FRAME_PING, YAMUX_FLAG_ACK, 0, h->length);
      return yx_send_preencoded(s, hdr, NULL, 0);
    }
    if (s->ping_id_inflight != 0 && h->length == s->ping_id_inflight) {
      uint32_t rtt = (uint32_t) (mg_millis() - s->ping_sent_ms);
      s->ping_id_inflight = 0;
      yx_emit(s, YAMUX_EV_PING, NULL, NULL, 0, 0, h->length, rtt);
    }
    return YAMUX_OK;
  }

  /* 收到正常 GOAWAY 后停止创建新流，但已有流继续收发；
   * 错误 GOAWAY 视为协议故障。 */
  if (h->type == YAMUX_FRAME_GOAWAY) {
    if (h->length == YAMUX_GOAWAY_NORMAL) {
      s->remote_goaway = true;
      yx_emit(s, YAMUX_EV_GOAWAY, NULL, NULL, 0, h->length, 0, 0);
      return YAMUX_OK;
    }
    yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
            "peer sent error GOAWAY");
    return YAMUX_ERR_PROTOCOL;
  }

  yx_fail(s, YAMUX_ERR_PROTOCOL, YAMUX_GOAWAY_PROTOCOL_ERROR,
          "unknown frame type");
  return YAMUX_ERR_PROTOCOL;
}

/* 发送调度器：按优先级从高到低、同级轮转，把各流待发数据封装成 DATA 帧。
 * 每轮每条流最多发送一个分片，避免单条大流长期占用连接；
 * 总预算由连接发送高水位决定，实现连接级背压。 */
void yx_flush(struct yamux_session *s) {
  struct yamux_stream *st;
  size_t budget, frame_max;
  bool progress;

  if (s == NULL || s->closed || s->c == NULL || s->c->is_closing) return;
  frame_max = s->cfg.max_frame_size > 0 ? s->cfg.max_frame_size
                                        : YAMUX_DEFAULT_WINDOW;
  budget = s->c->send.len < s->cfg.conn_tx_high_water
               ? s->cfg.conn_tx_high_water - s->c->send.len
               : 0;

  /* 优先发出握手前暂存的完整控制帧，保持 SYN 早于任何 DATA。 */
  if (s->transport_ready && s->tx_pending.len > 0 &&
      budget >= s->tx_pending.len) {
    if (yx_send_bytes(s, s->tx_pending.buf, s->tx_pending.len) != YAMUX_OK) {
      s->closed = true;
      s->c->is_closing = 1;
      yx_emit(s, YAMUX_EV_ERROR, NULL, NULL, 0,
              (uint32_t) YAMUX_ERR_NO_MEMORY, 0, 0);
      return;
    }
    budget -= s->tx_pending.len;
    mg_iobuf_del(&s->tx_pending, 0, s->tx_pending.len);
  }

  do {
    int pri;
    progress = false;
    for (pri = 0; pri < (int) YAMUX_PRIO_COUNT && budget > YAMUX_HEADER_SIZE;
         pri++) {
      size_t count = 0, start, seen = 0;
      for (st = s->streams; st != NULL; st = st->next) {
        if (st->priority == pri) count++;
      }
      if (count == 0) continue;
      start = s->rr[pri] % count;  /* 从上次轮转位置之后开始扫描 */
      for (st = s->streams; st != NULL && budget > YAMUX_HEADER_SIZE;
           st = st->next) {
        uint8_t hdr[YAMUX_HEADER_SIZE];
        uint16_t flags = 0;
        size_t chunk;
        if (st->priority != pri) continue;
        seen++;
        if (seen <= start || st->tx.len == 0) continue;

        chunk = YX_MIN(st->tx.len, frame_max);
        chunk = YX_MIN(chunk, budget - YAMUX_HEADER_SIZE);
        if (chunk == 0) break;
        if (st->state == YAMUX_STREAM_SYN_RECEIVED) {
          flags |= YAMUX_FLAG_ACK;
          st->state = YAMUX_STREAM_ESTABLISHED;
        }
        /* 半关闭时把 FIN 附在最后一片数据上，保证字节与结束标志顺序一致。 */
        if (st->close_after_tx && chunk == st->tx.len) {
          flags |= YAMUX_FLAG_FIN;
          st->local_fin = true;
          st->close_after_tx = false;
          if (st->state == YAMUX_STREAM_ESTABLISHED ||
              st->state == YAMUX_STREAM_SYN_RECEIVED) {
            st->state = YAMUX_STREAM_LOCAL_CLOSED;
            if (s->cfg.stream_close_timeout_ms > 0) {
              st->close_deadline_ms =
                  mg_millis() + s->cfg.stream_close_timeout_ms;
            }
          }
        }
        yamux_header_encode(hdr, YAMUX_FRAME_DATA, flags, st->id,
                            (uint32_t) chunk);
        if (yx_send_bytes(s, hdr, sizeof(hdr)) != YAMUX_OK ||
            yx_send_bytes(s, st->tx.buf, chunk) != YAMUX_OK) {
          s->closed = true;
          s->c->is_closing = 1;
          yx_emit(s, YAMUX_EV_ERROR, NULL, NULL, 0,
                  (uint32_t) YAMUX_ERR_NO_MEMORY, 0, 0);
          return;
        }
        mg_iobuf_del(&st->tx, 0, chunk);
        budget -= chunk + YAMUX_HEADER_SIZE;
        progress = true;
        s->rr[pri] = (uint8_t) ((seen) % count);
        break;  /* 本轮该流只发一个分片，随后轮转到下一条流 */
      }
    }
  } while (progress && budget > YAMUX_HEADER_SIZE);

  /* 队列已排空的半关闭流发送独立的 FIN 控制帧。 */
  for (st = s->streams; st != NULL; st = st->next) {
    uint16_t flags = YAMUX_FLAG_FIN;
    if (!st->close_after_tx || st->tx.len != 0) continue;
    if (st->state == YAMUX_STREAM_SYN_RECEIVED) {
      flags |= YAMUX_FLAG_ACK;
      st->state = YAMUX_STREAM_ESTABLISHED;
    }
    st->close_after_tx = false;
    st->local_fin = true;
    st->state = YAMUX_STREAM_LOCAL_CLOSED;
    if (s->cfg.stream_close_timeout_ms > 0) {
      st->close_deadline_ms = mg_millis() + s->cfg.stream_close_timeout_ms;
    }
    yx_send_value_frame(s, YAMUX_FRAME_WINDOW_UPDATE, flags, st->id, 0);
  }
}

/* 根据发送缓冲水位更新背压：连接级暂停 socket 读取，
 * 流级仅派发边沿事件，避免重复通知应用。 */
void yx_update_backpressure(struct yamux_session *s) {
  struct yamux_stream *st;
  struct mg_connection *c;
  if (s == NULL || (c = s->c) == NULL) return;

  if (!c->is_full && c->send.len >= s->cfg.conn_tx_high_water) {
    c->is_full = 1;
    yx_emit(s, YAMUX_EV_BACKPRESSURE, NULL, NULL, c->send.len, 0, 0, 0);
  } else if (c->is_full && c->send.len <= s->cfg.conn_tx_low_water) {
    c->is_full = 0;
    yx_emit(s, YAMUX_EV_WRITABLE, NULL, NULL, c->send.len, 0, 0, 0);
  }
  for (st = s->streams; st != NULL; st = st->next) {
    bool bp = st->tx.len >= s->cfg.stream_tx_high_water;
    if (bp != st->backpressured) {
      st->backpressured = bp;
      yx_emit(s, bp ? YAMUX_EV_BACKPRESSURE : YAMUX_EV_WRITABLE, st, NULL,
              st->tx.len, 0, 0, 0);
    }
  }
}

/* 每次事件循环轮询时调用：先刷新发送与背压，再检查心跳和流超时。 */
void yx_tick(struct yamux_session *s, uint64_t now) {
  struct yamux_stream *st, *next;
  if (s == NULL || s->closed) return;

  yx_flush(s);
  yx_update_backpressure(s);

  /* 同一时刻只允许一个在途心跳；超时未应答判定连接故障。 */
  if (s->cfg.keepalive_ms > 0 && !s->local_goaway && !s->remote_goaway) {
    if (s->ping_id_inflight == 0 &&
        mg_timer_expired(&s->keepalive_expire, s->cfg.keepalive_ms, now)) {
      yamux_ping(s, NULL);
    }
    if (s->ping_id_inflight != 0 &&
        s->cfg.keepalive_timeout_ms > 0 &&
        now >= s->ping_deadline) {
      yx_fail(s, YAMUX_ERR_TIMEOUT, YAMUX_GOAWAY_PROTOCOL_ERROR,
              "keepalive timeout");
      return;
    }
  }

  /* 先保存 next，因为超时回收会释放当前流。 */
  for (st = s->streams; st != NULL; st = next) {
    next = st->next;
    if (s->cfg.stream_open_timeout_ms > 0 &&
        st->state == YAMUX_STREAM_SYN_SENT &&
        now - st->created_ms > s->cfg.stream_open_timeout_ms) {
      yx_fail(s, YAMUX_ERR_TIMEOUT, YAMUX_GOAWAY_PROTOCOL_ERROR,
              "stream open timeout");
      return;
    }
    if (st->close_deadline_ms != 0 && now >= st->close_deadline_ms) {
      st->close_deadline_ms = 0;
      yx_send_value_frame(s, YAMUX_FRAME_WINDOW_UPDATE, YAMUX_FLAG_RST,
                          st->id, 0);
      st->state = YAMUX_STREAM_RESET;
      yx_remove_stream(st, YAMUX_EV_STREAM_RESET);
    }
  }
}

/* --------------------------------------------------------------------------
 * 公开流 API：均为非阻塞调用。
 * -------------------------------------------------------------------------- */

/* 分配流号并发送 SYN 帧。若最大窗口大于默认 256 KB，
 * 差额作为 SYN 帧的 Length 一并告知对端。 */
struct yamux_stream *yamux_open_stream(struct yamux_session *s,
                                       uint8_t priority, void *user_data) {
  struct yamux_stream *st;
  uint32_t delta;
  if (s == NULL || s->closed || s->remote_goaway || s->local_goaway ||
      s->c == NULL || s->c->is_closing) {
    return NULL;
  }
  if (s->next_stream_id >= YAMUX_MAX_STREAMS) return NULL;
  st = yx_new_stream(s, s->next_stream_id, YAMUX_STREAM_SYN_SENT, priority);
  if (st == NULL) return NULL;
  s->next_stream_id += 2;
  st->user_data = user_data;
  if (s->cfg.stream_open_timeout_ms > 0) {
    st->created_ms = mg_millis();
  }

  delta = s->cfg.max_window > YAMUX_DEFAULT_WINDOW
              ? s->cfg.max_window - YAMUX_DEFAULT_WINDOW
              : 0;
  if (yx_send_value_frame(s, YAMUX_FRAME_WINDOW_UPDATE, YAMUX_FLAG_SYN,
                          st->id, delta) != YAMUX_OK) {
    yx_remove_stream(st, 0);
    return NULL;
  }
  st->recv_window += delta;
  return st;
}

/* 从入站队列取出最早收到的流。yx_maybe_window_update() 会附带 ACK，
 * 因此调用后该流进入 ESTABLISHED，应用可以立即读写。 */
struct yamux_stream *yamux_accept_stream(struct yamux_session *s) {
  struct yamux_stream *st;
  if (s == NULL || (st = s->accept_head) == NULL) return NULL;
  s->accept_head = st->accept_next;
  if (s->accept_tail == st) s->accept_tail = NULL;
  s->accept_count--;
  st->accept_next = NULL;
  st->queued_for_accept = false;
  yx_maybe_window_update(st);  /* 发送 SYN+ACK 并附带窗口增量 */
  yx_flush(s);
  return st;
}

void yamux_stream_set_user_data(struct yamux_stream *st, void *user_data) {
  if (st != NULL) st->user_data = user_data;
}

void *yamux_stream_user_data(const struct yamux_stream *st) {
  return st != NULL ? st->user_data : NULL;
}

uint32_t yamux_stream_id(const struct yamux_stream *st) {
  return st != NULL ? st->id : 0;
}

int yamux_stream_state(const struct yamux_stream *st) {
  return st != NULL ? st->state : YAMUX_STREAM_CLOSED;
}

uint8_t yamux_stream_priority(const struct yamux_stream *st) {
  return st != NULL ? st->priority : 0;
}

size_t yamux_stream_pending(const struct yamux_stream *st) {
  return st != NULL ? st->tx.len : 0;
}

size_t yamux_stream_readable(const struct yamux_stream *st) {
  return st != NULL ? st->rx.len : 0;
}

/* 可写额度同时受本端队列高水位与对端发送窗口限制。
 * 半关闭或已终止的流一律返回 0。 */
size_t yamux_stream_writable(const struct yamux_stream *st) {
  size_t room;
  if (st == NULL || st->s == NULL || st->s->closed) return 0;
  if (st->state == YAMUX_STREAM_LOCAL_CLOSED ||
      st->state == YAMUX_STREAM_REMOTE_CLOSED ||
      st->state == YAMUX_STREAM_CLOSED || st->state == YAMUX_STREAM_RESET) {
    return 0;
  }
  room = st->s->cfg.stream_tx_high_water > st->tx.len
             ? st->s->cfg.stream_tx_high_water - st->tx.len
             : 0;
  return YX_MIN(room, (size_t) st->send_window);
}

/* 从流的接收缓冲读取数据；读走后立即尝试归还窗口额度。 */
int yamux_stream_read(struct yamux_stream *st, void *buf, size_t len,
                      size_t *n) {
  size_t take;
  if (n != NULL) *n = 0;
  if (st == NULL || buf == NULL || n == NULL) return YAMUX_ERR_INVALID;
  take = YX_MIN(len, st->rx.len);
  if (take > 0) {
    memcpy(buf, st->rx.buf, take);
    mg_iobuf_del(&st->rx, 0, take);
    yx_maybe_window_update(st);
  }
  *n = take;
  return YAMUX_OK;
}

/* 非阻塞写入：先按可写额度截断，再把数据放入本地队列并预留发送窗口。
 * 短写入是正常情况，应用应等待 WINDOW_UPDATE/WRITABLE 后继续。 */
int yamux_stream_write(struct yamux_stream *st, const void *buf, size_t len,
                       size_t *n) {
  size_t take;
  if (n != NULL) *n = 0;
  if (st == NULL || buf == NULL || n == NULL) return YAMUX_ERR_INVALID;
  if (st->s == NULL || st->s->closed) return YAMUX_ERR_CLOSED;
  if (st->state != YAMUX_STREAM_INIT &&
      st->state != YAMUX_STREAM_SYN_SENT &&
      st->state != YAMUX_STREAM_SYN_RECEIVED &&
      st->state != YAMUX_STREAM_ESTABLISHED) {
    return YAMUX_ERR_CLOSED;
  }
  if (len == 0) return YAMUX_OK;
  take = yamux_stream_writable(st);
  if (take == 0) {
    return st->send_window == 0 ? YAMUX_ERR_NO_WINDOW : YAMUX_ERR_BUSY;
  }
  take = YX_MIN(take, len);
  if (mg_iobuf_add(&st->tx, st->tx.len, buf, take) == 0) {
    return YAMUX_ERR_NO_MEMORY;
  }
  st->send_window -= (uint32_t) take;
  *n = take;
  yx_flush(st->s);
  yx_update_backpressure(st->s);
  return YAMUX_OK;
}

/* 半关闭写方向：FIN 必须排在已排队数据之后。
 * 如果对端已经 FIN，则补发本端 FIN 并立即完成流的生命周期。 */
int yamux_stream_close(struct yamux_stream *st) {
  uint16_t flags = YAMUX_FLAG_FIN;
  if (st == NULL || st->s == NULL) return YAMUX_ERR_INVALID;
  if (st->state == YAMUX_STREAM_CLOSED || st->state == YAMUX_STREAM_RESET ||
      st->state == YAMUX_STREAM_LOCAL_CLOSED) {
    return YAMUX_OK;
  }
  if (st->state == YAMUX_STREAM_REMOTE_CLOSED) {
    /* 对端已发 FIN，本端仍需补发 FIN 后才能结束流。 */
    yx_send_value_frame(st->s, YAMUX_FRAME_WINDOW_UPDATE, YAMUX_FLAG_FIN,
                        st->id, 0);
    st->local_fin = true;
    st->state = YAMUX_STREAM_CLOSED;
    yx_remove_stream(st, YAMUX_EV_STREAM_CLOSED);
    return YAMUX_OK;
  }
  if (st->state == YAMUX_STREAM_SYN_RECEIVED) {
    flags |= YAMUX_FLAG_ACK;
    st->state = YAMUX_STREAM_ESTABLISHED;
  }
  st->local_fin = true;
  st->state = YAMUX_STREAM_LOCAL_CLOSED;
  if (st->s->cfg.stream_close_timeout_ms > 0) {
    st->close_deadline_ms = mg_millis() + st->s->cfg.stream_close_timeout_ms;
  }
  if (st->tx.len > 0) {
    st->close_after_tx = true;  /* 待数据排空后再补发 FIN */
  } else {
    yx_send_value_frame(st->s, YAMUX_FRAME_WINDOW_UPDATE, flags, st->id, 0);
  }
  yx_flush(st->s);
  return YAMUX_OK;
}

/* 硬关闭：发送 RST 并立即回收流，未读和未发数据全部丢弃。 */
int yamux_stream_reset(struct yamux_stream *st) {
  if (st == NULL || st->s == NULL) return YAMUX_ERR_INVALID;
  yx_send_value_frame(st->s, YAMUX_FRAME_WINDOW_UPDATE, YAMUX_FLAG_RST, st->id,
                      0);
  st->state = YAMUX_STREAM_RESET;
  yx_remove_stream(st, YAMUX_EV_STREAM_RESET);
  return YAMUX_OK;
}

/* --------------------------------------------------------------------------
 * 公开会话 API。
 * -------------------------------------------------------------------------- */

/* 发送一个心跳请求。同时只允许一个在途请求，否则返回 YAMUX_ERR_BUSY。 */
int yamux_ping(struct yamux_session *s, uint32_t *ping_id) {
  uint32_t id;
  uint8_t hdr[YAMUX_HEADER_SIZE];
  int rc;
  if (s == NULL || s->closed) return YAMUX_ERR_CLOSED;
  if (s->ping_id_inflight != 0) return YAMUX_ERR_BUSY;
  id = ++s->next_ping_id;
  if (id == 0) id = ++s->next_ping_id;
  yamux_header_encode(hdr, YAMUX_FRAME_PING, YAMUX_FLAG_SYN, 0, id);
  rc = yx_send_preencoded(s, hdr, NULL, 0);
  if (rc != YAMUX_OK) return rc;
  s->ping_id_inflight = id;
  s->ping_sent_ms = mg_millis();
  s->ping_deadline =
      s->ping_sent_ms + (s->cfg.keepalive_timeout_ms > 0
                             ? s->cfg.keepalive_timeout_ms
                             : 10000);
  if (ping_id != NULL) *ping_id = id;
  return YAMUX_OK;
}

/* 通知对端不再创建新流。close_conn 为 true 时进入排空状态并随后关闭连接。 */
int yamux_goaway(struct yamux_session *s, uint32_t code, bool close_conn) {
  uint8_t hdr[YAMUX_HEADER_SIZE];
  int rc;
  if (s == NULL || s->closed) return YAMUX_ERR_CLOSED;
  if (s->local_goaway) return YAMUX_OK;
  s->local_goaway = true;
  yamux_header_encode(hdr, YAMUX_FRAME_GOAWAY, 0, 0, code);
  rc = yx_send_preencoded(s, hdr, NULL, 0);
  yx_emit(s, YAMUX_EV_GOAWAY, NULL, NULL, 0, code, 0, 0);
  if (rc != YAMUX_OK) return rc;
  if (close_conn) {
    /* 应用主动下线不应触发自动重连。 */
    s->suppress_reconnect = true;
    if (s->c != NULL) s->c->is_draining = 1;
  }
  return YAMUX_OK;
}

/* 优雅关闭会话：发送正常 GOAWAY，并在数据排空后关闭底层连接。 */
int yamux_session_close(struct yamux_session *s) {
  return yamux_goaway(s, YAMUX_GOAWAY_NORMAL, true);
}

/* 会话或底层连接是否已终止。 */
bool yamux_session_is_closed(const struct yamux_session *s) {
  return s == NULL ? true : s->closed || (s->c != NULL && s->c->is_closing);
}

/* 统计当前仍存活的流数量，包括尚未被应用 accept 的流。 */
size_t yamux_session_num_streams(const struct yamux_session *s) {
  struct yamux_stream *st;
  size_t n = 0;
  if (s == NULL) return 0;
  for (st = s->streams; st != NULL; st = st->next) n++;
  return n;
}

/* 返回会话实际使用的传输类型。 */
int yamux_session_transport(const struct yamux_session *s) {
  return s != NULL ? s->cfg.transport : YAMUX_TRANSPORT_TCP;
}
