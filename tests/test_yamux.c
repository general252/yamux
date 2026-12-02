/*
 * 集成测试：在同一进程中启动服务端与客户端两个 Mongoose 事件管理器，
 * 通过 loopback TCP 连接验证协议栈的完整行为。
 *
 * 测试参与方：
 *   - 服务端管理器：监听本地端口，为每条入站流回显数据。
 *   - 客户端管理器：主动连接，打开 3 条不同优先级的流，每条发送 300 KB。
 *   - 定时器/心跳：较短的 keepalive 周期用于验证 PING/PONG 与 RTT 事件。
 *
 * 测试阶段：
 *   1. test_frame_codec()：验证完整帧、半帧与非法版本帧的解码结果。
 *   2. 建链与建流：服务端 MG_EV_ACCEPT 挂载会话，客户端 MG_EV_CONNECT 打开流。
 *   3. 并发传输：双方按窗口额度分段读写，服务端回显，客户端逐字节比对。
 *   4. 半关闭：客户端收满后发 FIN，服务端补发 FIN，双方流均进入 CLOSED。
 *   5. 心跳与收尾：至少收到一次心跳响应后关闭连接，释放两个管理器。
 */
#include "mongoose.h"
#include "yamux.h"

#include <stdio.h>
#include <string.h>

#define TEST_URL "tcp://127.0.0.1:18999"
#define N_STREAMS 3
#define PAYLOAD_SIZE (300u * 1024u)

/* 确定性测试载荷：按 251 取模，便于发现错位或截断。 */
static uint8_t s_payload[PAYLOAD_SIZE];
static struct mg_mgr s_server_mgr, s_client_mgr;
static struct mg_connection *s_client_conn;
static struct yamux_config s_cfg;
/* 分别统计双向流完成数、心跳次数与失败标志。 */
static int s_client_done, s_server_done, s_ping_count, s_failed;

/* 服务端每条流待回显的数据。 */
struct echo_state {
  struct mg_iobuf pending;
};

/* 客户端每条流的发送进度与接收进度。 */
struct client_state {
  size_t sent;
  size_t received;
};

/* 记录失败信息；循环会在下一轮检查该标志并提前结束。 */
static void fail(const char *msg) {
  fprintf(stderr, "FAIL: %s\n", msg);
  s_failed = 1;
}

/* 尽可能回写 pending 队列，受窗口或背压限制时等待事件重试。 */
static void flush_echo(struct yamux_stream *st) {
  struct echo_state *es = (struct echo_state *) yamux_stream_user_data(st);
  size_t n = 0;
  if (es == NULL) return;
  while (es->pending.len > 0) {
    if (yamux_stream_write(st, es->pending.buf, es->pending.len, &n) !=
            YAMUX_OK ||
        n == 0) {
      break;
    }
    mg_iobuf_del(&es->pending, 0, n);
  }
}

/* 服务端协议事件：接受流、读取并回显、处理半关闭与心跳。 */
static void on_server_yamux(struct yamux_session *s, int ev,
                            const struct yamux_event_data *ed, void *udata) {
  (void) udata;
  switch (ev) {
    case YAMUX_EV_STREAM_ACCEPTED: {
      struct yamux_stream *st = yamux_accept_stream(s);
      struct echo_state *es = (struct echo_state *) mg_calloc(1, sizeof(*es));
      if (st != NULL && es != NULL) {
        mg_iobuf_init(&es->pending, 0, 512);
        yamux_stream_set_user_data(st, es);
      } else {
        mg_free(es);
        fail("accept stream oom");
      }
      break;
    }
    case YAMUX_EV_STREAM_DATA: {
      uint8_t buf[16384];
      size_t n = 0;
      struct echo_state *es =
          (struct echo_state *) yamux_stream_user_data(ed->stream);
      if (es == NULL) break;
      while (yamux_stream_read(ed->stream, buf, sizeof(buf), &n) == YAMUX_OK &&
             n > 0) {
        if (mg_iobuf_add(&es->pending, es->pending.len, buf, n) == 0) {
          fail("echo buffer oom");
          break;
        }
      }
      flush_echo(ed->stream);
      break;
    }
    case YAMUX_EV_WINDOW_UPDATE:
    case YAMUX_EV_WRITABLE:
      flush_echo(ed->stream);
      break;
    case YAMUX_EV_STREAM_EOF:
      flush_echo(ed->stream);
      yamux_stream_close(ed->stream);
      break;
    case YAMUX_EV_STREAM_CLOSED: {
      struct echo_state *es =
          (struct echo_state *) yamux_stream_user_data(ed->stream);
      s_server_done++;
      if (es != NULL) {
        mg_iobuf_free(&es->pending);
        mg_free(es);
      }
      break;
    }
    case YAMUX_EV_STREAM_RESET:
      s_server_done++;
      break;
    case YAMUX_EV_PING:
      s_ping_count++;
      break;
    case YAMUX_EV_ERROR:
      fprintf(stderr, "server yamux error: %s (%s)\n",
              yamux_error_str((int) ed->code),
              ed->data != NULL ? (const char *) ed->data : "");
      fail("server yamux error");
      break;
    default:
      break;
  }
}

/* 服务端网络事件：接受连接后挂载 yamux 会话。 */
static void on_server_net(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_ACCEPT) {
    if (yamux_attach(c, &s_cfg, on_server_yamux, NULL) == NULL) {
      c->is_closing = 1;
      fail("attach server session");
    }
  } else if (ev == MG_EV_ERROR) {
    fail("server tcp error");
  }
  (void) ev_data;
}

/* 客户端按可写额度续发载荷，用于覆盖窗口耗尽后的恢复路径。 */
static void client_send_more(struct yamux_stream *st) {
  struct client_state *cs =
      (struct client_state *) yamux_stream_user_data(st);
  size_t room, n = 0;
  if (cs == NULL || cs->sent >= PAYLOAD_SIZE) return;
  room = yamux_stream_writable(st);
  if (room == 0) return;
  if (yamux_stream_write(st, s_payload + cs->sent, PAYLOAD_SIZE - cs->sent,
                         &n) != YAMUX_OK ||
      n == 0) {
    return;
  }
  cs->sent += n;
}

/* 客户端协议事件：发送载荷、逐字节校验回显、完成半关闭并统计心跳。 */
static void on_client_yamux(struct yamux_session *s, int ev,
                            const struct yamux_event_data *ed, void *udata) {
  (void) s;
  (void) udata;
  switch (ev) {
    case YAMUX_EV_STREAM_OPENED:
      client_send_more(ed->stream);
      break;
    case YAMUX_EV_STREAM_DATA: {
      uint8_t buf[16384];
      size_t n = 0;
      struct client_state *cs =
          (struct client_state *) yamux_stream_user_data(ed->stream);
      while (yamux_stream_read(ed->stream, buf, sizeof(buf), &n) == YAMUX_OK &&
             n > 0) {
        if (cs != NULL) {
          if (memcmp(buf, s_payload + cs->received, n) != 0) {
            fail("echo payload mismatch");
          }
          cs->received += n;
          if (cs->received == PAYLOAD_SIZE) {
            yamux_stream_close(ed->stream);
          }
        }
      }
      break;
    }
    case YAMUX_EV_WINDOW_UPDATE:
    case YAMUX_EV_WRITABLE:
      client_send_more(ed->stream);
      break;
    case YAMUX_EV_STREAM_EOF:
      yamux_stream_close(ed->stream);
      break;
    case YAMUX_EV_STREAM_CLOSED:
      s_client_done++;
      /* 等心跳也验证完再关闭连接，避免测试因竞态提前结束。 */
      if (s_client_done == N_STREAMS && s_ping_count >= 1 &&
          s_client_conn != NULL) {
        s_client_conn->is_closing = 1;
      }
      break;
    case YAMUX_EV_STREAM_RESET:
      s_client_done++;
      break;
    case YAMUX_EV_PING:
      s_ping_count++;
      break;
    case YAMUX_EV_ERROR:
      fprintf(stderr, "client yamux error: %s (%s)\n",
              yamux_error_str((int) ed->code),
              ed->data != NULL ? (const char *) ed->data : "");
      fail("client yamux error");
      break;
    default:
      break;
  }
}

/* 客户端网络事件：连接建立后打开全部测试流。 */
static void on_client_net(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_CONNECT) {
    int i;
    struct yamux_session *s = yamux_session_from_conn(c);
    if (s == NULL) {
      fail("client session not attached");
      c->is_closing = 1;
      return;
    }
    for (i = 0; i < N_STREAMS; i++) {
      struct client_state *cs =
          (struct client_state *) mg_calloc(1, sizeof(*cs));
      struct yamux_stream *st =
          yamux_open_stream(s, (uint8_t) (i % 4), cs);
      if (st == NULL) {
        mg_free(cs);
        fail("open stream");
        c->is_closing = 1;
        return;
      }
    }
  } else if (ev == MG_EV_ERROR) {
    fail("client tcp error");
  }
  (void) ev_data;
}

/* 帧编解码单测：依次覆盖完整帧、半帧与非法版本帧三种情况。 */
static int test_frame_codec(void) {
  uint8_t buf[64];
  struct yamux_header h;
  const uint8_t *payload = NULL;
  yamux_header_encode(buf, YAMUX_FRAME_DATA, YAMUX_FLAG_SYN | YAMUX_FLAG_FIN,
                      0x01020304u, 5);
  if (yamux_frame_decode(buf, 12 + 5, &h, &payload) != 1) return -1;
  if (h.version != YAMUX_VERSION || h.type != YAMUX_FRAME_DATA ||
      h.flags != (YAMUX_FLAG_SYN | YAMUX_FLAG_FIN) ||
      h.stream_id != 0x01020304u || h.length != 5 || payload != buf + 12) {
    return -1;
  }
  if (yamux_frame_decode(buf, 14, &h, &payload) != 0) return -1;
  buf[0] = 9;
  if (yamux_frame_decode(buf, 12 + 5, &h, &payload) != -1) return -1;
  return 0;
}

int main(void) {
  int i;
  mg_log_set(MG_LL_NONE);
  /* 阶段 1：先做不依赖网络的帧编解码单测。 */
  if (test_frame_codec() != 0) {
    fail("frame codec");
    return 1;
  }

  /* 阶段 2：准备载荷与配置。较短的心跳周期可在短时间内验证 PING/PONG。 */
  for (i = 0; i < (int) PAYLOAD_SIZE; i++) {
    s_payload[i] = (uint8_t) (i % 251u);
  }
  yamux_config_init(&s_cfg);
  s_cfg.max_window = YAMUX_DEFAULT_WINDOW;
  s_cfg.max_frame_size = s_cfg.max_window;
  s_cfg.keepalive_ms = 20;
  s_cfg.keepalive_timeout_ms = 500;
  s_cfg.accept_backlog = 16;
  /* 较小的流高水位更容易触发背压与窗口恢复路径。 */
  s_cfg.stream_tx_high_water = 128u * 1024u;
  s_cfg.conn_tx_high_water = 512u * 1024u;
  s_cfg.conn_tx_low_water = 128u * 1024u;

  /* 阶段 3：启动两个独立的事件管理器，分别承载服务端与客户端。 */
  mg_mgr_init(&s_server_mgr);
  mg_mgr_init(&s_client_mgr);
  if (mg_listen(&s_server_mgr, TEST_URL, on_server_net, NULL) == NULL) {
    fail("listen");
    return 1;
  }
  s_client_conn = yamux_connect(&s_client_mgr, TEST_URL, &s_cfg,
                                on_client_yamux, NULL, on_client_net, NULL);
  if (s_client_conn == NULL) {
    fail("connect");
    return 1;
  }

  /* 阶段 4：零超时轮询两个管理器，直到流全部结束且收到心跳，或超时失败。 */
  {
    uint64_t deadline = mg_millis() + 8000;
    while (!s_failed && mg_millis() < deadline &&
           (s_client_done < N_STREAMS || s_server_done < N_STREAMS ||
            s_ping_count < 1)) {
      mg_mgr_poll(&s_server_mgr, 0);
      mg_mgr_poll(&s_client_mgr, 0);
    }
  }

  /* 阶段 5：释放管理器后汇总断言结果。 */
  mg_mgr_free(&s_client_mgr);
  mg_mgr_free(&s_server_mgr);

  if (s_failed) return 1;
  if (s_client_done != N_STREAMS || s_server_done != N_STREAMS) {
    fprintf(stderr, "FAIL: streams not completed: client=%d server=%d\n",
            s_client_done, s_server_done);
    return 1;
  }
  if (s_ping_count < 1) {
    fprintf(stderr, "FAIL: keepalive pings not received (%d)\n", s_ping_count);
    return 1;
  }
  printf("PASS: %d streams, %u bytes each, %d pings\n", N_STREAMS, PAYLOAD_SIZE,
         s_ping_count);
  return 0;
}
