/*
 * WebSocket 传输集成测试：进程内同时启动 HTTP/WS 服务端与 yamux 客户端，
 * 验证在 WS BINARY 消息上承载的建流、窗口流控、回显与半关闭。
 *
 * 参与方：
 *   - 服务端：mg_http_listen() + yamux_ws_upgrade()，偶流号，逐流回显。
 *   - 客户端：yamux_connect() 显式选择 WS，奇流号，并发发送两条流。
 *
 * 流程：Upgrade 101 -> TRANSPORT_READY -> SYN/SYN+ACK -> DATA/WINDOW_UPDATE
 *       -> FIN -> CLOSED。与 TCP 测试共用同一套 yamux 状态机。
 */
#include "mongoose.h"
#include "yamux.h"

#include <stdio.h>
#include <string.h>

#define WS_URL "ws://127.0.0.1:19001/yamux"
#define N_STREAMS 2
#define PAYLOAD_SIZE (300u * 1024u)

static uint8_t s_payload[PAYLOAD_SIZE];
static struct mg_mgr s_server_mgr, s_client_mgr;
static struct mg_connection *s_client_conn;
static struct yamux_config s_cfg;
static int s_client_done, s_server_done, s_failed;

/* 服务端回显暂存区。 */
struct echo_state {
  struct mg_iobuf pending;
};

/* 客户端发送进度。 */
struct client_state {
  size_t sent;
  size_t received;
};

static void fail(const char *msg) {
  fprintf(stderr, "FAIL: %s\n", msg);
  s_failed = 1;
}

/* 服务端回写 pending，受窗口限制时等待事件重试。 */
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

/* 服务端协议事件。 */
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
        fail("ws accept oom");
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
        mg_iobuf_add(&es->pending, es->pending.len, buf, n);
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
    case YAMUX_EV_STREAM_CLOSED:
    case YAMUX_EV_STREAM_RESET: {
      struct echo_state *es =
          (struct echo_state *) yamux_stream_user_data(ed->stream);
      if (es != NULL) {
        mg_iobuf_free(&es->pending);
        mg_free(es);
      }
      s_server_done++;
      break;
    }
    case YAMUX_EV_ERROR:
      fail("server ws yamux error");
      break;
    default:
      break;
  }
}

/* 匹配 /yamux 路径后升级；其他请求返回 404。 */
static void on_server_net(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_HTTP_MSG) {
    struct mg_http_message *hm = (struct mg_http_message *) ev_data;
    if (mg_match(hm->uri, mg_str("/yamux"), NULL) == false) {
      mg_http_reply(c, 404, "", "not found\n");
      return;
    }
    if (yamux_ws_upgrade(c, hm, &s_cfg, on_server_yamux, NULL) == NULL) {
      fail("ws upgrade");
      c->is_closing = 1;
    }
  } else if (ev == MG_EV_ERROR) {
    fail("server ws listen error");
  }
}

/* 客户端按可写额度续发。 */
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

/* 客户端协议事件。 */
static void on_client_yamux(struct yamux_session *s, int ev,
                            const struct yamux_event_data *ed, void *udata) {
  (void) udata;
  switch (ev) {
    case YAMUX_EV_TRANSPORT_READY: {
      int i;
      if (yamux_session_transport(s) != YAMUX_TRANSPORT_WEBSOCKET) {
        fail("wrong transport type");
        return;
      }
      for (i = 0; i < N_STREAMS; i++) {
        struct client_state *cs =
            (struct client_state *) mg_calloc(1, sizeof(*cs));
        struct yamux_stream *st = yamux_open_stream(s, (uint8_t) i, cs);
        if (st == NULL) {
          mg_free(cs);
          fail("client open ws stream");
          if (s_client_conn != NULL) s_client_conn->is_closing = 1;
          return;
        }
      }
      break;
    }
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
            fail("ws echo payload mismatch");
          }
          cs->received += n;
          if (cs->received == PAYLOAD_SIZE) yamux_stream_close(ed->stream);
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
    case YAMUX_EV_STREAM_RESET:
      s_client_done++;
      if (s_client_done == N_STREAMS && s_client_conn != NULL) {
        s_client_conn->is_closing = 1;
      }
      break;
    case YAMUX_EV_ERROR:
      fail("client ws yamux error");
      break;
    default:
      break;
  }
}

static void on_client_net(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_ERROR) fail("client ws connect error");
  (void) c;
  (void) ev_data;
}

int main(void) {
  uint64_t deadline;
  int i;
  mg_log_set(MG_LL_NONE);
  for (i = 0; i < (int) PAYLOAD_SIZE; i++) {
    s_payload[i] = (uint8_t) (i % 251u);
  }
  yamux_config_init(&s_cfg);
  s_cfg.transport = YAMUX_TRANSPORT_WEBSOCKET;
  s_cfg.ws_subprotocol = "yamux";
  s_cfg.max_window = YAMUX_DEFAULT_WINDOW;
  s_cfg.max_frame_size = s_cfg.max_window;
  s_cfg.stream_tx_high_water = 128u * 1024u;
  s_cfg.conn_tx_high_water = 512u * 1024u;
  s_cfg.conn_tx_low_water = 128u * 1024u;

  mg_mgr_init(&s_server_mgr);
  mg_mgr_init(&s_client_mgr);
  if (mg_http_listen(&s_server_mgr, WS_URL, on_server_net, NULL) == NULL) {
    fail("ws listen");
    return 1;
  }
  s_client_conn = yamux_connect(&s_client_mgr, WS_URL, &s_cfg,
                                on_client_yamux, NULL, on_client_net, NULL);
  if (s_client_conn == NULL) {
    fail("ws connect");
    return 1;
  }

  deadline = mg_millis() + 8000;
  while (!s_failed && mg_millis() < deadline &&
         (s_client_done < N_STREAMS || s_server_done < N_STREAMS)) {
    mg_mgr_poll(&s_server_mgr, 0);
    mg_mgr_poll(&s_client_mgr, 0);
  }
  mg_mgr_free(&s_client_mgr);
  mg_mgr_free(&s_server_mgr);

  if (s_failed) return 1;
  if (s_client_done != N_STREAMS || s_server_done != N_STREAMS) {
    fprintf(stderr, "FAIL: ws streams not completed: client=%d server=%d\n",
            s_client_done, s_server_done);
    return 1;
  }
  printf("PASS: websocket transport, %d streams, %u bytes each\n", N_STREAMS,
         PAYLOAD_SIZE);
  return 0;
}
