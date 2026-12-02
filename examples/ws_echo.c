/*
 * 示例：通过 WebSocket 承载 yamux 的多流回显服务端。
 *
 * 参与方：
 *   1. 客户端：用 ws:// 连接本服务端的 /yamux 路径，使用奇流号打开多条流。
 *   2. 服务端（本程序）：监听 HTTP/WebSocket 端口，使用偶流号逐流回显。
 *   3. Mongoose：mg_ws_cb 负责 HTTP 101 握手与 WS 帧解封，yamux 接管之上的多路复用。
 *
 * 完整通信流程（按时间顺序）：
 *   1. main() 用 mg_http_listen() 监听 ws:// 地址；客户端发起 HTTP Upgrade 请求。
 *   2. 服务端收到 MG_EV_HTTP_MSG，校验路径后调用 yamux_ws_upgrade()。该函数先
 *      安装 yamux 的 c->fn 钩子，再调用 mg_ws_upgrade() 发送 101 响应；
 *      握手成功时库向应用派发 YAMUX_EV_TRANSPORT_READY。
 *   3. 客户端在 YAMUX_EV_TRANSPORT_READY 中打开流，发送
 *      WINDOW_UPDATE[SYN，窗口增量]（封装为 WS BINARY 消息）。
 *   4. 服务端收到 YAMUX_EV_STREAM_ACCEPTED，调用 yamux_accept_stream() 回送
 *      WINDOW_UPDATE[SYN|ACK]，流进入 ESTABLISHED。
 *   5. 双方后续所有 yamux 帧都作为 WS BINARY 消息传输：DATA、WINDOW_UPDATE、
 *      PING/PONG、FIN、GOAWAY 的语义与 TCP 承载时完全一致。
 *   6. 服务端在 YAMUX_EV_STREAM_DATA 中读取并回显；收到 FIN 后排空 pending
 *      并补发 FIN；收到 WS CLOSE 控制帧时库派发 YAMUX_EV_ERROR。
 *
 * 构建：cc examples/ws_echo.c src/*.c vendor/mongoose/mongoose.c -Iinclude
 *       -Ivendor/mongoose -lws2_32 -o yamux_ws_echo
 */
#include "mongoose.h"
#include "yamux.h"

/* 每条流的回显暂存区，窗口耗尽时保留未发完的数据。 */
struct echo_state {
  struct mg_iobuf pending;
};

/* 尽量回写 pending；写不动时等待 WINDOW_UPDATE/WRITABLE 事件重试。 */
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

/* WS 上的 yamux 事件与 TCP 上完全一致，仅底层 framing 不同。 */
static void on_yamux_event(struct yamux_session *s, int ev,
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
      }
      break;
    }
    case YAMUX_EV_STREAM_DATA: {
      uint8_t buf[8192];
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
      break;
    }
    case YAMUX_EV_PING:
      printf("ws ping #%u rtt=%ums\n", ed->ping_id, ed->rtt_ms);
      break;
    case YAMUX_EV_ERROR:
      fprintf(stderr, "ws yamux error: %s\n", yamux_error_str((int) ed->code));
      break;
    default:
      break;
  }
}

/* HTTP/WebSocket 网络事件：只在匹配路径上升级并挂载 yamux。 */
static void on_net_event(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_HTTP_MSG) {
    struct mg_http_message *hm = (struct mg_http_message *) ev_data;
    struct yamux_config cfg;
    if (mg_match(hm->uri, mg_str("/yamux"), NULL) == false) {
      mg_http_reply(c, 404, "", "not found\n");
      return;
    }
    yamux_config_init(&cfg);
    cfg.is_client = false; /* 服务端使用偶流号 */
    cfg.transport = YAMUX_TRANSPORT_WEBSOCKET; /* 显式选择 WS */
    cfg.ws_subprotocol = "yamux";
    if (yamux_ws_upgrade(c, hm, &cfg, on_yamux_event, NULL) == NULL) {
      c->is_closing = 1;
    }
  } else if (ev == MG_EV_ERROR) {
    fprintf(stderr, "ws tcp error: %s\n", (char *) ev_data);
  }
}

int main(int argc, char **argv) {
  struct mg_mgr mgr;
  const char *url = argc > 1 ? argv[1] : "ws://127.0.0.1:9001";
  mg_mgr_init(&mgr);
  /* mg_http_listen 内部会安装 HTTP pfn；yamux_ws_upgrade 不会破坏它。 */
  if (mg_http_listen(&mgr, url, on_net_event, NULL) == NULL) {
    fprintf(stderr, "cannot listen on %s\n", url);
    mg_mgr_free(&mgr);
    return 1;
  }
  printf("yamux websocket echo listening on %s/yamux\n", url);
  for (;;) mg_mgr_poll(&mgr, 50);
  mg_mgr_free(&mgr);
  return 0;
}
