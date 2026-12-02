/*
 * 示例：在单条 TCP/TLS 连接上提供多流回显的服务端。
 *
 * 参与方：
 *   1. 客户端：主动发起连接，使用奇流号打开多条 yamux 流并发送数据。
 *   2. 服务端（本程序）：监听端口，使用偶流号，逐流把收到的数据原样送回。
 *   3. Mongoose 事件循环：负责 socket 读写；yamux 会话挂在 c->pfn 上接管协议。
 *
 * 完整通信流程（按时间顺序）：
 *   1. main() 调用 mg_listen() 监听地址；收到 MG_EV_ACCEPT 后，on_net_event()
 *      调用 yamux_attach(..., is_client=false) 把会话挂到该连接。若需 TLS，
 *      应在 MG_EV_ACCEPT 中先调用 mg_tls_init()。
 *   2. 客户端完成 TCP/TLS 握手后，通过 yamux_open_stream() 发送
 *      WINDOW_UPDATE[SYN，Length=窗口增量] 请求建流。
 *   3. 服务端收到 SYN 后派发 YAMUX_EV_STREAM_ACCEPTED；应用必须调用
 *      yamux_accept_stream() 回送 WINDOW_UPDATE[SYN|ACK]，此后流进入 ESTABLISHED。
 *   4. 客户端用 yamux_stream_write() 发送 DATA 帧；服务端在 YAMUX_EV_STREAM_DATA
 *      中用 yamux_stream_read() 取走数据，追加到 pending 队列，再由 flush_echo()
 *      通过 yamux_stream_write() 回写 DATA 帧。
 *   5. 读取会触发 WINDOW_UPDATE 归还接收额度；若对端窗口耗尽，写操作返回
 *      YAMUX_ERR_NO_WINDOW，等待 WINDOW_UPDATE/WRITABLE 事件后继续发送。
 *      连接发送缓冲越过 conn_tx_high_water 时设置 c->is_full 暂停读，回落到
 *      conn_tx_low_water 时恢复，实现端到端背压。
 *   6. 双方在 MG_EV_POLL 中按 keepalive_ms 发送 PING[SYN]；对端回 PING[ACK]，
 *      收到 ACK 后派发 YAMUX_EV_PING，事件中携带 ping_id 与 rtt_ms。
 *   7. 客户端数据发完后调用 yamux_stream_close()，FIN 附在最后一片 DATA 上；
 *      服务端收到 YAMUX_EV_STREAM_EOF 后排空 pending 并调用 close() 补发 FIN；
 *      客户端收到 FIN 后派发 YAMUX_EV_STREAM_CLOSED，流指针随即失效。
 *   8. 应用可调用 yamux_session_close() 发送 GOAWAY；底层 MG_EV_CLOSE 会清理
 *      会话并向所有残留流派发 CLOSED 事件。
 *
 * 构建：cc examples/echo.c src/*.c vendor/mongoose/mongoose.c -Iinclude
 *       -Ivendor/mongoose -lws2_32 -o yamux_echo
 */
#include "mongoose.h"
#include "yamux.h"

/* 每条流独立的回显暂存区。保留 pending 是为了在窗口耗尽后继续发送。 */
struct echo_state {
  struct mg_iobuf pending;
};

/* 尽量把 pending 中的数据写回流；写不动时退出，等待事件再次触发。 */
static void flush_echo(struct yamux_stream *st) {
  struct echo_state *es = (struct echo_state *) yamux_stream_user_data(st);
  size_t n = 0;
  if (es == NULL) return;
  while (es->pending.len > 0) {
    if (yamux_stream_write(st, es->pending.buf, es->pending.len, &n) != YAMUX_OK ||
        n == 0) {
      break;  /* 等待 WINDOW_UPDATE 或 WRITABLE 后重试 */
    }
    mg_iobuf_del(&es->pending, 0, n);
  }
}

/* yamux 事件处理器：对应流程说明中的第 3~8 步。 */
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
      printf("ping #%u rtt=%ums\n", ed->ping_id, ed->rtt_ms);
      break;
    case YAMUX_EV_ERROR:
      fprintf(stderr, "yamux error: %s\n", yamux_error_str((int) ed->code));
      break;
    default:
      break;
  }
}

/* 网络事件处理器：对应流程说明第 1 步，接受连接后立即挂载会话。 */
static void on_net_event(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_ACCEPT) {
    struct yamux_config cfg;
    yamux_config_init(&cfg);
    cfg.is_client = false;
    cfg.max_window = 512u * 1024u;
    cfg.max_frame_size = cfg.max_window;
    if (yamux_attach(c, &cfg, on_yamux_event, NULL) == NULL) {
      c->is_closing = 1;
    }
  } else if (ev == MG_EV_ERROR) {
    fprintf(stderr, "tcp error: %s\n", (char *) ev_data);
  }
  (void) c;
}

int main(int argc, char **argv) {
  struct mg_mgr mgr;
  const char *url = argc > 1 ? argv[1] : "tcp://127.0.0.1:9000";
  mg_mgr_init(&mgr);
  if (mg_listen(&mgr, url, on_net_event, NULL) == NULL) {
    fprintf(stderr, "cannot listen on %s\n", url);
    mg_mgr_free(&mgr);
    return 1;
  }
  printf("yamux echo listening on %s\n", url);
  /* 所有 yamux 状态都由该事件循环驱动，阻塞在这里不会阻塞其他流。 */
  for (;;) mg_mgr_poll(&mgr, 50);
  mg_mgr_free(&mgr);
  return 0;
}
