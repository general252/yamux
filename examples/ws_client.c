/*
 * 示例：通过 WebSocket 承载 yamux 的多优先级流客户端。
 *
 * 参与方：
 *   1. 客户端（本程序）：用 ws:// 连接 echo 服务端，使用奇流号建流。
 *   2. 服务端：在 HTTP Upgrade 后把每条流的数据原样回显。
 *   3. Mongoose：mg_ws_connect() 完成 HTTP 101 握手；mg_ws_cb 负责 WS 帧；
 *      yamux 只处理解封后的二进制消息。
 *
 * 完整通信流程（按时间顺序）：
 *   1. main() 显式设置 cfg.transport = YAMUX_TRANSPORT_WEBSOCKET，并调用
 *      yamux_connect(mgr, "ws://.../yamux", ...)。库内部改用 mg_ws_connect()，
 *      自动发送带 Sec-WebSocket-Key（及可选子协议）的 Upgrade 请求。
 *   2. 握手期间应用可能先调用 yamux_open_stream()；此时 SYN 帧会被暂存在
 *      tx_pending，不会错误地写成 WS 帧。
 *   3. 收到 101 后库派发 YAMUX_EV_TRANSPORT_READY，先排空暂存的 SYN，再由应用
 *      在该事件中打开全部业务流（本示例采用后者）。
 *   4. 服务端回 SYN|ACK 后收到 YAMUX_EV_STREAM_OPENED，send_more() 按可写额度
 *      写入消息；DATA 帧经 mg_ws_send(BINARY) 发出。
 *   5. 收到回显后在 YAMUX_EV_STREAM_DATA 中读取并校验，收满即调用
 *      yamux_stream_close() 发送 FIN；服务端补发 FIN 后流进入 CLOSED。
 *   6. 心跳与 TCP 承载时相同：yamux PING 是普通 BINARY 消息，不依赖 WS PING。
 *
 * 网络选择策略：在只允许 HTTP/HTTPS 出口的防火墙或代理环境中，优先使用
 * ws:// 或 wss://（443 端口）；内网低延迟场景可继续显式选择 TCP。
 */
#include "mongoose.h"
#include "yamux.h"

#define N_STREAMS 3

/* 每条流的应用状态。 */
struct client_stream {
  const char *message;
  size_t sent;
  size_t received;
};

static struct client_stream s_streams[N_STREAMS];
static int s_done;
static struct mg_connection *s_conn;

/* 按可写额度续发消息。 */
static void send_more(struct yamux_stream *st) {
  struct client_stream *cs =
      (struct client_stream *) yamux_stream_user_data(st);
  size_t room, n = 0;
  if (cs == NULL || cs->message == NULL) return;
  room = yamux_stream_writable(st);
  if (cs->sent >= strlen(cs->message) || room == 0) return;
  if (yamux_stream_write(st, cs->message + cs->sent,
                         strlen(cs->message) - cs->sent, &n) == YAMUX_OK) {
    cs->sent += n;
  }
}

/* 网络事件仅用于观察握手与错误；业务动作放在 TRANSPORT_READY 中。 */
static void on_net_event(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_ERROR) {
    fprintf(stderr, "ws connect error: %s\n", (char *) ev_data);
  }
  (void) c;
}

/* yamux 事件处理器，对应流程第 3~6 步。 */
static void on_yamux_event(struct yamux_session *s, int ev,
                           const struct yamux_event_data *ed, void *udata) {
  (void) udata;
  switch (ev) {
    case YAMUX_EV_TRANSPORT_READY: {
      int i;
      for (i = 0; i < N_STREAMS; i++) {
        struct yamux_stream *st =
            yamux_open_stream(s, (uint8_t) i, &s_streams[i]);
        if (st == NULL) {
          fprintf(stderr, "cannot open ws stream %d\n", i);
          if (s_conn != NULL) s_conn->is_closing = 1;
          return;
        }
      }
      break;
    }
    case YAMUX_EV_STREAM_OPENED:
      send_more(ed->stream);
      break;
    case YAMUX_EV_STREAM_DATA: {
      uint8_t buf[512];
      size_t n = 0;
      struct client_stream *cs =
          (struct client_stream *) yamux_stream_user_data(ed->stream);
      while (yamux_stream_read(ed->stream, buf, sizeof(buf), &n) == YAMUX_OK &&
             n > 0) {
        if (cs != NULL) {
          fwrite(buf, 1, n, stdout);
          cs->received += n;
          if (cs->received == strlen(cs->message)) {
            yamux_stream_close(ed->stream);
          }
        }
      }
      break;
    }
    case YAMUX_EV_WINDOW_UPDATE:
    case YAMUX_EV_WRITABLE:
      send_more(ed->stream);
      break;
    case YAMUX_EV_STREAM_EOF:
      yamux_stream_close(ed->stream);
      break;
    case YAMUX_EV_STREAM_CLOSED:
    case YAMUX_EV_STREAM_RESET:
      s_done++;
      if (s_done == N_STREAMS && s_conn != NULL) s_conn->is_closing = 1;
      break;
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

int main(int argc, char **argv) {
  struct mg_mgr mgr;
  struct yamux_config cfg;
  const char *url = argc > 1 ? argv[1] : "ws://127.0.0.1:9001/yamux";
  static const char *messages[N_STREAMS] = {"hello from ws stream 0\n",
                                            "hello from ws stream 1\n",
                                            "hello from ws stream 2\n"};
  int i;
  for (i = 0; i < N_STREAMS; i++) {
    s_streams[i].message = messages[i];
  }
  yamux_config_init(&cfg);
  cfg.transport = YAMUX_TRANSPORT_WEBSOCKET; /* 显式选择 WebSocket */
  cfg.ws_subprotocol = "yamux";
  mg_mgr_init(&mgr);
  s_conn = yamux_connect(&mgr, url, &cfg, on_yamux_event, NULL, on_net_event,
                         NULL);
  if (s_conn == NULL) {
    fprintf(stderr, "cannot connect to %s\n", url);
    mg_mgr_free(&mgr);
    return 1;
  }
  while (s_done < N_STREAMS) mg_mgr_poll(&mgr, 50);
  mg_mgr_free(&mgr);
  return 0;
}
