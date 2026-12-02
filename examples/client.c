/*
 * 示例：在一条 yamux 连接上并发打开多条不同优先级的流。
 *
 * 参与方：
 *   1. 客户端（本程序）：主动连接 echo 服务端，使用奇流号，负责建流、发送、
 *      接收回显并完成半关闭。
 *   2. 服务端：按流原样回显客户端数据，使用偶流号。
 *   3. Mongoose 事件循环：驱动非阻塞连接、收发、定时心跳与超时。
 *
 * 完整通信流程（按时间顺序）：
 *   1. main() 初始化 yamux_config 与 mg_mgr，调用 yamux_connect() 建立连接；
 *      若使用 TLS，应在 on_net_event() 的 MG_EV_CONNECT 中调用 mg_tls_init()。
 *   2. 连接建立后触发 MG_EV_CONNECT，on_net_event() 连续打开 3 条流，优先级
 *      分别为 0、1、2。每条流发送 WINDOW_UPDATE[SYN，Length=窗口增量]。
 *   3. 服务端对每条流回送 WINDOW_UPDATE[SYN|ACK]，客户端收到
 *      YAMUX_EV_STREAM_OPENED，随即调用 send_more()。
 *   4. send_more() 先查询 yamux_stream_writable()，再把字符串写入流；写操作
 *      只把数据放入本地队列并预留对端窗口额度，真正的 DATA 帧由事件循环中的
 *      yx_flush() 按“优先级从高到低、同级轮转”的顺序发出。
 *   5. 服务端回显后，客户端收到 YAMUX_EV_STREAM_DATA，循环调用
 *      yamux_stream_read() 并打印。读取会触发 WINDOW_UPDATE 归还额度；若窗口
 *      耗尽则等 WINDOW_UPDATE，若本地队列触顶则等 WRITABLE，事件回调都会再次
 *      调用 send_more() 续发。
 *   6. 双方在 MG_EV_POLL 中发送 PING[SYN] 并等待 PING[ACK]；收到响应后派发
 *      YAMUX_EV_PING，示例中打印 ping_id 与 rtt_ms。
 *   7. 每条流收满预期字节后调用 yamux_stream_close() 发送 FIN；服务端补发
 *      FIN 后客户端收到 YAMUX_EV_STREAM_CLOSED。全部流关闭时设置
 *      c->is_closing，main() 的循环退出。
 *
 * 注意：所有事件回调都运行在 mg_mgr_poll() 所在线程，禁止在其中阻塞。
 */
#include "mongoose.h"
#include "yamux.h"

#define N_STREAMS 3

/* 每条流的应用状态：待发送消息、已发送字节数、已接收字节数。 */
struct client_stream {
  const char *message;
  size_t sent;
  size_t received;
};

static struct client_stream s_streams[N_STREAMS];
static int s_done = 0;
static struct mg_connection *s_conn = NULL;

/* 按当前可写额度继续发送，短写入后等待窗口或可写事件再次触发。 */
static void send_more(struct yamux_stream *st) {
  struct client_stream *cs = (struct client_stream *) yamux_stream_user_data(st);
  size_t room, n = 0;
  if (cs == NULL || cs->message == NULL) return;
  room = yamux_stream_writable(st);
  if (cs->sent >= strlen(cs->message) || room == 0) return;
  if (yamux_stream_write(st, cs->message + cs->sent,
                         strlen(cs->message) - cs->sent, &n) == YAMUX_OK) {
    cs->sent += n;
  }
}

/* yamux 事件处理器：对应流程说明中的第 3~7 步。 */
static void on_yamux_event(struct yamux_session *s, int ev,
                           const struct yamux_event_data *ed, void *udata) {
  (void) s;
  (void) udata;
  switch (ev) {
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
      s_done++;
      /* 所有流都结束后，标记连接关闭以退出事件循环。 */
      if (s_done == N_STREAMS && s_conn != NULL) s_conn->is_closing = 1;
      break;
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

/* 网络事件处理器：对应流程第 2 步，连接建立后立即打开全部流。 */
static void on_net_event(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_CONNECT) {
    int i;
    /* 优先级按 0、1、2 分配，验证多流并发与调度顺序。 */
    for (i = 0; i < N_STREAMS; i++) {
      struct yamux_stream *st =
          yamux_open_stream(yamux_session_from_conn(c), (uint8_t) (i % 4),
                            &s_streams[i]);
      if (st == NULL) {
        fprintf(stderr, "cannot open stream %d\n", i);
        c->is_closing = 1;
        return;
      }
    }
  } else if (ev == MG_EV_ERROR) {
    fprintf(stderr, "connect error: %s\n", (char *) ev_data);
  }
}

int main(int argc, char **argv) {
  struct mg_mgr mgr;
  struct yamux_config cfg;
  const char *url = argc > 1 ? argv[1] : "tcp://127.0.0.1:9000";
  static const char *messages[N_STREAMS] = {"hello from stream 0\n",
                                            "hello from stream 1\n",
                                            "hello from stream 2\n"};
  int i;
  for (i = 0; i < N_STREAMS; i++) {
    s_streams[i].message = messages[i];
  }
  yamux_config_init(&cfg);
  mg_mgr_init(&mgr);
  /* 连接助手内部会挂载会话；网络事件仍走 on_net_event，协议事件走 on_yamux_event。 */
  s_conn = yamux_connect(&mgr, url, &cfg, on_yamux_event, NULL, on_net_event,
                         NULL);
  if (s_conn == NULL) {
    fprintf(stderr, "cannot connect to %s\n", url);
    mg_mgr_free(&mgr);
    return 1;
  }
  /* 事件循环持续驱动收发，直到所有流都收到对端 FIN。 */
  while (s_done < N_STREAMS) mg_mgr_poll(&mgr, 50);
  mg_mgr_free(&mgr);
  return 0;
}
