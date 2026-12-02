// Multi-stream echo server over a single TCP connection.
// Build: cc examples/echo.c src/*.c vendor/mongoose/mongoose.c -Iinclude
//        -Ivendor/mongoose -lws2_32 -o yamux_echo
#include "mongoose.h"
#include "yamux.h"

struct echo_state {
  struct mg_iobuf pending;
};

static void flush_echo(struct yamux_stream *st) {
  struct echo_state *es = (struct echo_state *) yamux_stream_user_data(st);
  size_t n = 0;
  if (es == NULL) return;
  while (es->pending.len > 0) {
    if (yamux_stream_write(st, es->pending.buf, es->pending.len, &n) != YAMUX_OK ||
        n == 0) {
      break;  // Wait for WINDOW_UPDATE / WRITABLE
    }
    mg_iobuf_del(&es->pending, 0, n);
  }
}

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
  for (;;) mg_mgr_poll(&mgr, 50);
  mg_mgr_free(&mgr);
  return 0;
}
