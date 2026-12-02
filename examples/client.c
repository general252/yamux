// Demonstrates opening several prioritized streams over one yamux connection.
#include "mongoose.h"
#include "yamux.h"

#define N_STREAMS 3

struct client_stream {
  const char *message;
  size_t sent;
  size_t received;
};

static struct client_stream s_streams[N_STREAMS];
static int s_done = 0;
static struct mg_connection *s_conn = NULL;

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

static void on_net_event(struct mg_connection *c, int ev, void *ev_data) {
  if (ev == MG_EV_CONNECT) {
    int i;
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
