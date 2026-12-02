#ifndef YAMUX_INTERNAL_H
#define YAMUX_INTERNAL_H

#include "mongoose.h"
#include "yamux.h"

struct yamux_stream {
  uint32_t id;
  int state;
  uint8_t priority;
  uint32_t recv_window;  // Credit we have granted to the peer
  uint32_t send_window;  // Credit the peer granted us (reserved by tx bytes)
  struct mg_iobuf rx;    // Raw stream bytes waiting for the application
  struct mg_iobuf tx;    // Raw bytes waiting to be framed and sent
  bool local_fin;
  bool remote_fin;
  bool close_after_tx;
  bool queued_for_accept;
  bool backpressured;
  uint64_t close_deadline_ms;
  uint64_t created_ms;
  void *user_data;
  struct yamux_session *s;
  struct yamux_stream *next;        // Session stream list
  struct yamux_stream *accept_next; // Inbound accept queue
};

struct yamux_session {
  struct mg_connection *c;
  struct yamux_config cfg;
  yamux_event_handler handler;
  void *user_data;
  mg_event_handler_t prev_pfn;
  void *prev_pfn_data;

  struct mg_iobuf frame_rx;  // Partial bytes from the underlying connection
  struct yamux_stream *streams;
  struct yamux_stream *accept_head;
  struct yamux_stream *accept_tail;
  uint16_t accept_count;

  uint32_t next_stream_id;
  uint32_t next_ping_id;
  uint32_t ping_id_inflight;  // 0 means none outstanding
  uint64_t ping_sent_ms;

  uint64_t keepalive_expire;
  uint64_t ping_deadline;

  bool local_goaway;
  bool remote_goaway;
  bool closed;
  bool detaching;
  int last_error;
  uint8_t rr[YAMUX_PRIO_COUNT];  // Round-robin cursor per priority class
};

void yx_conn_handler(struct mg_connection *c, int ev, void *ev_data);

void yx_emit(struct yamux_session *s, int ev, struct yamux_stream *st,
             const uint8_t *data, size_t len, uint32_t code, uint32_t ping_id,
             uint32_t rtt_ms);
// Sends a control frame whose Length field carries `value` and has no payload.
int yx_send_value_frame(struct yamux_session *s, uint8_t type, uint16_t flags,
                        uint32_t stream_id, uint32_t value);
struct yamux_stream *yx_find_stream(struct yamux_session *s, uint32_t id);
int yx_process_frame(struct yamux_session *s, const struct yamux_header *h,
                     const uint8_t *payload);
void yx_flush(struct yamux_session *s);
void yx_update_backpressure(struct yamux_session *s);
void yx_maybe_window_update(struct yamux_stream *st);
void yx_remove_stream(struct yamux_stream *st, int final_event);
void yx_fail(struct yamux_session *s, int err, uint32_t code,
             const char *message);
void yx_tick(struct yamux_session *s, uint64_t now);

#endif  // YAMUX_INTERNAL_H
