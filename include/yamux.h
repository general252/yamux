// Yamux multiplexing library for Mongoose event-driven I/O.
// Protocol compatible with hashicorp/yamux v0 (12-byte big-endian header).
#ifndef YAMUX_H
#define YAMUX_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

struct mg_connection;
struct mg_mgr;
struct yamux_session;
struct yamux_stream;

#define YAMUX_VERSION 0
#define YAMUX_HEADER_SIZE 12u
#define YAMUX_DEFAULT_WINDOW (256u * 1024u)
#define YAMUX_MIN_WINDOW (256u * 1024u)
#define YAMUX_MAX_STREAMS 0x7ffffffeu

// Frame types, as defined by the Yamux specification.
enum yamux_frame_type {
  YAMUX_FRAME_DATA = 0,
  YAMUX_FRAME_WINDOW_UPDATE = 1,
  YAMUX_FRAME_PING = 2,
  YAMUX_FRAME_GOAWAY = 3
};

// Frame flags. SYN/ACK/FIN/RST may accompany data or window-update frames.
enum yamux_flag {
  YAMUX_FLAG_SYN = 0x1,
  YAMUX_FLAG_ACK = 0x2,
  YAMUX_FLAG_FIN = 0x4,
  YAMUX_FLAG_RST = 0x8
};

// GoAway error codes carried in the frame length field.
enum yamux_goaway_code {
  YAMUX_GOAWAY_NORMAL = 0,
  YAMUX_GOAWAY_PROTOCOL_ERROR = 1,
  YAMUX_GOAWAY_INTERNAL_ERROR = 2
};

// Stream lifecycle states (mirrors hashicorp/yamux).
enum yamux_stream_state {
  YAMUX_STREAM_INIT = 0,
  YAMUX_STREAM_SYN_SENT,
  YAMUX_STREAM_SYN_RECEIVED,
  YAMUX_STREAM_ESTABLISHED,
  YAMUX_STREAM_LOCAL_CLOSED,
  YAMUX_STREAM_REMOTE_CLOSED,
  YAMUX_STREAM_CLOSED,
  YAMUX_STREAM_RESET
};

// Error codes returned by the API.
enum yamux_error {
  YAMUX_OK = 0,
  YAMUX_ERR_INVALID = -1,
  YAMUX_ERR_NO_MEMORY = -2,
  YAMUX_ERR_CLOSED = -3,
  YAMUX_ERR_NO_WINDOW = -4,
  YAMUX_ERR_BUSY = -5,
  YAMUX_ERR_PROTOCOL = -6,
  YAMUX_ERR_TIMEOUT = -7,
  YAMUX_ERR_GOAWAY = -8
};

// Events delivered to yamux_event_handler.
enum yamux_event {
  YAMUX_EV_STREAM_ACCEPTED = 0, // Remote SYN arrived; call yamux_accept_stream()
  YAMUX_EV_STREAM_OPENED,       // Outbound stream received ACK
  YAMUX_EV_STREAM_DATA,         // New bytes are available: call yamux_stream_read()
  YAMUX_EV_STREAM_EOF,          // Remote FIN: no more inbound bytes
  YAMUX_EV_STREAM_CLOSED,       // Both sides closed; stream pointer becomes invalid
  YAMUX_EV_STREAM_RESET,        // RST received; stream pointer becomes invalid
  YAMUX_EV_WINDOW_UPDATE,       // Remote granted additional send credit
  YAMUX_EV_PING,                // Ping reply received
  YAMUX_EV_GOAWAY,              // GOAWAY received or sent
  YAMUX_EV_BACKPRESSURE,        // Local send queue crossed its high-water mark
  YAMUX_EV_WRITABLE,            // Local send queue drained below its low-water mark
  YAMUX_EV_ERROR                // Protocol/transport error
};

// Priority classes: 0 is highest. Equal-priority streams are served round-robin.
#define YAMUX_PRIO_COUNT 4u

struct yamux_header {
  uint8_t version;
  uint8_t type;
  uint16_t flags;
  uint32_t stream_id;
  uint32_t length;
};

struct yamux_event_data {
  struct yamux_stream *stream; // NULL for session-level events
  const uint8_t *data;         // Valid during YAMUX_EV_STREAM_DATA
  size_t len;                  // Payload length for DATA, code for GOAWAY/error
  uint32_t code;               // GOAWAY code or error code
  uint32_t ping_id;            // Ping identifier
  uint32_t rtt_ms;             // Round-trip time for YAMUX_EV_PING
};

typedef void (*yamux_event_handler)(struct yamux_session *s, int ev,
                                    const struct yamux_event_data *ed,
                                    void *user_data);

struct yamux_config {
  bool is_client;                     // Client uses odd stream IDs, server even
  uint32_t initial_window;            // Bytes of credit assumed initially (256K)
  uint32_t max_window;                // Largest advertised receive window
  uint16_t accept_backlog;            // Max queued inbound streams
  uint32_t keepalive_ms;              // 0 disables keepalive
  uint32_t keepalive_timeout_ms;      // Ping reply timeout (fatal when exceeded)
  uint32_t stream_open_timeout_ms;    // 0 disables SYN ACK timeout
  uint32_t stream_close_timeout_ms;   // FIN timeout before RST; 0 disables
  uint32_t max_frame_size;            // Reject larger inbound frames
  uint32_t stream_tx_high_water;      // Per-stream pending bytes before backpressure
  uint32_t stream_tx_low_water;       // Resume threshold for a stream
  uint32_t conn_tx_high_water;        // mg_connection.send threshold; pauses socket reads
  uint32_t conn_tx_low_water;         // Threshold for resuming socket reads
};

// ---------------------------------------------------------------------------
// Frame codec (pure functions, useful for tests and custom transports)
// ---------------------------------------------------------------------------

void yamux_config_init(struct yamux_config *cfg);
void yamux_header_encode(uint8_t dst[YAMUX_HEADER_SIZE], uint8_t type,
                         uint16_t flags, uint32_t stream_id, uint32_t length);
int yamux_header_decode(const uint8_t src[YAMUX_HEADER_SIZE],
                        struct yamux_header *h);
size_t yamux_frame_encode(uint8_t *dst, size_t dst_len,
                          const struct yamux_header *h, const void *payload);
size_t yamux_frame_size(const struct yamux_header *h);
// Returns 1 when a complete frame is present, 0 when more bytes are needed,
// and -1 when the header is invalid. *payload points into src.
int yamux_frame_decode(const uint8_t *src, size_t len,
                       struct yamux_header *h, const uint8_t **payload);

// ---------------------------------------------------------------------------
// Session lifecycle and Mongoose integration
// ---------------------------------------------------------------------------

// Attach a yamux session to an existing Mongoose connection. The library
// installs itself as c->pfn; all API calls must run on the mg_mgr_poll thread.
struct yamux_session *yamux_attach(struct mg_connection *c,
                                   const struct yamux_config *cfg,
                                   yamux_event_handler handler, void *user_data);
// Detach without closing the underlying connection.
void yamux_detach(struct yamux_session *s);
struct mg_connection *yamux_session_conn(const struct yamux_session *s);
struct yamux_session *yamux_session_from_conn(const struct mg_connection *c);

// Convenience client helper. DNS/connect events are forwarded to net_fn if
// net_fn is non-NULL; otherwise a default logger is used.
struct mg_connection *yamux_connect(struct mg_mgr *mgr, const char *url,
                                    const struct yamux_config *cfg,
                                    yamux_event_handler handler, void *user_data,
                                    void (*net_fn)(struct mg_connection *, int,
                                                   void *),
                                    void *net_user_data);

// ---------------------------------------------------------------------------
// Stream API (non-blocking; all calls on the mg_mgr_poll thread)
// ---------------------------------------------------------------------------

struct yamux_stream *yamux_open_stream(struct yamux_session *s,
                                       uint8_t priority, void *user_data);
struct yamux_stream *yamux_accept_stream(struct yamux_session *s);
void yamux_stream_set_user_data(struct yamux_stream *st, void *user_data);
void *yamux_stream_user_data(const struct yamux_stream *st);
uint32_t yamux_stream_id(const struct yamux_stream *st);
int yamux_stream_state(const struct yamux_stream *st);
uint8_t yamux_stream_priority(const struct yamux_stream *st);
size_t yamux_stream_pending(const struct yamux_stream *st);
size_t yamux_stream_readable(const struct yamux_stream *st);
size_t yamux_stream_writable(const struct yamux_stream *st);

// Reads/writes as many bytes as currently possible. *n receives the count.
// Returns YAMUX_OK, YAMUX_ERR_NO_WINDOW (write), YAMUX_ERR_CLOSED or
// YAMUX_ERR_INVALID. A short write is normal under flow control.
int yamux_stream_read(struct yamux_stream *st, void *buf, size_t len, size_t *n);
int yamux_stream_write(struct yamux_stream *st, const void *buf, size_t len,
                       size_t *n);
int yamux_stream_close(struct yamux_stream *st);   // FIN, half-close
int yamux_stream_reset(struct yamux_stream *st);   // RST, hard close

// Session control.
int yamux_ping(struct yamux_session *s, uint32_t *ping_id);
int yamux_goaway(struct yamux_session *s, uint32_t code, bool close_conn);
int yamux_session_close(struct yamux_session *s);
bool yamux_session_is_closed(const struct yamux_session *s);
size_t yamux_session_num_streams(const struct yamux_session *s);

const char *yamux_error_str(int err);
const char *yamux_state_str(int state);
const char *yamux_event_str(int ev);

#ifdef __cplusplus
}
#endif
#endif  // YAMUX_H
