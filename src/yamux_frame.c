/* 帧编解码实现：所有多字节字段按大端序读写。 */
#include "yamux.h"

#include <string.h>

/* 从两个字节解析大端 uint16。 */
static uint16_t be16(const uint8_t *p) {
  return (uint16_t) (((uint16_t) p[0] << 8) | (uint16_t) p[1]);
}

/* 从四个字节解析大端 uint32。 */
static uint32_t be32(const uint8_t *p) {
  return ((uint32_t) p[0] << 24) | ((uint32_t) p[1] << 16) |
         ((uint32_t) p[2] << 8) | (uint32_t) p[3];
}

/* 按大端序写入 uint16。 */
static void put16(uint8_t *p, uint16_t v) {
  p[0] = (uint8_t) (v >> 8);
  p[1] = (uint8_t) v;
}

/* 按大端序写入 uint32。 */
static void put32(uint8_t *p, uint32_t v) {
  p[0] = (uint8_t) (v >> 24);
  p[1] = (uint8_t) (v >> 16);
  p[2] = (uint8_t) (v >> 8);
  p[3] = (uint8_t) v;
}

/* 把配置恢复为默认值；客户端奇流号、30 秒心跳、256 KB 窗口。 */
void yamux_config_init(struct yamux_config *cfg) {
  if (cfg == NULL) return;
  memset(cfg, 0, sizeof(*cfg));
  cfg->is_client = true;
  cfg->transport = YAMUX_TRANSPORT_TCP; /* 默认 TCP，保持旧调用方行为不变 */
  cfg->ws_subprotocol = NULL;
  cfg->auto_reconnect = false;
  cfg->reconnect_min_ms = 500;
  cfg->reconnect_max_ms = 5000;
  cfg->initial_window = YAMUX_DEFAULT_WINDOW;
  cfg->max_window = YAMUX_DEFAULT_WINDOW;
  cfg->accept_backlog = 64;
  cfg->keepalive_ms = 30000;
  cfg->keepalive_timeout_ms = 10000;
  cfg->stream_open_timeout_ms = 75000;
  cfg->stream_close_timeout_ms = 300000;
  cfg->max_frame_size = YAMUX_DEFAULT_WINDOW;
  cfg->stream_tx_high_water = YAMUX_DEFAULT_WINDOW;
  cfg->stream_tx_low_water = YAMUX_DEFAULT_WINDOW / 4;
  cfg->conn_tx_high_water = 1024u * 1024u;
  cfg->conn_tx_low_water = 256u * 1024u;
}

/* 把逻辑帧头编码成 12 字节大端缓冲区。 */
void yamux_header_encode(uint8_t dst[YAMUX_HEADER_SIZE], uint8_t type,
                         uint16_t flags, uint32_t stream_id, uint32_t length) {
  dst[0] = YAMUX_VERSION;
  dst[1] = type;
  put16(dst + 2, flags);
  put32(dst + 4, stream_id);
  put32(dst + 8, length);
}

/* 解析帧头并做基础合法性检查；返回 0 成功，-1 表示非法。 */
int yamux_header_decode(const uint8_t src[YAMUX_HEADER_SIZE],
                        struct yamux_header *h) {
  if (src == NULL || h == NULL) return -1;
  h->version = src[0];
  h->type = src[1];
  h->flags = be16(src + 2);
  h->stream_id = be32(src + 4);
  h->length = be32(src + 8);
  if (h->version != YAMUX_VERSION) return -1;
  if (h->type > YAMUX_FRAME_GOAWAY) return -1;
  /* DATA / WINDOW_UPDATE 必须属于某条流；会话控制帧流号必须为 0。 */
  if (h->stream_id == 0 &&
      (h->type == YAMUX_FRAME_DATA || h->type == YAMUX_FRAME_WINDOW_UPDATE))
    return -1;
  return 0;
}

/* 只有 DATA 帧携带载荷；其他帧的 Length 是控制值而不是字节数。 */
static size_t frame_payload_len(const struct yamux_header *h) {
  return h->type == YAMUX_FRAME_DATA ? (size_t) h->length : 0;
}

/* 返回整帧字节数，供重组缓冲计算需要丢弃的长度。 */
size_t yamux_frame_size(const struct yamux_header *h) {
  return h != NULL ? YAMUX_HEADER_SIZE + frame_payload_len(h) : 0;
}

/* 把帧头与可选载荷写入目标缓冲区；空间不足或参数非法时返回 0。 */
size_t yamux_frame_encode(uint8_t *dst, size_t dst_len,
                          const struct yamux_header *h, const void *payload) {
  size_t plen;
  if (dst == NULL || h == NULL || dst_len < YAMUX_HEADER_SIZE) return 0;
  plen = frame_payload_len(h);
  if (plen > dst_len - YAMUX_HEADER_SIZE) return 0;
  if (plen > 0 && payload == NULL) return 0;
  yamux_header_encode(dst, h->type, h->flags, h->stream_id, h->length);
  if (plen > 0) memcpy(dst + YAMUX_HEADER_SIZE, payload, plen);
  return YAMUX_HEADER_SIZE + plen;
}

/* 从连续缓冲中尝试取出一帧，payload 指针直接指向 src 内部。 */
int yamux_frame_decode(const uint8_t *src, size_t len,
                       struct yamux_header *h, const uint8_t **payload) {
  size_t plen;
  if (src == NULL || h == NULL || payload == NULL) return -1;
  if (len < YAMUX_HEADER_SIZE) return 0;
  if (yamux_header_decode(src, h) != 0) return -1;
  plen = frame_payload_len(h);
  if (plen > len - YAMUX_HEADER_SIZE) return 0;
  *payload = plen > 0 ? src + YAMUX_HEADER_SIZE : NULL;
  return 1;
}

/* 以下三个函数把枚举值转换为便于日志输出的英文名称。 */
const char *yamux_error_str(int err) {
  switch (err) {
    case YAMUX_OK: return "ok";
    case YAMUX_ERR_INVALID: return "invalid argument";
    case YAMUX_ERR_NO_MEMORY: return "out of memory";
    case YAMUX_ERR_CLOSED: return "closed";
    case YAMUX_ERR_NO_WINDOW: return "flow-control window exhausted";
    case YAMUX_ERR_BUSY: return "backpressure";
    case YAMUX_ERR_PROTOCOL: return "protocol error";
    case YAMUX_ERR_TIMEOUT: return "timeout";
    case YAMUX_ERR_GOAWAY: return "peer sent GOAWAY";
    case YAMUX_ERR_TRANSPORT: return "transport error";
    default: return "unknown error";
  }
}

const char *yamux_state_str(int state) {
  switch (state) {
    case YAMUX_STREAM_INIT: return "INIT";
    case YAMUX_STREAM_SYN_SENT: return "SYN_SENT";
    case YAMUX_STREAM_SYN_RECEIVED: return "SYN_RECEIVED";
    case YAMUX_STREAM_ESTABLISHED: return "ESTABLISHED";
    case YAMUX_STREAM_LOCAL_CLOSED: return "LOCAL_CLOSED";
    case YAMUX_STREAM_REMOTE_CLOSED: return "REMOTE_CLOSED";
    case YAMUX_STREAM_CLOSED: return "CLOSED";
    case YAMUX_STREAM_RESET: return "RESET";
    default: return "UNKNOWN";
  }
}

const char *yamux_event_str(int ev) {
  switch (ev) {
    case YAMUX_EV_STREAM_ACCEPTED: return "STREAM_ACCEPTED";
    case YAMUX_EV_STREAM_OPENED: return "STREAM_OPENED";
    case YAMUX_EV_STREAM_DATA: return "STREAM_DATA";
    case YAMUX_EV_STREAM_EOF: return "STREAM_EOF";
    case YAMUX_EV_STREAM_CLOSED: return "STREAM_CLOSED";
    case YAMUX_EV_STREAM_RESET: return "STREAM_RESET";
    case YAMUX_EV_WINDOW_UPDATE: return "WINDOW_UPDATE";
    case YAMUX_EV_PING: return "PING";
    case YAMUX_EV_GOAWAY: return "GOAWAY";
    case YAMUX_EV_BACKPRESSURE: return "BACKPRESSURE";
    case YAMUX_EV_WRITABLE: return "WRITABLE";
    case YAMUX_EV_ERROR: return "ERROR";
    case YAMUX_EV_TRANSPORT_READY: return "TRANSPORT_READY";
    default: return "UNKNOWN";
  }
}

/* 传输类型字符串，仅用于日志与诊断。 */
const char *yamux_transport_str(int transport) {
  switch (transport) {
    case YAMUX_TRANSPORT_TCP: return "TCP";
    case YAMUX_TRANSPORT_WEBSOCKET: return "WEBSOCKET";
    default: return "UNKNOWN";
  }
}
