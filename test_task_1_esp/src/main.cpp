#include <Arduino.h>
#include <WiFi.h>

// ============================================================================
//  User config (tune here)
// ============================================================================

// Wi‑Fi
static constexpr const char *WIFI_SSID = "*your SSID*";
static constexpr const char *WIFI_PASS = "*your PASSWORD*";

// TCP (reliable control / status)
static constexpr const char *TCP_HOST = "192.168.0.108"; // server address
// static constexpr const char *TCP_HOST = "192.168.1.109"; // server address
static constexpr uint16_t TCP_PORT = 5002;               // server port

// UDP (one-way low-latency SET_ANGLE stream)
//  - server sends UDP datagrams to ESP:UDP_PORT
//  - ESP does NOT send anything back over UDP
static constexpr uint16_t UDP_PORT = 5002;

// DEBUG_LVL:
//   0 - no logs
//   1 - human-readable logs
//   2 - human-readable logs + raw command/response IDs
#ifndef DEBUG_LVL
#define DEBUG_LVL 2
#endif

// ============================================================================
//  Logging helpers
// ============================================================================

static void log(const char *message);

#if DEBUG_LVL >= 1
#define DBG_LOG(msg) log(msg)
#else
#define DBG_LOG(msg) do { } while (0)
#endif

#if DEBUG_LVL >= 2
#define DBG_LOG_ID(prefix, id)                         \
  do                                                   \
  {                                                    \
    char _b[192];                                      \
    snprintf(_b, sizeof(_b), "%s 0x%02X", prefix, id); \
    log(_b);                                           \
  } while (0)
#else
#define DBG_LOG_ID(prefix, id) do { } while (0)
#endif

// ============================================================================
//  Protocol (binary framing)
// ============================================================================

static constexpr uint8_t PROTO_SOF1 = 0xAA;
static constexpr uint8_t PROTO_SOF2 = 0x55;
static constexpr size_t PROTO_MAX_PAYLOAD = 64; // safety limit

// Command IDs (server -> ESP)
// NOTE:
//   - CMD_SET_ANGLE_SEQ_NO_ACK is delivered over UDP (preferred path)
//   - CMD_SET_ANGLE_ACK is delivered over TCP as a reliable fallback
static constexpr uint8_t CMD_SET_ANGLE_SEQ_NO_ACK = 0x01; // UDP only: seq+angle, no reply
static constexpr uint8_t CMD_SET_ANGLE_ACK = 0x02;        // TCP: angle only, reply with ACK
static constexpr uint8_t CMD_PING = 0x03;                 // TCP: reply with PONG
static constexpr uint8_t CMD_STATUS_REQ = 0x04;           // TCP: reply with STATUS_RSP
static constexpr uint8_t CMD_SET_HB_INTERVAL = 0x05;      // TCP: payload u16_le interval_ms, reply with ACK

// Response IDs (ESP -> server) [TCP only]
static constexpr uint8_t RSP_ACK = 0x82;
static constexpr uint8_t RSP_PONG = 0x83;
static constexpr uint8_t RSP_STATUS = 0x84;
static constexpr uint8_t RSP_ERROR = 0xE0;

// ACK result codes
static constexpr uint8_t ACK_OK = 0;
static constexpr uint8_t ACK_ERR_OUT_OF_RANGE = 1;
static constexpr uint8_t ACK_ERR_BAD_LEN = 2;
static constexpr uint8_t ACK_ERR_UNKNOWN_CMD = 3;

// Status payload versions
static constexpr uint8_t ESP_SW_VER = 1;
static constexpr uint8_t PROTO_VER_V1 = 1;
static constexpr uint8_t PROTO_VER = PROTO_VER_V1;

// UDP payload for CMD_SET_ANGLE_SEQ_NO_ACK:
//   seq_u16_le + angle_u16_le
static constexpr uint8_t UDP_SET_ANGLE_PAYLOAD_LEN = 4;

// ============================================================================
//  Servo / PWM config
// ============================================================================
static constexpr uint8_t SERVO_PIN = 19;

static constexpr uint8_t SERVO_LEDC_CHANNEL = 0;      // in ESP32, channels 0..15
static constexpr uint32_t SERVO_PWM_FREQ_HZ = 50;     // standard for many servos: 20ms period (50Hz), pulse 1..2ms
static constexpr uint8_t SERVO_PWM_RES_BITS = 16;     // 0..65535
static constexpr uint32_t SERVO_MIN_US = 550;        // min pulse width in microseconds - far left
static constexpr uint32_t SERVO_MAX_US = 2400;        // max pulse width in microseconds - far right
static constexpr uint32_t SERVO_PERIOD_US = 1000000UL / SERVO_PWM_FREQ_HZ; // impulse period in microseconds (20ms for 50Hz)
static constexpr uint32_t SERVO_MIN_ANGLE_DEG = 0;
static constexpr uint32_t SERVO_MAX_ANGLE_DEG = 180;

// Protocol-level angle range. It may be wider than the servo's physical range.
static constexpr uint16_t PROTO_MIN_ANGLE_DEG = 0;
static constexpr uint16_t PROTO_MAX_ANGLE_DEG = 360;

// Last angles (protocol vs actual servo target).
// - requested: as received in the payload (0..360)
// - target: what we actually apply to the servo after clamping to physical limits (0..180)
static uint16_t g_lastRequestedAngleDeg = 0;
static uint16_t g_lastTargetAngleDeg = 0;

// Coalesce SET_ANGLE commands within one TCP read burst:
// while we are draining the socket, we keep only the latest target and apply it once
// after the drain completes.
static bool g_angleCoalescePending = false;
static uint16_t g_angleCoalesceTargetDeg = 0;
static uint16_t g_angleCoalesceCount = 0;

static constexpr uint8_t LED_PIN = 2; // 

// ============================================================================
//  UDP receiver (low-latency angles)
// ============================================================================

static inline bool seq16_is_newer(uint16_t seq, uint16_t last)
{
  // Handles wrap-around.
  return (uint16_t)(seq - last) < 0x8000U;
}

static WiFiUDP g_udp;
static bool g_udpStarted = false;
static uint16_t g_udpLastSeq = 0;
static bool g_udpHasSeq = false;

// Coalesce UDP SET_ANGLE within one loop drain.
static bool g_udpAnglePending = false;
static uint16_t g_udpAngleTargetDeg = 0;
static uint16_t g_udpAngleSeq = 0;
static uint16_t g_udpAngleCoalesceCount = 0;

// ============================================================================
//  TCP client
// ============================================================================

WiFiClient client;

// Robust TCP reconnect parameters
static uint32_t g_tcpRetryDelayMs = 1000;            // current delay between attempts
static uint32_t g_tcpNextConnectAttemptMs = 0;       // when we are allowed to try again
static constexpr uint32_t TCP_RETRY_MIN_MS = 1000;
static constexpr uint32_t TCP_RETRY_MAX_MS = 20000;
static bool g_tcpWasConnected = false;

// ===================== STATUS coalesce / TX backpressure =====================
// If server sends STATUS_REQ too frequently, we reply at most once per interval.
static constexpr uint32_t STATUS_MIN_INTERVAL_MS = 100; // 10 responses/sec max
static uint32_t g_lastStatusSentMs = 0;
static bool g_statusPending = false;

// Heartbeat: send PONG periodically to help the server detect liveness.
static uint32_t g_heartbeatIntervalMs = 10000;
static uint32_t g_lastHeartbeatSentMs = 0;

// // RX instrumentation: detect long periods with no incoming bytes while TCP is connected.
// static unsigned long g_lastRxByteMs = 0;
// static unsigned long g_lastRxIdleLogMs = 0;
// static constexpr unsigned long RX_IDLE_WARN_MS = 400;
// static constexpr unsigned long RX_IDLE_LOG_THROTTLE_MS = 500;

// Safe write wrapper. On ESP32 (Arduino), WiFiClient inherits Print and has
// availableForWrite(). If the TX buffer is full, we skip sending to avoid
// blocking the main loop.
static bool client_write_all(const uint8_t *data, size_t len)
{
  if (!client.connected())
    return false;

  const int canWrite = client.availableForWrite();
  if (canWrite > 0 && (size_t)canWrite < len)
    return false;

  size_t off = 0;
  while (off < len)
  {
    const size_t written = client.write(data + off, len - off);
    if (written == 0)
      return false;
    off += written;

    const int canWriteMore = client.availableForWrite();
    if (canWriteMore > 0 && (size_t)canWriteMore < (len - off))
      return false;
  }

  return true;
}

static void log(const char *message)
{
  char line[192];
  const unsigned long t = millis();
  snprintf(line, sizeof(line), "T: %lu ms - %s", t, message ? message : "");
  Serial.println(line);
}

static void throttledLog(const char *message, unsigned long &lastLogTime, unsigned long interval = 500)
{
  if (millis() - lastLogTime >= interval){
    lastLogTime = millis();
    log(message);
  }
}

// --- CRC8 (CRC-8/ATM, poly=0x07, init=0x00) ---
// Table-driven implementation for speed.
static constexpr uint8_t CRC8_TABLE[256] = {
    0x00,0x07,0x0E,0x09,0x1C,0x1B,0x12,0x15,0x38,0x3F,0x36,0x31,0x24,0x23,0x2A,0x2D,
    0x70,0x77,0x7E,0x79,0x6C,0x6B,0x62,0x65,0x48,0x4F,0x46,0x41,0x54,0x53,0x5A,0x5D,
    0xE0,0xE7,0xEE,0xE9,0xFC,0xFB,0xF2,0xF5,0xD8,0xDF,0xD6,0xD1,0xC4,0xC3,0xCA,0xCD,
    0x90,0x97,0x9E,0x99,0x8C,0x8B,0x82,0x85,0xA8,0xAF,0xA6,0xA1,0xB4,0xB3,0xBA,0xBD,
    0xC7,0xC0,0xC9,0xCE,0xDB,0xDC,0xD5,0xD2,0xFF,0xF8,0xF1,0xF6,0xE3,0xE4,0xED,0xEA,
    0xB7,0xB0,0xB9,0xBE,0xAB,0xAC,0xA5,0xA2,0x8F,0x88,0x81,0x86,0x93,0x94,0x9D,0x9A,
    0x27,0x20,0x29,0x2E,0x3B,0x3C,0x35,0x32,0x1F,0x18,0x11,0x16,0x03,0x04,0x0D,0x0A,
    0x57,0x50,0x59,0x5E,0x4B,0x4C,0x45,0x42,0x6F,0x68,0x61,0x66,0x73,0x74,0x7D,0x7A,
    0x89,0x8E,0x87,0x80,0x95,0x92,0x9B,0x9C,0xB1,0xB6,0xBF,0xB8,0xAD,0xAA,0xA3,0xA4,
    0xF9,0xFE,0xF7,0xF0,0xE5,0xE2,0xEB,0xEC,0xC1,0xC6,0xCF,0xC8,0xDD,0xDA,0xD3,0xD4,
    0x69,0x6E,0x67,0x60,0x75,0x72,0x7B,0x7C,0x51,0x56,0x5F,0x58,0x4D,0x4A,0x43,0x44,
    0x19,0x1E,0x17,0x10,0x05,0x02,0x0B,0x0C,0x21,0x26,0x2F,0x28,0x3D,0x3A,0x33,0x34,
    0x4E,0x49,0x40,0x47,0x52,0x55,0x5C,0x5B,0x76,0x71,0x78,0x7F,0x6A,0x6D,0x64,0x63,
    0x3E,0x39,0x30,0x37,0x22,0x25,0x2C,0x2B,0x06,0x01,0x08,0x0F,0x1A,0x1D,0x14,0x13,
    0xAE,0xA9,0xA0,0xA7,0xB2,0xB5,0xBC,0xBB,0x96,0x91,0x98,0x9F,0x8A,0x8D,0x84,0x83,
    0xDE,0xD9,0xD0,0xD7,0xC2,0xC5,0xCC,0xCB,0xE6,0xE1,0xE8,0xEF,0xFA,0xFD,0xF4,0xF3,
};

static uint8_t crc8_update(uint8_t crc, uint8_t data)
{
  return CRC8_TABLE[crc ^ data];
}

static uint8_t crc8_compute(const uint8_t *buf, size_t len)
{
  uint8_t crc = 0x00;
  for (size_t i = 0; i < len; i++)
    crc = crc8_update(crc, buf[i]);
  return crc;
}

static inline uint16_t read_u16_le(const uint8_t *p)
{
  return (uint16_t)p[0] | ((uint16_t)p[1] << 8);
}

static inline void write_u16_le(uint8_t *p, uint16_t v)
{
  p[0] = (uint8_t)(v & 0xFFU);
  p[1] = (uint8_t)((v >> 8) & 0xFFU);
}

static int8_t get_wifi_rssi_dbm()
{
  if (WiFi.status() != WL_CONNECTED)
    return (int8_t)-127;
  const int rssi = WiFi.RSSI();
  if (rssi < -127)
    return (int8_t)-127;
  if (rssi > 127)
    return (int8_t)127;
  return (int8_t)rssi;
}

// Build and send a binary frame: SOF1 SOF2 CMD LEN PAYLOAD CRC8
static bool proto_send_frame(uint8_t cmd, const uint8_t *payload, uint8_t len)
{
  uint8_t hdr[4];
  hdr[0] = PROTO_SOF1;
  hdr[1] = PROTO_SOF2;
  hdr[2] = cmd;
  hdr[3] = len;

  // CRC over header + payload
  uint8_t crc = 0x00;
  for (size_t i = 0; i < sizeof(hdr); i++)
    crc = crc8_update(crc, hdr[i]);
  for (uint8_t i = 0; i < len; i++)
    crc = crc8_update(crc, payload[i]);

  // Try to send without blocking.
  // If TX buffer is full, drop this response (upper layer can retry).
  if (!client_write_all(hdr, sizeof(hdr)))
    return false;
  if (len > 0 && !client_write_all(payload, len))
    return false;
  if (!client_write_all(&crc, 1))
    return false;

  return true;
}

static void proto_send_error(uint8_t err, uint8_t cmd)
{
  uint8_t pl[2] = {err, cmd};
  (void)proto_send_frame(RSP_ERROR, pl, (uint8_t)sizeof(pl));
}

static void proto_send_ack(uint16_t angle, uint8_t result)
{
  uint8_t pl[3];
  write_u16_le(&pl[0], angle);
  pl[2] = result;
  (void)proto_send_frame(RSP_ACK, pl, (uint8_t)sizeof(pl));
}

static void proto_send_pong()
{
  (void)proto_send_frame(RSP_PONG, nullptr, 0);
}

static bool proto_send_status(uint16_t targetAngle)
{
  // STATUS payload v1:
  //   esp_sw_ver_u8,
  //   proto_ver_u8,
  //   requested_angle_u16,
  //   target_angle_u16,
  //   flags_u8,
  //   rssi_i8
  uint8_t pl[8]; // payload buffer
  pl[0] = ESP_SW_VER;
  pl[1] = PROTO_VER;
  write_u16_le(&pl[2], g_lastRequestedAngleDeg);
  write_u16_le(&pl[4], targetAngle);

  // flags:
  //   bit0 server_connected
  //   bit1 eth_reserved
  //   bit2 wifi_connected
  //   bits3..7 reserved
  uint8_t flags = 0;
  if (client.connected())
    flags |= (1U << 0);
  if (WiFi.status() == WL_CONNECTED)
    flags |= (1U << 2);
  pl[6] = flags;

  pl[7] = (uint8_t)get_wifi_rssi_dbm();

  bool res = proto_send_frame(RSP_STATUS, pl, (uint8_t)sizeof(pl));
  log(res ? "Sent STATUS response" : "Failed to send STATUS response");
  return res;
}

// Convert microseconds to duty value for PWM.
static uint32_t usToDuty(uint32_t pulseUs)
{
  // duty = pulseUs / periodUs * (2^res - 1)
  const uint32_t maxDuty = (1UL << SERVO_PWM_RES_BITS) - 1;
  if (pulseUs > SERVO_PERIOD_US)
    pulseUs = SERVO_PERIOD_US;
  return (uint32_t)((uint64_t)pulseUs * maxDuty / SERVO_PERIOD_US);
}

static void servoWriteUs(uint32_t pulseUs)
{
  ledcWrite(SERVO_LEDC_CHANNEL, usToDuty(pulseUs)); // call to set pulse width
}

// Current target position (in microseconds). We update PWM only when it changes
// to avoid constantly rewriting duty and making the servo jitter.
static uint32_t g_servoTargetUs = SERVO_MIN_US;

static void servoSetTargetUs(uint32_t targetUs)
{
  if (targetUs == g_servoTargetUs)
    return;
  g_servoTargetUs = targetUs;
  servoWriteUs(g_servoTargetUs);
}

static uint32_t servoAngleToPulseUs(int angleDeg)
{
  if (angleDeg < (int)SERVO_MIN_ANGLE_DEG)
    angleDeg = (int)SERVO_MIN_ANGLE_DEG;
  if (angleDeg > (int)SERVO_MAX_ANGLE_DEG)
    angleDeg = (int)SERVO_MAX_ANGLE_DEG;

  // Linear interpolation between SERVO_MIN_US and SERVO_MAX_US.
  const uint32_t range = SERVO_MAX_US - SERVO_MIN_US;
  return SERVO_MIN_US + (uint32_t)((uint64_t)range * (uint32_t)angleDeg / SERVO_MAX_ANGLE_DEG);
}

static void servoAngle(int angleDeg)
{
  servoSetTargetUs(servoAngleToPulseUs(angleDeg));

  if (DEBUG_LVL == 0)
    return;

  static unsigned long lastAngleSetTimeMs = 0;
  const unsigned long now = millis();
  const unsigned long dt = now - lastAngleSetTimeMs;
  lastAngleSetTimeMs = now;

  char msg[64];
  if (DEBUG_LVL >= 2)
    snprintf(msg, sizeof(msg), "Servo angle: %d deg (+%lums)", angleDeg, dt);
  else
    snprintf(msg, sizeof(msg), "Servo angle: %d deg", angleDeg);

  DBG_LOG(msg);
}

// ===================== Non-blocking Wi-Fi reconnect =====================
static wl_status_t g_wifiLastStatus = WL_IDLE_STATUS;
static uint32_t g_wifiNextAttemptMs = 0;
static uint32_t g_wifiAttemptBackoffMs = 500; // grows up to max
static constexpr uint32_t WIFI_ATTEMPT_MIN_MS = 500;
static constexpr uint32_t WIFI_ATTEMPT_MAX_MS = 10000;

static void ensureWifiConnected()
{
  const uint32_t now = millis();
  const wl_status_t st = WiFi.status();

  // Log status transitions. Also count drops.
  if (st != g_wifiLastStatus)
  {
    char b[96];
    snprintf(b, sizeof(b), "WiFi status: %d -> %d", (int)g_wifiLastStatus, (int)st);
    log(b);
    g_wifiLastStatus = st;
  }

  if (st == WL_CONNECTED)
  {
    digitalWrite(LED_PIN, HIGH);
    g_wifiAttemptBackoffMs = WIFI_ATTEMPT_MIN_MS;
    g_wifiNextAttemptMs = 0;
    return;
  }

  digitalWrite(LED_PIN, LOW);

  // Rate-limit WiFi.begin() attempts.
  if ((int32_t)(now - g_wifiNextAttemptMs) < 0)
    return;

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true); 
  WiFi.setSleep(false);
  WiFi.begin(WIFI_SSID, WIFI_PASS);

  g_wifiNextAttemptMs = now + g_wifiAttemptBackoffMs;
  g_wifiAttemptBackoffMs = (g_wifiAttemptBackoffMs < WIFI_ATTEMPT_MAX_MS) ? (g_wifiAttemptBackoffMs * 2) : WIFI_ATTEMPT_MAX_MS;

  char b[128];
  snprintf(b, sizeof(b), "WiFi.begin() called; next attempt in %lu ms", (unsigned long)(g_wifiNextAttemptMs - now));
  log(b);
}

// ===================== TCP reconnect =====================
static void ensureTcpConnected()
{
  if (client.connected())
  {
    g_tcpWasConnected = true;
    return;
  }

  const uint32_t now = millis();
  if (g_tcpWasConnected)
  {
    g_tcpWasConnected = false;

    const IPAddress ip = WiFi.localIP();
    char b[192];
    snprintf(
        b,
        sizeof(b),
        "TCP disconnected; wifi=%d local_ip=%u.%u.%u.%u next_retry_in=%ld ms",
        (int)WiFi.status(),
        ip[0],
        ip[1],
        ip[2],
        ip[3],
        (long)((int32_t)g_tcpNextConnectAttemptMs - (int32_t)now));
    log(b);
  }

  if ((int32_t)(now - g_tcpNextConnectAttemptMs) < 0)
    return; // it's too early to reconnect

  {
    const IPAddress ip = WiFi.localIP();
    char b[192];
    snprintf(
        b,
        sizeof(b),
        "TCP connect attempt -> %s:%u from %u.%u.%u.%u (retry_delay=%lu ms)",
        TCP_HOST,
        (unsigned)TCP_PORT,
        ip[0],
        ip[1],
        ip[2],
        ip[3],
        (unsigned long)g_tcpRetryDelayMs);
    log(b);
  }

  client.stop();

  const bool ok = client.connect(TCP_HOST, TCP_PORT);
  if (ok)
  {
    g_tcpRetryDelayMs = TCP_RETRY_MIN_MS;
    g_tcpNextConnectAttemptMs = now; // already connected

    // A fresh TCP session means the socket-server may have restarted.
    // Reset UDP sequence tracking so the next control packet is accepted
    // even if the server-side seq counter started from a new epoch.
    g_udpHasSeq = false;
    g_udpLastSeq = 0;
    g_udpAnglePending = false;
    g_udpAngleCoalesceCount = 0;

    // Reset RX timing on a fresh connection.
    // g_lastRxByteMs = millis();

    g_tcpWasConnected = true;

    {
      const IPAddress ip = WiFi.localIP();
      char b[192];
      snprintf(
          b,
          sizeof(b),
          "TCP connected -> %s:%u from %u.%u.%u.%u",
          TCP_HOST,
          (unsigned)TCP_PORT,
          ip[0],
          ip[1],
          ip[2],
          ip[3]);
      log(b);
    }

    DBG_LOG("TCP connected");
  }
  else
  {
    // Switch to retry attempts with backoff.
    const uint32_t retryDelayMs = g_tcpRetryDelayMs;
    g_tcpNextConnectAttemptMs = now + retryDelayMs;
    g_tcpRetryDelayMs = (g_tcpRetryDelayMs < TCP_RETRY_MAX_MS) ? (g_tcpRetryDelayMs * 2) : TCP_RETRY_MAX_MS;

    char b[160];
    snprintf(
        b,
        sizeof(b),
        "TCP connect failed -> %s:%u; next retry in %lu ms",
        TCP_HOST,
        (unsigned)TCP_PORT,
        (unsigned long)retryDelayMs);
    log(b);
  }
}

// --- Binary protocol parser ---
// Frame v1:
//   SOF1(0xAA) SOF2(0x55) CMD LEN PAYLOAD... CRC8
// CRC8 is computed over bytes [SOF1..end of PAYLOAD] (CRC byte excluded).
// Notes:
//  - We respond with ERROR_RSP only when CRC is OK, but CMD is unknown or LEN is invalid,
//    and only for commands that normally have a reply.

enum class RxState : uint8_t
{
  WaitSOF1 = 0,
  WaitSOF2,
  ReadCmd,
  ReadLen,
  ReadPayload,
  ReadCrc,
};

static RxState g_rxState = RxState::WaitSOF1; 
static uint8_t g_rxCmd = 0;
static uint8_t g_rxLen = 0;
static uint8_t g_rxPayload[PROTO_MAX_PAYLOAD];
static uint8_t g_rxPos = 0;
static uint8_t g_rxCrc = 0;

static void rx_reset()
{
  g_rxState = RxState::WaitSOF1;
  g_rxCmd = 0;
  g_rxLen = 0;
  g_rxPos = 0;
  g_rxCrc = 0;
}

static bool cmd_expects_reply(uint8_t cmd)
{
  // CMD_SET_ANGLE_SEQ_NO_ACK is UDP-only.
  return (cmd == CMD_SET_ANGLE_ACK) || (cmd == CMD_PING) || (cmd == CMD_STATUS_REQ) || (cmd == CMD_SET_HB_INTERVAL);
}

static const char *cmd_name(uint8_t cmd)
{
  switch (cmd)
  {
  case CMD_SET_ANGLE_SEQ_NO_ACK:
    return "SET_ANGLE_SEQ_NO_ACK";
  case CMD_SET_ANGLE_ACK:
    return "SET_ANGLE_ACK";
  case CMD_PING:
    return "PING";
  case CMD_STATUS_REQ:
    return "STATUS_REQ";
  case CMD_SET_HB_INTERVAL:
    return "SET_HB_INTERVAL";
  default:
    return "UNKNOWN";
  }
}

static bool validate_len(uint8_t cmd, uint8_t len)
{
  switch (cmd)
  {
  case CMD_SET_ANGLE_SEQ_NO_ACK:
    // UDP-only; do not accept over TCP
    return len == 0;
  case CMD_SET_ANGLE_ACK:
    return len == 2;
  case CMD_PING:
  case CMD_STATUS_REQ:
    return len == 0;
  case CMD_SET_HB_INTERVAL:
    return len == 2;
  default:
    return true;
  }
}

static void handle_frame(uint8_t cmd, const uint8_t *payload, uint8_t len)
{
  // Drop UDP-only command if it arrives over TCP (we don't want fallback here).
  if (cmd == CMD_SET_ANGLE_SEQ_NO_ACK)
    return;

  // DBG_LOG_ID("RX CMD", cmd);

  // Human-readable message (level>=1)
  if (DEBUG_LVL >= 1)
  {
    char msg[80];
    if (cmd == CMD_SET_ANGLE_ACK)
    {
      const uint16_t a = (len >= 2) ? read_u16_le(payload) : 0;
      snprintf(msg, sizeof(msg), "RX CMD 0x%02X %s angle=%u", cmd, cmd_name(cmd), (unsigned)a);
    }
    else
    {
      snprintf(msg, sizeof(msg), "RX CMD 0x%02X %s", cmd, cmd_name(cmd));
    }
    DBG_LOG(msg);
  }

  // Validate length for known commands.
  if (!validate_len(cmd, len))
  {
    if (cmd == CMD_SET_ANGLE_ACK)
    {
      // Return ACK with error result.
      proto_send_ack(0, ACK_ERR_BAD_LEN);
    }
    else if (cmd_expects_reply(cmd))
    {
      proto_send_error(ACK_ERR_BAD_LEN, cmd);
    }
    return;
  }

  if (cmd == CMD_SET_ANGLE_ACK)
  {
    const uint16_t angle = read_u16_le(payload);
    g_lastRequestedAngleDeg = angle;

    if (angle < PROTO_MIN_ANGLE_DEG || angle > PROTO_MAX_ANGLE_DEG)
    {
      proto_send_ack(angle, ACK_ERR_OUT_OF_RANGE);
      return;
    }

    uint16_t servoAngleDeg = angle;
    if (servoAngleDeg > SERVO_MAX_ANGLE_DEG)
      servoAngleDeg = SERVO_MAX_ANGLE_DEG;

    g_lastTargetAngleDeg = servoAngleDeg;

    // For ACK command apply immediately.
    servoAngle((int)servoAngleDeg);
    proto_send_ack(angle, ACK_OK);
    return;
  }

  if (cmd == CMD_PING)
  {
    proto_send_pong();
    return;
  }

  if (cmd == CMD_STATUS_REQ)
  {
    // Coalesce STATUS_REQ: if they arrive in a burst, respond once per interval.
    g_statusPending = true;
    return;
  }

  if (cmd == CMD_SET_HB_INTERVAL)
  {
    if (len != 2)
    {
      proto_send_error(ACK_ERR_BAD_LEN, cmd);
      return;
    }

    const uint16_t interval = read_u16_le(payload);
    // keep sane limits
    if (interval < 200 || interval > 60000)
    {
      proto_send_ack(interval, ACK_ERR_OUT_OF_RANGE);
      return;
    }

    g_heartbeatIntervalMs = (uint32_t)interval;
    proto_send_ack(interval, ACK_OK);
    return;
  }

  // Unknown command
  if (cmd_expects_reply(cmd))
  {
    proto_send_error(ACK_ERR_UNKNOWN_CMD, cmd);
  }
}

static void processIncomingCommands()
{
  // // If TCP is connected, but no bytes come for a long time — log it.
  // if (client.connected())
  // {
  //   const unsigned long now = millis();
  //   if (g_lastRxByteMs == 0)
  //     g_lastRxByteMs = now;

  //   const unsigned long idle = now - g_lastRxByteMs;
  //   if (idle >= RX_IDLE_WARN_MS && (now - g_lastRxIdleLogMs) >= RX_IDLE_LOG_THROTTLE_MS)
  //   {
  //     g_lastRxIdleLogMs = now;
  //     char b[160];
  //     snprintf(b, sizeof(b), "RX idle %lums (tcp=1 avail=%d wifi=%d)", idle, (int)client.available(), (int)WiFi.status());
  //     log(b);
  //   }
  // }

  // State machine that parses frames from a byte stream.
  while (client.connected() && client.available())
  {
    // g_lastRxByteMs = millis();

    const int bi = client.read();
    if (bi < 0)
      break;
    const uint8_t b = (uint8_t)bi;

    switch (g_rxState)
    {
    case RxState::WaitSOF1:
      if (b == PROTO_SOF1)
      {
        g_rxCrc = 0x00;
        g_rxCrc = crc8_update(g_rxCrc, b);
        g_rxState = RxState::WaitSOF2;
      }
      break;

    case RxState::WaitSOF2:
      if (b == PROTO_SOF2)
      {
        g_rxCrc = crc8_update(g_rxCrc, b);
        g_rxState = RxState::ReadCmd;
      }
      else
      {
        // If we got SOF1 again, stay in SOF2 search; otherwise reset.
        g_rxState = (b == PROTO_SOF1) ? RxState::WaitSOF2 : RxState::WaitSOF1;
        g_rxCrc = (b == PROTO_SOF1) ? crc8_update(0x00, b) : 0x00;
      }
      break;

    case RxState::ReadCmd:
      g_rxCmd = b;
      g_rxCrc = crc8_update(g_rxCrc, b);
      g_rxState = RxState::ReadLen;
      break;

    case RxState::ReadLen:
      g_rxLen = b;
      g_rxCrc = crc8_update(g_rxCrc, b);
      if (g_rxLen > PROTO_MAX_PAYLOAD)
      {
        // Invalid length: drop frame (no reply; CRC not read)
        rx_reset();
        break;
      }
      g_rxPos = 0;
      if (g_rxLen == 0)
        g_rxState = RxState::ReadCrc;
      else
        g_rxState = RxState::ReadPayload;
      break;

    case RxState::ReadPayload:
      g_rxPayload[g_rxPos++] = b;
      g_rxCrc = crc8_update(g_rxCrc, b);
      if (g_rxPos >= g_rxLen)
        g_rxState = RxState::ReadCrc;
      break;

    case RxState::ReadCrc:
    {
      const uint8_t rxCrcByte = b;
      const bool crcOk = (rxCrcByte == g_rxCrc);
      if (crcOk)
      {
        handle_frame(g_rxCmd, g_rxPayload, g_rxLen); // Process the valid frame
      }
      // On CRC fail: silently drop.
      rx_reset();
      break;
    }
    }
  }

  // If we received multiple SET_ANGLE frames in one TCP drain, apply only the last one.
  if (g_angleCoalescePending)
  {
    if (DEBUG_LVL >= 1)
    {
      char b[96];
      // Example: Coalesced SET_ANGLE burst: n=5, applied=42
      snprintf(b, sizeof(b), "Coalesced SET_ANGLE burst: n=%u, applied=%u", (unsigned)g_angleCoalesceCount, (unsigned)g_angleCoalesceTargetDeg);
      DBG_LOG(b);
    }

    servoAngle((int)g_angleCoalesceTargetDeg);
    g_angleCoalescePending = false;
    g_angleCoalesceCount = 0;
  }

  // If status is pending, send it with rate limiting.
  if (g_statusPending)
  {
    const uint32_t now = millis();
    if (now - g_lastStatusSentMs >= STATUS_MIN_INTERVAL_MS)
    {
      if (proto_send_status(g_lastTargetAngleDeg))
      {
        g_lastStatusSentMs = now;
        g_statusPending = false;
      }
      // If send failed due to backpressure, keep pending=true and retry later.
    }
  }
}

static bool parse_udp_frame(const uint8_t *buf, size_t n, uint8_t &outCmd, const uint8_t *&outPayload, uint8_t &outLen);


static void processIncomingUdpAngles()
{
  if (!g_udpStarted)
    return;

  while (true)
  {
    const int packetLen = g_udp.parsePacket();
    if (packetLen <= 0)
      break;

    uint8_t buf[64];
    const int rd = g_udp.read(buf, (packetLen > (int)sizeof(buf)) ? (int)sizeof(buf) : packetLen);
    if (rd <= 0)
      continue;

    uint8_t cmd = 0;
    const uint8_t *pl = nullptr;
    uint8_t ln = 0;
    if (!parse_udp_frame(buf, (size_t)rd, cmd, pl, ln))
      continue;

    if (cmd != CMD_SET_ANGLE_SEQ_NO_ACK)
      continue;

    if (ln != UDP_SET_ANGLE_PAYLOAD_LEN)
      continue;

    const uint16_t seq = read_u16_le(&pl[0]);
    const uint16_t angle = read_u16_le(&pl[2]);

    if (angle < PROTO_MIN_ANGLE_DEG || angle > PROTO_MAX_ANGLE_DEG)
      continue;

    if (g_udpHasSeq && !seq16_is_newer(seq, g_udpLastSeq))
      continue;

    g_udpLastSeq = seq;
    g_udpHasSeq = true;

    uint16_t servoAngleDeg = angle;
    if (servoAngleDeg > SERVO_MAX_ANGLE_DEG)
      servoAngleDeg = SERVO_MAX_ANGLE_DEG;

    g_lastRequestedAngleDeg = angle;
    g_lastTargetAngleDeg = servoAngleDeg;

    g_udpAngleSeq = seq;
    g_udpAngleTargetDeg = servoAngleDeg;
    g_udpAnglePending = true;
    g_udpAngleCoalesceCount++;
  }

  if (g_udpAnglePending)
  {
    if (DEBUG_LVL >= 1 && g_udpAngleCoalesceCount > 1)
    {
      char b[120];
      snprintf(b, sizeof(b), "Coalesced UDP SET_ANGLE: n=%u, seq=%u, applied=%u", (unsigned)g_udpAngleCoalesceCount, (unsigned)g_udpAngleSeq, (unsigned)g_udpAngleTargetDeg);
      DBG_LOG(b);
    }

    servoAngle((int)g_udpAngleTargetDeg);

    g_udpAnglePending = false;
    g_udpAngleCoalesceCount = 0;
  }
}

// ============================================================================
//  UDP helpers
// ============================================================================

static void ensureUdpStarted()
{
  if (g_udpStarted)
    return;

  // WiFi must be connected for UDP begin() to succeed reliably.
  if (WiFi.status() != WL_CONNECTED)
    return;

  const bool ok = g_udp.begin(UDP_PORT);
  if (ok)
  {
    g_udpStarted = true;
    g_udpHasSeq = false;
    DBG_LOG("UDP started");
  }
}

// Parse a datagram into protocol frame.
// Returns true if it is a valid frame with OK CRC.
static bool parse_udp_frame(const uint8_t *buf, size_t n, uint8_t &outCmd, const uint8_t *&outPayload, uint8_t &outLen)
{
  if (!buf || n < 5)
    return false;
  if (buf[0] != PROTO_SOF1 || buf[1] != PROTO_SOF2)
    return false;

  const uint8_t cmd = buf[2];
  const uint8_t ln = buf[3];
  if (ln > PROTO_MAX_PAYLOAD)
    return false;

  const size_t expected = 4u + (size_t)ln + 1u;
  if (n != expected)
    return false;

  const uint8_t rxCrc = buf[4u + (size_t)ln];

  uint8_t crc = 0x00;
  for (size_t i = 0; i < 4u + (size_t)ln; i++)
    crc = crc8_update(crc, buf[i]);

  if (crc != rxCrc)
    return false;

  outCmd = cmd;
  outLen = ln;
  outPayload = (ln > 0) ? (buf + 4) : nullptr;
  return true;
}


static void maybe_send_heartbeat()
{
  if (!client.connected())
    return;

  const uint32_t now = millis();
  if ((uint32_t)(now - g_lastHeartbeatSentMs) < g_heartbeatIntervalMs)
    return;

  g_lastHeartbeatSentMs = now;
  // Best-effort: do not block. If TX buffer is full, just skip.
  (void)proto_send_pong();
}

void setup()
{
  pinMode(LED_PIN, OUTPUT);
  digitalWrite(LED_PIN, LOW);

  Serial.begin(115200);
  delay(100);

  // PWM for the servo
  ledcSetup(SERVO_LEDC_CHANNEL, SERVO_PWM_FREQ_HZ, SERVO_PWM_RES_BITS);
  ledcAttachPin(SERVO_PIN, SERVO_LEDC_CHANNEL);
}

void loop()
{
  ensureWifiConnected();

  if (WiFi.status() == WL_CONNECTED)
  {
    ensureUdpStarted();
    ensureTcpConnected();
  }
  else
  {
    // Serial.println("!!! Wi-Fi not connected; skipping TCP connect and command processing");
    if (g_tcpWasConnected)
    {
      g_tcpWasConnected = false;
      log("TCP disconnected because Wi-Fi is down");
    }
    // If Wi‑Fi is down — reset TCP and backoff so that after recovery
    // we reconnect quickly without spamming connect().
    client.stop();
    g_tcpRetryDelayMs = TCP_RETRY_MIN_MS;
    g_tcpNextConnectAttemptMs = millis() + g_tcpRetryDelayMs;

    // UDP will be re-started after Wi-Fi reconnect.
    if (g_udpStarted)
    {
      g_udp.stop();
      g_udpStarted = false;
      g_udpHasSeq = false;
    }

    // IMPORTANT: do not block here (delay(3000) stalls loop and causes big TCP bursts).
    // Stay responsive; ensureWifiConnected() already rate-limits WiFi.begin().
    delay(5);
    return;
  }

  // UDP angles take priority to minimize latency.
  processIncomingUdpAngles();

  if (client.connected())
  {
    processIncomingCommands();
  }

  // Heartbeat must be sent even if no commands are coming in.
  maybe_send_heartbeat();

  delay(2);
}

