import os
import socket
from flask import Flask, render_template, jsonify
from flask_socketio import SocketIO, emit

app = Flask(__name__)  # __name__ is used to locate the application root
app.config["SECRET_KEY"] = os.getenv("SECRET_KEY", "dev_secret_key")  # Should be overridden in production with a random value from a var from Docker secrets or similar.

# --- Engine.IO heartbeat (browser <-> Flask-SocketIO) ---
# Engine.IO sends periodic PINGs and expects PONGs to detect dead connections.
# These are NOT custom events; they are transport-level heartbeats.
PING_INTERVAL_SEC = float(os.getenv("PING_INTERVAL_SEC", "25"))
PING_TIMEOUT_SEC = float(os.getenv("PING_TIMEOUT_SEC", "20"))

# For Docker/simple deployments we allow all origins.
# "origin" == scheme + host + port (e.g. "http://localhost:5000").
socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    # Use gevent async server when available (good performance + stable latency for Socket.IO).
    async_mode="gevent",
    # async_mode="threading"
    path="/socket.io",
    ping_interval=PING_INTERVAL_SEC,
    ping_timeout=PING_TIMEOUT_SEC,
)

# Flask bind host/port (used by socketio.run). Keep defaults for non-Docker runs.
FLASK_RUN_HOST = os.getenv("FLASK_RUN_HOST", "0.0.0.0")
FLASK_RUN_PORT = int(os.getenv("FLASK_RUN_PORT", "5000"))

# --- Flask <-> socket-server (plain TCP), binary protocol v1 is described in README ---
SOCKET_HOST = os.getenv("SOCKET_HOST", "127.0.0.1")
SOCKET_PORT = int(os.getenv("SOCKET_PORT", "5001"))

# socket-server timeouts (seconds)
SOCKET_READ_TIMEOUT = float(os.getenv("SOCKET_READ_TIMEOUT", "3.0"))
SOCKET_CONNECT_TIMEOUT = float(os.getenv("SOCKET_CONNECT_TIMEOUT", "2.0"))

# --- WebSocket status push to browser ---
# We periodically request STATUS from socket-server and broadcast it to all connected WS clients.
WS_STATUS_PERIOD_SEC = float(os.getenv("WS_STATUS_PERIOD_SEC", "2.0"))

# --- Binary protocol (frame v1) ---
SOF1 = 0xAA
SOF2 = 0x55

CMD_SET_ANGLE = 0x01
CMD_SET_ANGLE_ACK = 0x02
CMD_PING = 0x03
CMD_STATUS_REQ = 0x04

RSP_ACK = 0x82
RSP_PONG = 0x83
RSP_STATUS = 0x84
RSP_ERROR = 0xE0

# ACK result codes
ACK_OK = 0
ACK_ERR_OUT_OF_RANGE = 1
ACK_ERR_BAD_LEN = 2
ACK_ERR_UNKNOWN_CMD = 3

# Local/server-side result codes (socket-server)
ACK_ERR_NO_ESP = 4
ACK_ERR_TIMEOUT = 5

# --- Flask -> socket-server SET_ANGLE (no ACK) ---
# CMD_SET_ANGLE (0x01) payload on the internal Flask link:
#   angle_u16_le


def _build_set_angle_payload(angle: int) -> bytes:
    return int(angle).to_bytes(2, "little", signed=False)


# --- CRC8 (CRC-8/ATM, poly=0x07, init=0x00) ---
_CRC8_TABLE = bytes([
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
])


def _crc8(data: bytes) -> int:
    crc = 0
    for b in data:
        crc = _CRC8_TABLE[crc ^ b]
    return crc


def _build_frame(cmd: int, payload: bytes = b"") -> bytes:
    if len(payload) > 255:
        raise ValueError("Payload too large")
    hdr = bytes([SOF1, SOF2, cmd, len(payload)])
    crc = _crc8(hdr + payload)
    return hdr + payload + bytes([crc])


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Socket closed")
        buf.extend(chunk)
    return bytes(buf)


def _recv_frame(sock: socket.socket) -> tuple[int, bytes]:
    # Read header
    hdr = _recv_exact(sock, 4)
    if hdr[0] != SOF1 or hdr[1] != SOF2:
        raise ValueError("Bad SOF")
    cmd = hdr[2]
    ln = hdr[3]
    payload = _recv_exact(sock, ln) if ln else b""
    crc_rx = _recv_exact(sock, 1)[0]
    crc_ok = crc_rx == _crc8(hdr + payload)
    if not crc_ok:
        raise ValueError("Bad CRC")
    return cmd, payload


def _send_to_socket_server(command: bytes, *, read_reply: bool) -> tuple[bool, bytes, str | None]:
    """Send a binary command to socket-server.

    Returns:
      (ok, reply_payload, error_kind)
      error_kind: None | 'connect' | 'timeout' | 'other'
    """
    try:
        with socket.create_connection((SOCKET_HOST, SOCKET_PORT), timeout=SOCKET_CONNECT_TIMEOUT) as client:
            client.settimeout(SOCKET_READ_TIMEOUT)
            client.sendall(command)
            if read_reply:
                rsp_cmd, rsp_payload = _recv_frame(client)
                # Return full response frame data to the caller for further parsing.
                return True, bytes([rsp_cmd]) + rsp_payload, None
            return True, b"", None

    except socket.timeout:
        return False, b"", "timeout"
    except OSError:
        return False, b"", "connect"
    except Exception:
        return False, b"", "other"

def _recv_frame_payload(reply: bytes) -> tuple[int, bytes]:
    """Helper: unpack response returned by _send_to_socket_server.

    Current contract: reply = bytes([rsp_cmd]) + rsp_payload
    """
    if not reply:
        return 0, b""
    return reply[0], reply[1:]


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/favicon.ico")
def favicon():
    from flask import send_from_directory

    return send_from_directory(os.path.join(app.root_path, "static"), "favicon.ico")


@app.route("/healthz", methods=["GET"])
def healthz():
    """Container healthcheck endpoint. Returns 200 when the Flask app is up.
    """
    payload: dict = {"status": "ok", "flask": "ok"}

    return jsonify(payload), 200


def _get_status_payload() -> tuple[dict, int]:
    """Internal helper: returns (json_payload, http_status_code).

    Used by both HTTP /status and WebSocket background push.
    """
    ok, reply, err_kind = _send_to_socket_server(_build_frame(CMD_STATUS_REQ), read_reply=True)
    if not ok:
        if err_kind == "timeout":
            return {"socket_server": "ok", "esp": "timeout", "esp_reply": ""}, 504
        if err_kind == "connect":
            return {"socket_server": "down", "esp": "unknown", "esp_reply": ""}, 503
        return {"socket_server": "error", "esp": "unknown", "esp_reply": ""}, 500

    rsp_cmd, payload = _recv_frame_payload(reply)

    if rsp_cmd == RSP_STATUS and len(payload) >= 8:
        sw_ver = payload[0]
        proto_ver = payload[1]
        requested_angle = int.from_bytes(payload[2:4], "little")
        target_angle = int.from_bytes(payload[4:6], "little")
        flags = payload[6]
        rssi = int.from_bytes(payload[7:8], "little", signed=True)

        esp_reply = {
            "sw_ver": sw_ver,
            "proto_ver": proto_ver,
            "requested_angle": requested_angle,
            "target_angle": target_angle,
            "flags": flags,
            "rssi": rssi,
        }

        return {
            "socket_server": "ok",
            "esp": "ok",
            "esp_reply": esp_reply,
        }, 200

    if rsp_cmd == RSP_ERROR and len(payload) >= 2:
        err_code = payload[0]
        err_cmd = payload[1]

        # Map socket-server local errors to explicit ESP state.
        if err_code == ACK_ERR_NO_ESP:
            esp_state = "down"
        elif err_code == ACK_ERR_TIMEOUT:
            esp_state = "timeout"
        else:
            esp_state = "unknown"

        return {
            "socket_server": "ok",
            "esp": esp_state,
            "esp_reply": {
                "error": err_code,
                "cmd": err_cmd,
            },
        }, 200

    return {
        "socket_server": "ok",
        "esp": "unknown",
        "esp_reply": {"raw_rsp_cmd": rsp_cmd, "raw_len": len(payload)},
    }, 200


def _status_pusher() -> None:
    """Background task: periodically queries ESP STATUS and broadcasts it to all Socket.IO clients.

    Here we send a Python dict via Socket.IO, and the library serializes it to JSON.

    --- How this appears in browser DevTools (WS frames) ---
    Socket.IO frames are text messages with numeric prefixes:
      - "40{...}"  : Socket.IO CONNECT packet (sent by client, answered by server with sid)
      - "42[...]"  : Socket.IO EVENT packet (namespace "/" by default)

    Each loop iteration below produces something like:
      42["status", {"socket_server":"ok", ...}]

    I.e. format: 42["<eventName>", <jsonPayload>]
    """
    while True:
        payload, _code = _get_status_payload()
        # WS frame emitted to all clients (default namespace "/"):
        #   42["status", {...payload...}]
        socketio.emit("status", payload, namespace="/")
        socketio.sleep(WS_STATUS_PERIOD_SEC)


@socketio.on("connect")
def ws_connect():
    # This handler runs AFTER the client has completed the Engine.IO + Socket.IO handshake.
    # In DevTools you will see something like:
    #   40{"sid":"kFtXW7lDTXrvOt36AAAL"}
    # This is the Socket.IO CONNECT packet + JSON handshake data (sid).
    # (Packet type 0x4 == "message" in Engine.IO, and "0" == connect in Socket.IO payload,
    # hence the leading "40".)

    # Start the pusher once when the first client connects.
    global _ws_pusher_started
    try:
        started = _ws_pusher_started
    except NameError:
        started = False

    if not started:
        _ws_pusher_started = True
        socketio.start_background_task(_status_pusher)

    # Sent to THIS client as a Socket.IO EVENT frame:
    #   42["hello", {"socket_server":"ok","esp":"ok",...}]
    payload, _code = _get_status_payload()
    emit("hello", payload)


@socketio.on("disconnect")
def ws_disconnect():
    # Triggered when the client disconnects.
    # Depending on timing, you may see Socket.IO disconnect frames in WS logs.
    pass


@socketio.on("set_angle")
def ws_set_angle(data):
    """WebSocket event: set servo angle (quiet mode: no ACK).

    --- How this appears in browser DevTools (WS frames) ---
    Client -> Server event (emitted by JS using socket.emit('set_angle', {...})):
      42["set_angle", {"angle": 123}]

    Server -> Client result event (emit below):
      42["set_angle_result", {"ok": true, "angle": 123, ...}]

    I.e. the generic Socket.IO event format is:
      42["<eventName>", <jsonPayload>]
    """
    angle = None
    if isinstance(data, dict):
        angle = data.get("angle")

    try:
        angle = int(angle)
    except (TypeError, ValueError):
        # Server -> client:
        #   42["set_angle_result", {"ok": false, "error": "..."}]
        emit("set_angle_result", {"ok": False, "error": "Invalid angle. Expected integer 0..180"})
        return

    if not 0 <= angle <= 180:
        # Server -> client:
        #   42["set_angle_result", {"ok": false, "error": "..."}]
        emit("set_angle_result", {"ok": False, "error": "Angle out of range. Expected 0..180"})
        return

    payload = _build_set_angle_payload(angle)

    # Default (current): quiet SET_ANGLE, no reply.
    command = _build_frame(CMD_SET_ANGLE, payload)
    ok, _reply, err_kind = _send_to_socket_server(command, read_reply=False)

    # Alternative (future): request ACK.
    # command = _build_frame(CMD_SET_ANGLE_ACK, payload)
    # ok, reply, err_kind = _send_to_socket_server(command, read_reply=True)
    # if ok:
    #     rsp_cmd, rsp_payload = _recv_frame_payload(reply)
    #     ... parse ACK and emit result ...

    if not ok:
        if err_kind == "timeout":
            emit("set_angle_result", {"ok": False, "error": "Timeout while waiting for socket server response"})
            return
        if err_kind == "connect":
            emit("set_angle_result", {"ok": False, "error": "Socket server is not reachable"})
            return
        emit("set_angle_result", {"ok": False, "error": "Unexpected error"})
        return

    # Server -> client success response:
    #   42["set_angle_result", {"ok": true, "angle": <angle>, "waited_reply": false}]
    emit(
        "set_angle_result",
        {
            "ok": True,
            "angle": angle,
            "waited_reply": False,
        },
    )


if __name__ == "__main__":
    # IMPORTANT: use SocketIO runner so WebSockets actually work.
    socketio.run(
        app,
        host=FLASK_RUN_HOST,
        port=FLASK_RUN_PORT,
        debug=True,
    )