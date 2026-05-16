'''
Async bridge between the Flask web backend and the ESP32 firmware.

Why this process exists:
    - Flask request handlers are short-lived and should not own a long-lived
        microcontroller socket.
    - ESP32 keeps one persistent TCP session for reliable commands and replies.
    - High-rate angle updates are sent over UDP for lower latency.

Traffic model:
    1. Flask opens a short-lived TCP connection to this service for each command.
    2. ESP32 maintains one long-lived TCP connection to this service.
    3. Reliable commands are serialized through one worker task so only one task
         ever reads from or writes to the shared ESP TCP socket at a time.
    4. Quiet SET_ANGLE commands are translated to UDP and sent directly to ESP32.

Binary protocol (frame v1):
    SOF1(0xAA) SOF2(0x55) CMD LEN PAYLOAD... CRC8
    CRC8 (CRC-8/ATM) is calculated over bytes [SOF1..end of PAYLOAD].

Environment variables:
    - FLASK_PORT (default 5001)
    - ESP_LISTEN_PORT (default 5002)
    - ESP_UDP_PORT (default = ESP_LISTEN_PORT)
    - ESP_STATUS_READ_TIMEOUT (default 2.0)
    - AUTO_SEND_ANGLE_ON_ESP_CONNECT (default 1)
'''

from __future__ import annotations

import os
import asyncio
import time
import socket
from dataclasses import dataclass
from typing import Optional

HOST = "0.0.0.0"

FLASK_PORT = int(os.getenv("FLASK_PORT", "5001"))
ESP_LISTEN_PORT = int(os.getenv("ESP_LISTEN_PORT", "5002"))
ESP_UDP_PORT = int(os.getenv("ESP_UDP_PORT", str(ESP_LISTEN_PORT)))

ESP_STATUS_READ_TIMEOUT = float(os.getenv("ESP_STATUS_READ_TIMEOUT", "2.0"))
if ESP_STATUS_READ_TIMEOUT > 2.0:
    ESP_STATUS_READ_TIMEOUT = 2.0

# Auto-send last angle on ESP connect is enabled by default.
AUTO_SEND_ANGLE_ON_ESP_CONNECT = os.getenv("AUTO_SEND_ANGLE_ON_ESP_CONNECT", "1") not in ("0", "false", "False")

# Heartbeat / liveness.
ESP_HEARTBEAT_INTERVAL = float(os.getenv("ESP_HEARTBEAT_INTERVAL", "10.0"))
ESP_HEARTBEAT_TIMEOUT = float(os.getenv("ESP_HEARTBEAT_TIMEOUT", "6.0"))
if ESP_HEARTBEAT_TIMEOUT < ESP_HEARTBEAT_INTERVAL * 2:
    ESP_HEARTBEAT_TIMEOUT = ESP_HEARTBEAT_INTERVAL * 2

# socketsrv owns the UDP sequence sent to ESP32, so Flask restarts do not reset it.
udp_seq_lock = asyncio.Lock()
udp_seq_u16 = 0


async def _next_udp_seq_u16() -> int:
    """Return the next UDP sequence number for ESP-bound SET_ANGLE packets."""
    global udp_seq_u16
    async with udp_seq_lock:
        udp_seq_u16 = (udp_seq_u16 + 1) & 0xFFFF
        return udp_seq_u16


# --- Binary protocol constants ---
SOF1 = 0xAA
SOF2 = 0x55

CMD_SET_ANGLE = 0x01             # UDP fast-path from Flask: angle only; socketsrv injects seq for ESP.
CMD_SET_ANGLE_ACK = 0x02         # TCP fallback: angle only (LEN=2) -> ACK
CMD_PING = 0x03
CMD_STATUS_REQ = 0x04
CMD_SET_HB_INTERVAL = 0x05       # payload: u16_le interval_ms

FLASK_SET_ANGLE_PAYLOAD_LEN = 2
UDP_SET_ANGLE_PAYLOAD_LEN = 4

RSP_ACK = 0x82
RSP_PONG = 0x83
RSP_STATUS = 0x84
RSP_ERROR = 0xE0

# STATUS payload identifiers
ESP_SW_VER = 1
PROTO_VER_V1 = 1
PROTO_VER = PROTO_VER_V1

# ACK result codes
ACK_OK = 0
ACK_ERR_OUT_OF_RANGE = 1
ACK_ERR_BAD_LEN = 2
ACK_ERR_UNKNOWN_CMD = 3

# Local/server-side result codes (not ESP firmware errors)
ACK_ERR_NO_ESP = 4
ACK_ERR_TIMEOUT = 5

PROTO_MAX_PAYLOAD = 64

# --- CRC8 lookup table (CRC-8/ATM) ---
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


def crc8(data: bytes) -> int:
    """Compute CRC-8/ATM for an already serialized frame body."""
    crc = 0
    for b in data:
        crc = _CRC8_TABLE[crc ^ b]
    return crc


def build_frame(cmd: int, payload: bytes = b"") -> bytes:
    """Serialize one protocol frame from command byte and payload bytes."""
    if len(payload) > 255:
        raise ValueError("Payload too large")
    hdr = bytes([SOF1, SOF2, cmd & 0xFF, len(payload) & 0xFF])
    c = crc8(hdr + payload)
    return hdr + payload + bytes([c])


def parse_frame(buf: bytes) -> tuple[int, bytes]:
    """Validate and unpack one full protocol frame already read from the wire."""
    if len(buf) < 5:
        raise ValueError("Too short")
    if buf[0] != SOF1 or buf[1] != SOF2:
        raise ValueError("Bad SOF")
    cmd = buf[2]
    ln = buf[3]
    if ln > 255:
        raise ValueError("Bad LEN")
    if len(buf) != 5 + ln:
        raise ValueError("Length mismatch")
    payload = buf[4:4 + ln]
    crc_rx = buf[-1]
    if crc_rx != crc8(buf[:-1]):
        raise ValueError("Bad CRC")
    return cmd, payload


def cmd_name(cmd: int) -> str:
    return {
        CMD_SET_ANGLE: "SET_ANGLE",
        CMD_SET_ANGLE_ACK: "SET_ANGLE_ACK",
        CMD_PING: "PING",
        CMD_STATUS_REQ: "STATUS_REQ",
        RSP_ACK: "ACK",
        RSP_PONG: "PONG",
        RSP_STATUS: "STATUS_RSP",
        RSP_ERROR: "ERROR_RSP",
    }.get(cmd, f"0x{cmd:02X}")


def expects_reply(cmd: int) -> bool:
    return cmd in (CMD_SET_ANGLE, CMD_SET_ANGLE_ACK, CMD_PING, CMD_STATUS_REQ, CMD_SET_HB_INTERVAL)


def validate_len(cmd: int, ln: int) -> bool:
    # What Flask sends to the socket-server.
    if cmd == CMD_SET_ANGLE:
        return ln == FLASK_SET_ANGLE_PAYLOAD_LEN
    if cmd == CMD_SET_ANGLE_ACK:
        return ln == 2
    if cmd in (CMD_PING, CMD_STATUS_REQ):
        return ln == 0
    if cmd in (CMD_SET_HB_INTERVAL,):
        return ln == 2
    return True


def _expected_rsp_for_req(cmd: int) -> Optional[int]:
    if cmd == CMD_STATUS_REQ:
        return RSP_STATUS
    if cmd == CMD_PING:
        return RSP_PONG
    if cmd in (CMD_SET_ANGLE_ACK, CMD_SET_HB_INTERVAL):
        return RSP_ACK
    return None


def _log(msg: str) -> None:
    try:
        print(f"[{time.strftime('%H:%M:%S')}+{int((time.time()%1)*1000):03d}] {msg}", flush=True)
    except Exception:
        pass


DEBUG_LVL = int(os.getenv("DEBUG_LVL", "1"))


@dataclass(slots=True)
class FlaskRequest:
    """One short-lived request received from Flask.

    Flask opens one TCP connection per command. The request handler parses that
    frame, stores the caller's StreamWriter here, and passes the object to the
    worker task that owns the shared ESP TCP session.
    """

    raw_frame: bytes
    cmd: int
    payload: bytes
    wait_reply: bool
    writer: asyncio.StreamWriter
    client_addr: tuple[str, int]
    created_monotonic: float


# --- ESP connection state (async) ---
esp_lock = asyncio.Lock()  # for safe access to esp_reader/esp_writer/esp_addr
esp_reader: Optional[asyncio.StreamReader] = None #
esp_writer: Optional[asyncio.StreamWriter] = None # us
esp_addr: Optional[tuple[str, int]] = None

# Last time (monotonic) we received a valid frame from ESP.
esp_last_seen_lock = asyncio.Lock()
esp_last_seen_monotonic: Optional[float] = None


async def _touch_esp_last_seen() -> None:
    global esp_last_seen_monotonic
    async with esp_last_seen_lock:
        esp_last_seen_monotonic = time.monotonic()


async def _get_esp_last_seen() -> Optional[float]:
    async with esp_last_seen_lock:
        return esp_last_seen_monotonic


async def _clear_esp_last_seen() -> None:
    global esp_last_seen_monotonic
    async with esp_last_seen_lock:
        esp_last_seen_monotonic = None


async def _get_esp_snapshot() -> tuple[Optional[asyncio.StreamReader], Optional[asyncio.StreamWriter], Optional[tuple[str, int]]]:
    """Read the current ESP connection tuple under the shared lock."""
    async with esp_lock:
        return esp_reader, esp_writer, esp_addr


async def _set_esp_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, _esp_addr: tuple[str, int]) -> None:
    """Install a new ESP TCP session and discard stale reply frames.

    This service accepts only one active ESP session at a time. If a new socket
    arrives, it replaces the previous one.
    """
    global esp_reader, esp_writer, esp_addr
    prev_writer: Optional[asyncio.StreamWriter]
    async with esp_lock:
        prev_writer = esp_writer
        esp_reader = reader
        esp_writer = writer
        esp_addr = _esp_addr

    if prev_writer is not None and prev_writer is not writer:
        try:
            _log("ESP: replacing previous TCP session with a new one")
            prev_writer.close()
            await prev_writer.wait_closed()
        except Exception:
            pass

    await _touch_esp_last_seen()
    dropped = await _drain_esp_reply_q()
    if dropped:
        _log(f"ESP: cleared {dropped} queued frame(s) on connect")


async def _drop_esp_conn_if_same(writer: asyncio.StreamWriter, *, reason: str) -> None:
    """Close the ESP session only if the supplied writer is still current.

    Multiple tasks can notice a disconnect around the same time. The identity
    check prevents an old task from closing a newer replacement connection.
    """
    global esp_reader, esp_writer, esp_addr
    closed = False
    async with esp_lock:
        if esp_writer is writer:
            try:
                _log(f"ESP: closing TCP session ({reason})")
                esp_writer.close()
                await esp_writer.wait_closed()
            except Exception:
                pass
            esp_reader = None
            esp_writer = None
            esp_addr = None
            closed = True
    await _clear_esp_last_seen()
    if closed:
        dropped = await _drain_esp_reply_q()
        if dropped:
            _log(f"ESP: cleared {dropped} queued frame(s) on disconnect")


# --- Request queues ---
# Flask handlers are short-lived; the worker task is long-lived. The queue is the
# hand-off point between them.
lo_q: "asyncio.Queue[FlaskRequest]" = asyncio.Queue()

# Used only to wake the worker when it is blocked waiting for queue activity.
wakeup_q: "asyncio.Queue[None]" = asyncio.Queue()

# Keep last angle frame for optional auto-send on ESP connect.
last_angle_lock = asyncio.Lock()
last_angle_frame: Optional[bytes] = None


async def _save_last_angle(angle_frame: bytes) -> None:
    """Remember the last angle command so it can be replayed after reconnect."""
    global last_angle_frame
    async with last_angle_lock:
        last_angle_frame = angle_frame


async def _get_last_angle() -> Optional[bytes]:
    """Return the cached last angle command, if any."""
    async with last_angle_lock:
        return last_angle_frame


async def _prepare_udp_set_angle_frame(raw_frame: bytes) -> Optional[bytes]:
    """Rewrite Flask's compact SET_ANGLE frame into ESP's UDP format.

    Flask sends only angle_u16. The socket server injects seq_u16 so the ESP
    firmware can reject out-of-order UDP packets.
    """
    try:
        cmd, payload = parse_frame(raw_frame)
    except Exception:
        return None

    if cmd != CMD_SET_ANGLE or len(payload) != FLASK_SET_ANGLE_PAYLOAD_LEN:
        return None

    seq = await _next_udp_seq_u16()
    rewritten_payload = seq.to_bytes(2, "little", signed=False) + payload
    return build_frame(cmd, rewritten_payload)


def _build_replay_frame(angle_frame: bytes) -> Optional[tuple[str, bytes]]:
    """Decide how a cached angle should be replayed after ESP reconnect.

    UDP-originated angles stay UDP. Reliable fallback angles stay TCP.
    """
    try:
        cmd, payload = parse_frame(angle_frame)
    except Exception:
        return None

    if cmd == CMD_SET_ANGLE:
        if len(payload) != UDP_SET_ANGLE_PAYLOAD_LEN:
            return None
        return "udp", angle_frame

    if cmd == CMD_SET_ANGLE_ACK:
        return "tcp", angle_frame

    return None


async def _send_and_close(writer: asyncio.StreamWriter, payload: bytes) -> None:
    """Send one response frame to Flask and close that short-lived socket."""
    try:
        writer.write(payload)
        await writer.drain()
    except Exception:
        pass
    try:
        writer.close()
        await writer.wait_closed()
    except Exception:
        pass


async def _send_udp_to_esp_async(frame: bytes) -> bool:
    """Send one UDP datagram to the IP of the currently connected ESP32."""
    _esp_reader, _esp_writer, _esp_addr = await _get_esp_snapshot()
    if not _esp_addr:
        return False

    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 16)
            sock.sendto(frame, (_esp_addr[0], ESP_UDP_PORT))
        finally:
            sock.close()
        return True
    except Exception as e:
        _log(f"UDP: failed to send to ESP: {e!r}")
        return False


# --- ESP RX dispatch (single-reader) ---
# Only one task may read from the shared ESP TCP socket. It pushes parsed frames
# into this queue so the worker can wait for replies without touching the socket
# directly.
esp_reply_q: "asyncio.Queue[bytes]" = asyncio.Queue(maxsize=200)


async def _drain_esp_reply_q() -> int:
    """Remove all queued reply frames, usually when a session is replaced."""
    dropped = 0
    while True:
        try:
            _ = esp_reply_q.get_nowait()
            dropped += 1
        except asyncio.QueueEmpty:
            return dropped


def _q_put_drop_oldest(q: "asyncio.Queue[bytes]", frame: bytes) -> None:
    try:
        q.put_nowait(frame)
    except asyncio.QueueFull:
        try:
            _ = q.get_nowait()
        except Exception:
            pass
        try:
            q.put_nowait(frame)
        except Exception:
            pass


async def _read_one_frame_from_esp(reader: asyncio.StreamReader) -> bytes:
    """Read exactly one protocol frame from the persistent ESP TCP stream."""
    hdr = await reader.readexactly(4)
    if hdr[0] != SOF1 or hdr[1] != SOF2:
        raise ValueError("Bad SOF from ESP")
    ln = hdr[3]
    if ln > PROTO_MAX_PAYLOAD:
        raise ValueError("LEN too large from ESP")
    payload = await reader.readexactly(ln) if ln else b""
    crc_b = await reader.readexactly(1)
    frame = hdr + payload + crc_b
    if frame[-1] != crc8(frame[:-1]):
        raise ValueError("Bad CRC from ESP")
    return frame


async def _esp_rx_loop(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Continuously read replies from ESP and publish them into esp_reply_q."""
    try:
        while True:
            frame = await _read_one_frame_from_esp(reader)
            await _touch_esp_last_seen()
            _q_put_drop_oldest(esp_reply_q, frame)
    except asyncio.IncompleteReadError:
        _log("ESP: TCP stream closed (EOF)")
    except Exception as e:
        _log(f"ESP: rx loop error: {e!r}")
    finally:
        try:
            esp_reply_q.put_nowait(b"")
        except Exception:
            pass
        await _drop_esp_conn_if_same(writer, reason="rx loop cleanup")


async def _wait_frame_from_queue(*, deadline_monotonic: float) -> Optional[bytes]:
    """Wait for any ESP frame until the deadline expires.

    A blank sentinel means the RX loop already detected that the TCP session is
    gone.
    """
    while True:
        now = time.monotonic()
        if now >= deadline_monotonic:
            return None
        timeout = min(0.2, max(0.0, deadline_monotonic - now))
        try:
            frame = await asyncio.wait_for(esp_reply_q.get(), timeout=timeout)
        except asyncio.TimeoutError:
            continue
        if not frame:
            raise ConnectionError("ESP32 connection closed")
        return frame


async def _wait_expected_rsp(*, deadline_monotonic: float, expected_rsp: int) -> Optional[bytes]:
    """Wait until a specific response type arrives or the deadline expires."""
    while True:
        frame = await _wait_frame_from_queue(deadline_monotonic=deadline_monotonic)
        if frame is None:
            return None
        try:
            c, _pl = parse_frame(frame)
        except Exception:
            continue
        if c != expected_rsp:
            continue
        return frame


async def esp_worker() -> None:
    """Own the reliable ESP TCP command path.

    The worker serializes all reliable commands, writes them to ESP32, waits for
    the matching reply, and returns that reply to the waiting Flask caller.
    """
    while True:
        lo_task = asyncio.create_task(lo_q.get())
        wake_task = asyncio.create_task(wakeup_q.get())
        done, pending = await asyncio.wait({lo_task, wake_task}, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        req = lo_task.result() if lo_task in done else None

        _esp_reader, _esp_writer, _esp_addr = await _get_esp_snapshot()
        if _esp_writer is None or _esp_reader is None:
            if req is not None:
                await _send_and_close(req.writer, build_frame(RSP_ERROR, bytes([ACK_ERR_NO_ESP, req.cmd & 0xFF])))
            await asyncio.sleep(0.05)
            continue

        if req is None:
            await asyncio.sleep(0)
            continue

        try:
            _esp_writer.write(req.raw_frame)
            await _esp_writer.drain()

            if not req.wait_reply:
                await _send_and_close(req.writer, build_frame(RSP_ACK, b""))
                continue

            expected_rsp = _expected_rsp_for_req(req.cmd)
            deadline = time.monotonic() + ESP_STATUS_READ_TIMEOUT

            frame = await _wait_expected_rsp(deadline_monotonic=deadline, expected_rsp=expected_rsp) if expected_rsp else await _wait_frame_from_queue(deadline_monotonic=deadline)

            if frame is None:
                await _send_and_close(req.writer, build_frame(RSP_ERROR, bytes([ACK_ERR_TIMEOUT, req.cmd & 0xFF])))
                continue

            await _send_and_close(req.writer, frame)

        except ConnectionError as e:
            _log(f"ESP_WORKER: observed closed ESP TCP session while handling {cmd_name(req.cmd)}: {e!r}")
            try:
                await _send_and_close(req.writer, build_frame(RSP_ERROR, bytes([ACK_ERR_NO_ESP, req.cmd & 0xFF])))
            finally:
                await _drop_esp_conn_if_same(_esp_writer, reason=f"worker observed closed connection during {cmd_name(req.cmd)}")
        except Exception as e:
            _log(f"ESP_WORKER: ERROR while handling {cmd_name(req.cmd)}: {e!r}")
            try:
                await _send_and_close(req.writer, build_frame(RSP_ERROR, bytes([ACK_ERR_NO_ESP, req.cmd & 0xFF])))
            finally:
                await _drop_esp_conn_if_same(_esp_writer, reason=f"worker exception during {cmd_name(req.cmd)}: {e!r}")


async def handle_esp_client(reader: asyncio.Stream.Reader, writer: asyncio.Stream.Writer) -> None:
    """Handle the long-lived TCP connection initiated by ESP32."""
    _esp_addr = writer.get_extra_info("peername")
    addr2 = (_esp_addr[0], _esp_addr[1]) if _esp_addr else ("?", 0)
    _log(f"ESP: connected from {addr2[0]}:{addr2[1]}")

    await _set_esp_conn(reader, writer, addr2)

    if AUTO_SEND_ANGLE_ON_ESP_CONNECT:
        last = await _get_last_angle()
        if last is not None:
            try:
                _log("ESP: auto-send last SET_ANGLE on connect")
                replay = _build_replay_frame(last)
                if replay is not None:
                    transport, replay_frame = replay
                    if transport == "udp":
                        await _send_udp_to_esp_async(replay_frame)
                    else:
                        writer.write(replay_frame)
                        await writer.drain()
            except Exception:
                pass

    rx_task = asyncio.create_task(_esp_rx_loop(reader, writer))

    try:
        await rx_task
    finally:
        if not rx_task.done():
            rx_task.cancel()
        _log("ESP: disconnected")
        await _drop_esp_conn_if_same(writer, reason="handler cleanup")


async def _read_one_frame_from_flask(reader: asyncio.StreamReader) -> Optional[bytes]:
    """Read one request frame from Flask's short-lived TCP connection."""
    hdr = await reader.readexactly(4)
    if not hdr:
        return None
    if hdr[0] != SOF1 or hdr[1] != SOF2:
        raise ValueError("Bad SOF from Flask")
    ln = hdr[3]
    if ln > PROTO_MAX_PAYLOAD:
        raise ValueError("LEN too large")
    payload = await reader.readexactly(ln) if ln else b""
    crc_b = await reader.readexactly(1)
    frame = hdr + payload + crc_b
    if frame[-1] != crc8(frame[:-1]):
        raise ValueError("Bad CRC from Flask")
    return frame


async def handle_flask_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Handle one short-lived command from Flask.

    Quiet SET_ANGLE is translated to UDP immediately. Reliable commands are
    queued for esp_worker, because only the worker may use the shared ESP TCP
    socket.
    """
    _esp_addr = writer.get_extra_info("peername")
    client_addr = (_esp_addr[0], _esp_addr[1]) if _esp_addr else ("?", 0)

    try:
        frame = await _read_one_frame_from_flask(reader)
        if frame is None:
            writer.close()
            await writer.wait_closed()
            return

        cmd, payload = parse_frame(frame)

        if cmd not in (CMD_SET_ANGLE, CMD_SET_ANGLE_ACK, CMD_PING, CMD_STATUS_REQ, CMD_SET_HB_INTERVAL):
            if expects_reply(cmd):
                await _send_and_close(writer, build_frame(RSP_ERROR, bytes([ACK_ERR_UNKNOWN_CMD, cmd & 0xFF])))
            else:
                await _send_and_close(writer, build_frame(RSP_ACK, b""))
            return

        if not validate_len(cmd, len(payload)):
            await _send_and_close(writer, build_frame(RSP_ERROR, bytes([ACK_ERR_BAD_LEN, cmd & 0xFF])))
            return

        if cmd == CMD_SET_ANGLE:
            udp_frame = await _prepare_udp_set_angle_frame(frame)
            if udp_frame is None:
                await _send_and_close(writer, build_frame(RSP_ERROR, bytes([ACK_ERR_BAD_LEN, cmd & 0xFF])))
                return

            await _save_last_angle(udp_frame)

            ok = await _send_udp_to_esp_async(udp_frame)
            if not ok:
                await _send_and_close(writer, build_frame(RSP_ERROR, bytes([ACK_ERR_NO_ESP, cmd & 0xFF])))
                return

            await _send_and_close(writer, build_frame(RSP_ACK, b""))
            return

        # TCP-reliable commands
        wait_reply = cmd in (CMD_SET_ANGLE_ACK, CMD_PING, CMD_STATUS_REQ, CMD_SET_HB_INTERVAL)
        req = FlaskRequest(
            raw_frame=frame,
            cmd=cmd,
            payload=payload,
            wait_reply=wait_reply,
            writer=writer,
            client_addr=client_addr,
            created_monotonic=time.monotonic(),
        )

        if cmd == CMD_SET_ANGLE_ACK:
            await _save_last_angle(frame)

        await lo_q.put(req)
        try:
            wakeup_q.put_nowait(None)
        except Exception:
            pass

    except asyncio.IncompleteReadError:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass
    except Exception as e:
        _log(f"FLASK: error from {client_addr[0]}:{client_addr[1]}: {e!r}")
        try:
            await _send_and_close(writer, build_frame(RSP_ERROR, bytes([ACK_ERR_BAD_LEN, 0x00])))
        except Exception:
            pass


async def main() -> None:
    """Start both TCP listeners and the background tasks that support them."""
    _log(f"Starting socket-server: FLASK_PORT={FLASK_PORT} ESP_LISTEN_PORT={ESP_LISTEN_PORT} ESP_UDP_PORT={ESP_UDP_PORT}")

    esp_srv = await asyncio.start_server(handle_esp_client, HOST, ESP_LISTEN_PORT)
    flask_srv = await asyncio.start_server(handle_flask_client, HOST, FLASK_PORT)

    worker_task = asyncio.create_task(esp_worker())

    async def _conn_monitor() -> None:
        """Drop the ESP session if no valid frames have been seen for too long."""
        while True:
            try:
                _esp_reader, _esp_writer, _esp_addr = await _get_esp_snapshot()
                last_seen = await _get_esp_last_seen()

                if not _esp_writer or not _esp_addr or last_seen is None:
                    _log("MON: esp32 not connected")
                else:
                    age = time.monotonic() - last_seen
                    if age <= ESP_HEARTBEAT_TIMEOUT:
                        _log(f"MON: esp32 {_esp_addr[0]}:{_esp_addr[1]} alive (age={age:.1f}s)")
                    else:
                        _log(f"MON: esp32 stale: {_esp_addr[0]}:{_esp_addr[1]} (age={age:.1f}s) -> drop")
                        await _drop_esp_conn_if_same(_esp_writer, reason=f"monitor stale timeout age={age:.1f}s")
            except Exception:
                pass
            await asyncio.sleep(max(0.5, ESP_HEARTBEAT_INTERVAL))

    monitor_task = asyncio.create_task(_conn_monitor())

    async with esp_srv, flask_srv:
        await asyncio.gather(
            esp_srv.serve_forever(),
            flask_srv.serve_forever(),
            worker_task,
            monitor_task,
        )


if __name__ == "__main__":
    asyncio.run(main())