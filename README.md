# Test Task 1 - ESP32 servo control project 

End-to-end ESP32 servo control project with a web UI, a Flask backend, a Python socket bridge, and ESP32 firmware.

## Important Before First Run

- Edit [test_task_1_esp/src/main.cpp](test_task_1_esp/src/main.cpp) and set your WiFi credentials in WIFI_SSID and WIFI_PASS before starting the project.
- In most setups you should also verify TCP_HOST in [test_task_1_esp/src/main.cpp](test_task_1_esp/src/main.cpp) points to the machine that exposes the socket server to ESP32.
- Docker starts the backend services, but the ESP32 firmware must still be built and flashed separately.

## Важливо Перед Першим Запуском

- Перед запуском проєкту відредагуйте [test_task_1_esp/src/main.cpp](test_task_1_esp/src/main.cpp) і вкажіть свої WiFi-дані в WIFI_SSID та WIFI_PASS.
- Також треба перевірити, що TCP_HOST у [test_task_1_esp/src/main.cpp](test_task_1_esp/src/main.cpp) вказує на машину, з якої ESP32 бачить socket-server.
- Docker запускає backend-сервіси, але прошивку ESP32 треба зібрати та прошити окремо.

## English

### Project Summary

This project controls a servo connected to an ESP32 through a small multi-layer system:

- Browser UI for user interaction.
- Flask application for web delivery and browser communication.
- Python socket server that owns the ESP32 connection.
- ESP32 firmware that receives commands and drives the servo.

The design intentionally splits responsibilities:

- Browser speaks Socket.IO events over WebSocket, with polling fallback enabled.
- Flask speaks short-lived binary TCP requests to the socket server.
- The socket server maintains the long-lived ESP32 TCP session.
- High-rate angle updates use UDP from the socket server to ESP32.

### Architecture

```text
Browser UI
  HTML + CSS + JavaScript + Socket.IO
        |
        v
Flask Web App
  Flask + Flask-SocketIO
        |
        | short-lived TCP request/response, binary frames
        v
Socket Server
  Python asyncio
    |- persistent TCP session to ESP32 for STATUS / ACK / PING / config
    `- UDP fast path to ESP32 for SET_ANGLE
        |
        v
ESP32 Firmware
  Arduino framework + WiFi + PWM servo control
```

### Repository Layout

- test_task_1_esp/
  ESP32 firmware project for PlatformIO.
- test_task_1_flask_app/
  Flask application, Socket.IO handlers, HTML template, CSS.
- test_task_1_socket_server/
  Async bridge between Flask and ESP32.
- docker-compose.yml
  Local multi-container orchestration.

### Technology Stack

- ESP32 firmware: C++, espressif32/Arduino framework.
- Networking on ESP32: WiFi, TCP client, UDP receiver.
- Servo control: ESP32 LEDC PWM.
- Socket bridge: Python 3, asyncio, TCP, UDP.
- Web backend: Flask, Flask-SocketIO.
- Realtime browser channel: Socket.IO over WebSocket, with polling fallback.
- Frontend: plain HTML, CSS, JavaScript, Socket.IO client.
- Containerization: Docker, Docker Compose.

### Run and Stop with Docker Compose

Docker Compose starts the backend part of the project:

- flask service on port 5000.
- socketsrv service on ports 5001 and 5002.

ESP32 firmware is not containerized. Build and flash it separately after configuring [test_task_1_esp/src/main.cpp](test_task_1_esp/src/main.cpp).

Start and build containers:

```bash
docker compose -f docker-compose.yml up -d --build
```

Check container status:

```bash
docker compose -f docker-compose.yml ps
```

View all logs:

```bash
docker compose -f docker-compose.yml logs -f
```

View logs for one service:

```bash
docker compose -f docker-compose.yml logs -f flask
docker compose -f docker-compose.yml logs -f socketsrv
```

Restart services:

```bash
docker compose -f docker-compose.yml restart
```

Stop services without removing containers:

```bash
docker compose -f docker-compose.yml stop
```

Stop and remove containers, network, and runtime state created by Compose:

```bash
docker compose -f docker-compose.yml down
```

After startup, open the web UI in the browser:

```text
http://localhost:5000
```

### Runtime Algorithm

#### 1. Browser session

1. Browser opens the page.
2. JavaScript connects to Flask through Socket.IO.
3. Flask sends an initial hello payload with the latest ESP32 status.
4. Browser updates status pills and synchronizes the slider with the latest target angle.

#### 2. Periodic status flow

1. Flask background task periodically requests STATUS from the socket server.
2. The socket server forwards STATUS_REQ to ESP32 over the persistent TCP connection.
3. ESP32 replies with STATUS_RSP.
4. The socket server proxies the frame back to Flask.
5. Flask emits the parsed status to all connected browsers.

#### 3. Angle update flow

1. User moves the slider in the browser.
2. Browser emits a set_angle Socket.IO event to Flask.
3. Flask creates a binary SET_ANGLE request and sends it to the socket server.
4. The socket server injects a UDP sequence number.
5. The socket server sends the rewritten frame to ESP32 over UDP.
6. ESP32 validates sequence and angle, then updates servo target position.

#### 4. Reliable command flow

Reliable commands such as STATUS_REQ, PING, SET_ANGLE_ACK and SET_HB_INTERVAL use TCP:

1. Flask opens a short-lived TCP connection to the socket server.
2. The socket server parses the request and places it into an internal queue.
3. A single worker task writes the frame to ESP32 over the shared TCP socket.
4. The worker waits for the expected reply frame.
5. The reply is sent back to the waiting Flask connection.

#### 5. Reconnect behavior

- ESP32 reconnects if its TCP session disappears.
- The socket server accepts only one active ESP32 TCP session at a time.
- The socket server caches the last angle command and can replay it when ESP32 reconnects.
- The socket server also monitors liveness and can drop a stale ESP32 session.

### Reliability Model

- One active ESP32 TCP session.
- One reader loop for the ESP32 TCP socket.
- One worker task for reliable ESP32 TCP writes.
- Queue between Flask handlers and the worker.
- UDP sequence numbers owned by the socket server.
- Optional replay of the last angle after reconnect.

### Protocol Overview

#### Transport split

- Browser <-> Flask: Socket.IO over WebSocket, with polling fallback, JSON event payloads.
- Flask <-> socket server: TCP, one binary frame per short-lived connection.
- Socket server <-> ESP32:
  - UDP for SET_ANGLE fast path.
  - TCP for STATUS, ACK, PING, heartbeat interval config, and replies.

## Binary Protocol Specification (Frame v1)

### Frame Format

Each message is one binary frame:

| Field | Size | Description |
|------|------|-------------|
| SOF1 | 1 byte | Start-of-frame marker 1 = 0xAA |
| SOF2 | 1 byte | Start-of-frame marker 2 = 0x55 |
| CMD | 1 byte | Command or response ID |
| LEN | 1 byte | Payload length in bytes |
| PAYLOAD | LEN bytes | Command data |
| CRC8 | 1 byte | CRC-8 over bytes SOF1..end of PAYLOAD |

Total frame size: 5 + LEN bytes.

### CRC

- Algorithm: CRC-8/ATM.
- Polynomial: 0x07.
- Init: 0x00.
- XorOut: 0x00.
- Reflection: none.

### Endianness

All multi-byte numeric fields use little-endian encoding.

### Commands (socket server -> ESP32)

| ID | Name | Payload | Transport | Reply |
|----|------|---------|-----------|-------|
| 0x01 | SET_ANGLE | seq_u16 + angle_u16 | UDP | No |
| 0x02 | SET_ANGLE_ACK | angle_u16 | TCP | ACK |
| 0x03 | PING | empty | TCP | PONG |
| 0x04 | STATUS_REQ | empty | TCP | STATUS_RSP |
| 0x05 | SET_HB_INTERVAL | interval_ms_u16 | TCP | ACK |

Notes:

- Protocol angle range is 0..360.
- Servo physical range is 0..180.
- ESP32 clamps target_angle to servo limits.

### Internal Flask -> Socket Server SET_ANGLE

Inside the backend, Flask sends a compact form of SET_ANGLE:

- CMD = 0x01.
- LEN = 2.
- Payload = angle_u16.

The socket server rewrites that payload into:

- seq_u16 + angle_u16.

before sending it to ESP32 over UDP.

### Responses (ESP32 -> socket server)

| ID | Name | Payload |
|----|------|---------|
| 0x82 | ACK | requested_angle_u16 + result_u8 |
| 0x83 | PONG | empty |
| 0x84 | STATUS_RSP | see table below |
| 0xE0 | ERROR_RSP | err_u8 + cmd_u8 |

PONG may be sent as a reply to PING and may also be used as a heartbeat frame.

### ACK Result Codes

| Code | Meaning |
|------|---------|
| 0 | OK |
| 1 | OUT_OF_RANGE |
| 2 | BAD_LEN |
| 3 | UNKNOWN_CMD |

### Socket Server Local Error Codes

These codes are generated by the socket server when talking to Flask. They are not firmware-level ACK codes.

| Code | Meaning |
|------|---------|
| 4 | NO_ESP |
| 5 | TIMEOUT |

### STATUS_RSP Payload (current v1)

LEN = 8 bytes.

| Offset | Type | Name | Description |
|--------|------|------|-------------|
| 0 | u8 | esp_sw_ver | ESP firmware version |
| 1 | u8 | proto_ver | Protocol version implemented by firmware |
| 2..3 | u16 | requested_angle | Last requested angle received by ESP32 |
| 4..5 | u16 | target_angle | Last applied angle after clamping |
| 6 | u8 | flags | Status flags |
| 7 | i8 | rssi | WiFi RSSI in dBm, -127 if unavailable |

### STATUS Flags

| Bit | Name | Meaning |
|-----|------|---------|
| 0 | server_connected | ESP32 has TCP connection to socket server |
| 1 | eth_reserved | Reserved for future Ethernet support |
| 2 | wifi_connected | ESP32 is connected to WiFi |
| 3..7 | reserved | Reserved |

### ERROR_RSP Rules

ESP32 sends ERROR_RSP only when:

- the received frame has valid CRC,
- CMD is unknown or LEN is invalid for that command,
- and the command is not the quiet SET_ANGLE command.

If CRC is invalid, the frame is dropped silently.

---

## Українська

### Короткий опис проєкту

Це проєкт керування сервоприводом на ESP32 через веб-інтерфейс. Система складається з кількох рівнів:

- браузерний UI для взаємодії з користувачем;
- Flask-застосунок для веб-рівня та Socket.IO;
- Python socket-server, який володіє з'єднанням з ESP32;
- прошивка ESP32, яка приймає команди й керує серво.

Ролі розділені навмисно:

- браузер спілкується з Flask через Socket.IO поверх WebSocket, із fallback на polling;
- Flask надсилає короткі бінарні TCP-запити до socket-server;
- socket-server тримає довге TCP-з'єднання з ESP32;
- команди на встановлення кута передаються до ESP32 через UDP

### Архітектура

```text
Браузерний UI
  HTML + CSS + JavaScript + Socket.IO
        |
        v
Flask Web App
  Flask + Flask-SocketIO
        |
        | короткі TCP request/response, бінарні кадри
        v
Socket Server
  Python asyncio
    |- постійна TCP-сесія з ESP32 для STATUS / ACK / PING / config
    `- UDP fast path до ESP32 для SET_ANGLE
        |
        v
ESP32 Firmware
  Arduino framework + WiFi + PWM керування серво
```

### Структура репозиторію

- test_task_1_esp/
  Проєкт прошивки ESP32 для PlatformIO.
- test_task_1_flask_app/
  Flask-застосунок, Socket.IO-обробники, HTML-шаблон, CSS.
- test_task_1_socket_server/
  Асинхронний міст між Flask та ESP32.
- docker-compose.yml
  Локальний запуск кількох сервісів.

### Технології

- Прошивка ESP32: C++, espressif32/Arduino framework.
- Мережа на ESP32: WiFi, TCP client, UDP receiver.
- Керування сервоприводом: ESP32 LEDC PWM.
- Socket bridge: Python 3, asyncio, TCP, UDP.
- Веб-рівень: Flask, Flask-SocketIO.
- Канал реального часу в браузері: Socket.IO поверх WebSocket, із fallback на polling.
- Frontend: HTML, CSS, JavaScript, Socket.IO client.
- Контейнеризація: Docker, Docker Compose.

### Запуск і зупинка через Docker Compose

Docker Compose запускає backend-частину проєкту:

- сервіс flask на порту 5000;
- сервіс socketsrv на портах 5001 і 5002.

Прошивка ESP32 не контейнеризована. Її треба окремо зібрати та прошити після налаштування [test_task_1_esp/src/main.cpp](test_task_1_esp/src/main.cpp).

Запуск зі збіркою контейнерів:

```bash
docker compose -f docker-compose.yml up -d --build
```

Перевірка стану контейнерів:

```bash
docker compose -f docker-compose.yml ps
```

Перегляд усіх логів:

```bash
docker compose -f docker-compose.yml logs -f
```

Перегляд логів окремого сервісу:

```bash
docker compose -f docker-compose.yml logs -f flask
docker compose -f docker-compose.yml logs -f socketsrv
```

Перезапуск сервісів:

```bash
docker compose -f docker-compose.yml restart
```

Зупинка без видалення контейнерів:

```bash
docker compose -f docker-compose.yml stop
```

Зупинка з видаленням контейнерів, мережі та runtime-стану Compose:

```bash
docker compose -f docker-compose.yml down
```

Після запуску web UI доступний у браузері за адресою:

```text
http://localhost:5000
```

### Алгоритм роботи

#### 1. Робота браузера

1. Користувач відкриває сторінку.
2. JavaScript підключається до Flask через Socket.IO.
3. Flask надсилає стартовий hello-пакет з останнім статусом ESP32.
4. Браузер оновлює індикатори стану та синхронізує слайдер з актуальним target angle.

#### 2. Періодичне оновлення статусу

1. Фонове завдання Flask періодично запитує STATUS у socket-server.
2. Socket-server пересилає STATUS_REQ на ESP32 через постійний TCP-канал.
3. ESP32 повертає STATUS_RSP.
4. Socket-server проксіює кадр назад до Flask.
5. Flask розсилає статус усім підключеним браузерам.

#### 3. Передача нового кута

1. Користувач рухає слайдер.
2. Браузер надсилає подію set_angle до Flask.
3. Flask формує бінарний SET_ANGLE та відправляє його в socket-server.
4. Socket-server додає UDP sequence number.
5. Socket-server надсилає оновлений кадр на ESP32 по UDP.
6. ESP32 перевіряє sequence number та кут, після чого оновлює позицію серво.

#### 4. Надійні команди

Надійні команди, такі як STATUS_REQ, PING, SET_ANGLE_ACK та SET_HB_INTERVAL, ідуть по TCP:

1. Flask відкриває коротке TCP-з'єднання до socket-server.
2. Socket-server розбирає кадр і кладе його у внутрішню чергу.
3. Єдине worker-завдання записує кадр у спільний TCP-сокет ESP32.
4. Worker очікує саме ту відповідь, яка відповідає команді.
5. Отримана відповідь відправляється назад у Flask.

#### 5. Поведінка при reconnect

- ESP32 перепідключається, якщо TCP-сесія зникла.
- Socket-server допускає лише одну активну TCP-сесію ESP32.
- Socket-server кешує останню команду кута й може повторно відправити її після reconnect.
- Socket-server також контролює liveness і може скидати stale-з'єднання.

### Модель надійності

- одна активна TCP-сесія ESP32;
- один reader loop для TCP-сокета ESP32;
- одне worker-завдання для надійного запису в TCP-з'єднання з ESP32;
- черга між Flask-обробниками та worker;
- UDP sequence numbers належать socket-server;
- опційний повтор останнього кута після reconnect.

### Огляд протоколу

#### Розподіл транспортів

- Browser <-> Flask: Socket.IO поверх WebSocket, із fallback на polling, JSON-події.
- Flask <-> socket-server: TCP, один бінарний кадр на одне коротке з'єднання.
- Socket-server <-> ESP32:
  - UDP для швидкого SET_ANGLE;
  - TCP для STATUS, ACK, PING, налаштування heartbeat interval та відповідей.

## Специфікація бінарного протоколу (Frame v1)

### Формат кадру

Кожне повідомлення складається з одного бінарного кадру:

| Поле | Розмір | Опис |
|------|--------|------|
| SOF1 | 1 байт | Маркер початку кадру 1 = 0xAA |
| SOF2 | 1 байт | Маркер початку кадру 2 = 0x55 |
| CMD | 1 байт | Ідентифікатор команди або відповіді |
| LEN | 1 байт | Довжина payload у байтах |
| PAYLOAD | LEN байт | Дані команди |
| CRC8 | 1 байт | CRC-8 по байтах від SOF1 до кінця PAYLOAD |

Загальний розмір кадру: 5 + LEN байт.

### CRC

- Алгоритм: CRC-8/ATM.
- Поліном: 0x07.
- Init: 0x00.
- XorOut: 0x00.
- Reflection: немає.

### Порядок байтів

Усі багатобайтові числові поля кодуються у little-endian.

### Команди (socket-server -> ESP32)

| ID | Назва | Payload | Транспорт | Відповідь |
|----|-------|---------|-----------|-----------|
| 0x01 | SET_ANGLE | seq_u16 + angle_u16 | UDP | Ні |
| 0x02 | SET_ANGLE_ACK | angle_u16 | TCP | ACK |
| 0x03 | PING | порожній | TCP | PONG |
| 0x04 | STATUS_REQ | порожній | TCP | STATUS_RSP |
| 0x05 | SET_HB_INTERVAL | interval_ms_u16 | TCP | ACK |

Примітки:

- Діапазон кута в протоколі: 0..360.
- Фізичний діапазон серво: 0..180.
- ESP32 обмежує target_angle до фізичного діапазону серво.

### Внутрішній SET_ANGLE між Flask і Socket-Server

Усередині backend-частини Flask надсилає компактний варіант SET_ANGLE:

- CMD = 0x01.
- LEN = 2.
- Payload = angle_u16.

Далі socket-server перетворює його на:

- seq_u16 + angle_u16.

перед відправкою по UDP на ESP32.

### Відповіді (ESP32 -> socket-server)

| ID | Назва | Payload |
|----|-------|---------|
| 0x82 | ACK | requested_angle_u16 + result_u8 |
| 0x83 | PONG | порожній |
| 0x84 | STATUS_RSP | див. таблицю нижче |
| 0xE0 | ERROR_RSP | err_u8 + cmd_u8 |

PONG може бути як відповіддю на PING, так і періодичним heartbeat-кадром.

### Коди результату ACK

| Код | Значення |
|-----|----------|
| 0 | OK |
| 1 | OUT_OF_RANGE |
| 2 | BAD_LEN |
| 3 | UNKNOWN_CMD |

### Локальні коди помилок Socket-Server

Ці коди генерує socket-server у спілкуванні з Flask. Це не коди ACK прошивки.

| Код | Значення |
|-----|----------|
| 4 | NO_ESP |
| 5 | TIMEOUT |

### Payload STATUS_RSP (поточний v1)

LEN = 8 байт.

| Зміщення | Тип | Поле | Опис |
|----------|-----|------|------|
| 0 | u8 | esp_sw_ver | Версія прошивки ESP |
| 1 | u8 | proto_ver | Версія протоколу, яку підтримує прошивка |
| 2..3 | u16 | requested_angle | Останній запитаний кут, отриманий ESP32 |
| 4..5 | u16 | target_angle | Останній реально застосований кут після clamp |
| 6 | u8 | flags | Прапорці стану |
| 7 | i8 | rssi | WiFi RSSI у dBm, -127 якщо недоступний |

### Прапорці STATUS

| Біт | Назва | Значення |
|-----|-------|----------|
| 0 | server_connected | ESP32 має TCP-з'єднання з socket-server |
| 1 | eth_reserved | Зарезервовано для майбутньої Ethernet-підтримки |
| 2 | wifi_connected | ESP32 підключений до WiFi |
| 3..7 | reserved | Зарезервовано |

### Правила ERROR_RSP

ESP32 надсилає ERROR_RSP лише якщо:

- отриманий кадр має коректний CRC,
- CMD невідомий або LEN некоректний для цієї команди,
- і команда не є quiet-командою SET_ANGLE.

Якщо CRC неправильний, кадр мовчки відкидається.
