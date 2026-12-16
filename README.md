# AgroPulse Relay WS (`DTU253`)

A lightweight Go web service and WebSocket UI for monitoring and controlling a 4-channel relay connected to a Raspberry Pi (`DTU253`) over MQTT (`TLS`).

Built by **@axrorback** for work on the **@Agro-Pulse** project.

## Features

- Connects to an MQTT broker over TLS (`8883`) and subscribes to `agropulse/<device_id>/relay/#`.
- Pushes real-time device and relay (`1`–`4`) state updates to connected browsers via `/ws` without polling.
- Sends `ON` / `OFF` commands to `agropulse/<device_id>/relay/<channel>/set` from a mobile-friendly UI.
- Loads configuration from `.env` so credentials stay out of Git.

## Setup

1. Copy the example environment file and update your settings:

```bash
cp .env.example .env
```

```env
MQTT_BROKER_HOST=mqtt.example.com
MQTT_BROKER_PORT=8883
MQTT_USERNAME=your_username
MQTT_PASSWORD=your_password
MQTT_DEVICE_ID=DTU253
HTTP_ADDR=:8080
```

2. Install dependencies and run:

```bash
go mod tidy
go run .
```

3. Open `http://localhost:8080` in your browser on desktop or mobile.

## Maintainer & Project

- Maintainer: **@axrorback**
- Project: **@Agro-Pulse**