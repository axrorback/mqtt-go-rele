package main

import (
	"html/template"
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	valStr := os.Getenv(key)
	if valStr == "" {
		return fallback
	}
	v, err := strconv.Atoi(valStr)
	if err != nil {
		log.Printf("Invalid int for %s (%q), using default %d", key, valStr, fallback)
		return fallback
	}
	return v
}

func main() {
	// Lokal ishlatganda .env ni o'qiydi; production'da env var bo'lsa xato bermay o'tadi
	_ = godotenv.Load()

	cfg := RelayConfig{
		BrokerHost: getEnv("MQTT_BROKER_HOST", "localhost"),
		BrokerPort: getEnvInt("MQTT_BROKER_PORT", 8883),
		Username:   getEnv("MQTT_USERNAME", ""),
		Password:   getEnv("MQTT_PASSWORD", ""),
		DeviceID:   getEnv("MQTT_DEVICE_ID", "DTU253"),
	}

	funcMap := template.FuncMap{
		"listChannels": func() []string {
			return []string{"1", "2", "3", "4"}
		},
	}

	tmpl, err := template.New("relay.html").Funcs(funcMap).ParseFiles("templates/relay.html")
	if err != nil {
		log.Fatalf("Failed to parse template: %v", err)
	}

	hub := NewRelayHub(cfg, tmpl)
	if err := hub.ConnectMQTT(); err != nil {
		log.Fatalf("Failed to connect to MQTT broker: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", hub.IndexHandler)
	mux.HandleFunc("/ws", hub.WSHandler)
	mux.HandleFunc("/relay", hub.RelayControlHandler)

	listenAddr := getEnv("HTTP_ADDR", ":8080")
	log.Printf("Relay WS/HTTP server listening on %s (Device: %s)", listenAddr, cfg.DeviceID)
	if err := http.ListenAndServe(listenAddr, mux); err != nil {
		log.Fatalf("HTTP server error: %v", err)
	}
}
