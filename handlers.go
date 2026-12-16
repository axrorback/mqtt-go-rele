package main

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gorilla/websocket"
)

type RelayConfig struct {
	BrokerHost string
	BrokerPort int
	Username   string
	Password   string
	DeviceID   string
}

type RelayViewData struct {
	DeviceID     string            `json:"DeviceID"`
	DeviceStatus string            `json:"DeviceStatus"`
	Relays       map[string]string `json:"Relays"`
	UpdatedAt    string            `json:"UpdatedAt"`
	BrokerAddr   string            `json:"BrokerAddr"`
}

type wsClient struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

func (c *wsClient) sendJSON(v any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return c.conn.WriteJSON(v)
}

type RelayHub struct {
	mu           sync.RWMutex
	cfg          RelayConfig
	client       mqtt.Client
	deviceStatus string
	relays       map[string]string
	updatedAt    string
	tmpl         *template.Template
	wsClients    map[*wsClient]struct{}
	upgrader     websocket.Upgrader
}

func NewRelayHub(cfg RelayConfig, tmpl *template.Template) *RelayHub {
	return &RelayHub{
		cfg:          cfg,
		deviceStatus: "unknown",
		relays: map[string]string{
			"1": "UNKNOWN",
			"2": "UNKNOWN",
			"3": "UNKNOWN",
			"4": "UNKNOWN",
		},
		updatedAt: time.Now().Format("15:04:05"),
		tmpl:      tmpl,
		wsClients: make(map[*wsClient]struct{}),
		upgrader: websocket.Upgrader{
			CheckOrigin: func(_ *http.Request) bool { return true },
		},
	}
}

func (h *RelayHub) baseTopic() string {
	return fmt.Sprintf("agropulse/%s/relay", h.cfg.DeviceID)
}

func (h *RelayHub) ConnectMQTT() error {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(fmt.Sprintf("tls://%s:%d", h.cfg.BrokerHost, h.cfg.BrokerPort))
	opts.SetClientID(fmt.Sprintf("go-relay-ws-%d", time.Now().Unix()))
	opts.SetUsername(h.cfg.Username)
	opts.SetPassword(h.cfg.Password)
	opts.SetTLSConfig(&tls.Config{
		InsecureSkipVerify: false,
		ServerName:         h.cfg.BrokerHost,
	})
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetKeepAlive(30 * time.Second)

	base := h.baseTopic()
	opts.SetOnConnectHandler(func(c mqtt.Client) {
		subTopic := base + "/#"
		token := c.Subscribe(subTopic, 1, h.handleMQTTMessage)
		token.Wait()
		if token.Error() != nil {
			log.Printf("MQTT subscribe error (%s): %v", subTopic, token.Error())
			return
		}
		log.Printf("Connected and subscribed to %s", subTopic)
	})

	h.client = mqtt.NewClient(opts)
	token := h.client.Connect()
	token.Wait()
	return token.Error()
}

func (h *RelayHub) broadcastSnapshot() {
	snap := h.snapshot()

	h.mu.RLock()
	clients := make([]*wsClient, 0, len(h.wsClients))
	for c := range h.wsClients {
		clients = append(clients, c)
	}
	h.mu.RUnlock()

	for _, c := range clients {
		if err := c.sendJSON(snap); err != nil {
			h.removeWSClient(c)
		}
	}
}

func (h *RelayHub) removeWSClient(c *wsClient) {
	h.mu.Lock()
	delete(h.wsClients, c)
	h.mu.Unlock()
	_ = c.conn.Close()
}

func (h *RelayHub) handleMQTTMessage(_ mqtt.Client, msg mqtt.Message) {
	topic := msg.Topic()
	payload := strings.TrimSpace(strings.ToUpper(string(msg.Payload())))
	base := h.baseTopic()

	changed := false

	h.mu.Lock()
	if topic == base+"/status" {
		h.deviceStatus = strings.ToLower(payload)
		h.updatedAt = time.Now().Format("15:04:05")
		changed = true
	} else if strings.HasPrefix(topic, base+"/") && strings.HasSuffix(topic, "/state") {
		ch := strings.TrimSuffix(strings.TrimPrefix(topic, base+"/"), "/state")
		if ch == "1" || ch == "2" || ch == "3" || ch == "4" {
			h.relays[ch] = payload
			h.updatedAt = time.Now().Format("15:04:05")
			changed = true
		}
	}
	h.mu.Unlock()

	if changed {
		h.broadcastSnapshot()
	}
}

func (h *RelayHub) snapshot() RelayViewData {
	h.mu.RLock()
	defer h.mu.RUnlock()

	copied := make(map[string]string, len(h.relays))
	for k, v := range h.relays {
		copied[k] = v
	}

	return RelayViewData{
		DeviceID:     h.cfg.DeviceID,
		DeviceStatus: h.deviceStatus,
		Relays:       copied,
		UpdatedAt:    h.updatedAt,
		BrokerAddr:   fmt.Sprintf("%s:%d", h.cfg.BrokerHost, h.cfg.BrokerPort),
	}
}

func (h *RelayHub) publishRelay(channel, state string) error {
	topic := fmt.Sprintf("%s/%s/set", h.baseTopic(), channel)
	token := h.client.Publish(topic, 1, false, state)
	token.Wait()
	return token.Error()
}

func (h *RelayHub) IndexHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := h.tmpl.Execute(w, h.snapshot()); err != nil {
		log.Printf("Template render error: %v", err)
		http.Error(w, "Template error", http.StatusInternalServerError)
	}
}

func (h *RelayHub) WSHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade error: %v", err)
		return
	}

	client := &wsClient{conn: conn}
	h.mu.Lock()
	h.wsClients[client] = struct{}{}
	h.mu.Unlock()

	// Ulanish bilanoq joriy holatni yuboramiz
	if err := client.sendJSON(h.snapshot()); err != nil {
		h.removeWSClient(client)
		return
	}

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			h.removeWSClient(client)
			return
		}

		var cmd struct {
			Channel string `json:"channel"`
			State   string `json:"state"`
		}
		if err := json.Unmarshal(raw, &cmd); err != nil {
			continue
		}
		ch := strings.TrimSpace(cmd.Channel)
		st := strings.TrimSpace(strings.ToUpper(cmd.State))
		if (ch == "1" || ch == "2" || ch == "3" || ch == "4") && (st == "ON" || st == "OFF") {
			if err := h.publishRelay(ch, st); err != nil {
				log.Printf("WS publish error: %v", err)
			}
		}
	}
}

func (h *RelayHub) RelayControlHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var channel, state string
	if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		var body struct {
			Channel string `json:"channel"`
			State   string `json:"state"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
		channel = strings.TrimSpace(body.Channel)
		state = strings.TrimSpace(strings.ToUpper(body.State))
	} else {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "Invalid form", http.StatusBadRequest)
			return
		}
		channel = strings.TrimSpace(r.FormValue("channel"))
		state = strings.TrimSpace(strings.ToUpper(r.FormValue("state")))
	}

	if channel != "1" && channel != "2" && channel != "3" && channel != "4" {
		http.Error(w, "Invalid channel (use 1..4)", http.StatusBadRequest)
		return
	}
	if state != "ON" && state != "OFF" {
		http.Error(w, "Invalid state (use ON or OFF)", http.StatusBadRequest)
		return
	}

	if err := h.publishRelay(channel, state); err != nil {
		log.Printf("MQTT publish error: %v", err)
		http.Error(w, "MQTT publish failed", http.StatusBadGateway)
		return
	}

	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "channel": channel, "state": state})
}
