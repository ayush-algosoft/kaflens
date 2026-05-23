package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"

	"github.com/kaflens/kaflens/internal/pubsub"
)

// Hub fans out NATS messages to every connected WebSocket client. It's
// deliberately a tiny in-memory structure: there is no per-client backpressure
// signaling — slow clients are simply dropped. A single broker per service is
// enough for the dashboard use case; horizontal scaling would put NATS in
// front and let each api replica fan out to its own clients.
type Hub struct {
	bus *pubsub.Client
	log *zap.Logger

	mu      sync.RWMutex
	clients map[*client]struct{}
}

type client struct {
	conn *websocket.Conn
	send chan []byte
}

func NewHub(bus *pubsub.Client, log *zap.Logger) *Hub {
	return &Hub{
		bus:     bus,
		log:     log,
		clients: make(map[*client]struct{}),
	}
}

// Start subscribes to every cluster's events and pumps them out to clients.
// Run in its own goroutine; cancel ctx to stop. Returns when the underlying
// NATS subscription errors or ctx is canceled.
func (h *Hub) Start(ctx context.Context) error {
	sub, err := h.bus.Subscribe(pubsub.AllEventsSubject(), func(_ string, data []byte) {
		h.broadcast(data)
	})
	if err != nil {
		return err
	}
	defer func() { _ = sub.Unsubscribe() }()
	<-ctx.Done()
	return nil
}

func (h *Hub) broadcast(msg []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.clients {
		select {
		case c.send <- msg:
		default:
			// Slow client; drop the message. The writeLoop will detect the
			// closed send channel on the next iteration and disconnect.
			h.log.Debug("dropping slow ws client")
		}
	}
}

func (h *Hub) add(c *client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *Hub) remove(c *client) {
	h.mu.Lock()
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.send)
	}
	h.mu.Unlock()
}

func (h *Hub) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024 * 16,
	CheckOrigin: func(r *http.Request) bool {
		// Same rationale as CORS in handlers.go — gated by deployment topology.
		return true
	},
}

func (s *Server) serveWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrade writes the response itself on error.
		return
	}
	c := &client{conn: conn, send: make(chan []byte, 64)}
	s.hub.add(c)

	go writeLoop(c, s.log, s.hub)
	go readLoop(c, s.log, s.hub)
}

func writeLoop(c *client, log *zap.Logger, hub *Hub) {
	ping := time.NewTicker(30 * time.Second)
	defer func() {
		ping.Stop()
		_ = c.conn.Close()
	}()
	for {
		select {
		case msg, ok := <-c.send:
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				log.Debug("ws write", zap.Error(err))
				hub.remove(c)
				return
			}
		case <-ping.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				hub.remove(c)
				return
			}
		}
	}
}

func readLoop(c *client, log *zap.Logger, hub *Hub) {
	defer hub.remove(c)
	c.conn.SetReadLimit(4 * 1024)
	_ = c.conn.SetReadDeadline(time.Now().Add(90 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(90 * time.Second))
	})
	for {
		// We don't expect clients to send anything — discard whatever arrives
		// and let pongs reset the read deadline.
		if _, _, err := c.conn.NextReader(); err != nil {
			log.Debug("ws read", zap.Error(err))
			return
		}
	}
}
