package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/coder/websocket"
)

// clientMessage is what a dashboard sends over the WebSocket.
type clientMessage struct {
	// Type is "subscribe" (or "ping", which is ignored).
	Type string `json:"type"`
	// Speed, if set, is the time dilation the viewer wants: every node's
	// clock runs this many times slower (1 to 100), as with PUT /api/config.
	Speed *uint32 `json:"speed,omitempty"`
}

// handleWS serves /ws. After the client's subscribe message it sends a
// hello with the full state, then events, status snapshots, actions,
// scenario and benchmark updates as they happen.
func (g *Gateway) handleWS(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// The Vite dev server proxies the dashboard from another port.
		OriginPatterns: []string{"localhost:*", "127.0.0.1:*", "[::1]:*"},
	})
	if err != nil {
		return
	}
	defer c.CloseNow()
	c.SetReadLimit(64 << 10)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		select {
		case <-g.ctx.Done():
			c.Close(websocket.StatusGoingAway, "gateway stopping")
			cancel()
		case <-ctx.Done():
		}
	}()

	var sub *subscriber
	defer func() {
		if sub != nil {
			g.hub.unsubscribe(sub)
		}
	}()
	writerDone := make(chan struct{})
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			return
		}
		var m clientMessage
		if err := json.Unmarshal(data, &m); err != nil {
			g.writeOne(ctx, c, Message{Type: MsgError, Error: "bad message: " + err.Error()})
			continue
		}
		switch m.Type {
		case "subscribe":
			if m.Speed != nil {
				err := g.setConfig(ctx, ConfigUpdate{TimeDilation: m.Speed})
				g.act("api", "config", 0, describeUpdate(ConfigUpdate{TimeDilation: m.Speed}), err)
			}
			if sub == nil {
				sub = g.hub.subscribeWith(g.hello())
				go g.writeLoop(ctx, c, sub, writerDone)
			}
		case "ping":
		default:
			g.writeOne(ctx, c, Message{Type: MsgError, Error: "unknown message type " + m.Type})
		}
	}
}

func (g *Gateway) writeOne(ctx context.Context, c *websocket.Conn, m Message) {
	data, err := marshalLine(m)
	if err != nil {
		return
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.Write(wctx, websocket.MessageText, data)
}

// writeLoop sends the subscriber's messages. When some were dropped
// because the client fell behind, it says so; the next status snapshot
// brings the client up to date.
func (g *Gateway) writeLoop(ctx context.Context, c *websocket.Conn, sub *subscriber, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-sub.ch:
			wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := c.Write(wctx, websocket.MessageText, data)
			cancel()
			if err != nil {
				c.CloseNow()
				return
			}
			if n := sub.dropped.Swap(0); n > 0 {
				g.writeOne(ctx, c, Message{Type: MsgOverflow, Dropped: n})
			}
		}
	}
}
