// Package wsapi exposes the client-facing WebSocket endpoint. It owns frame
// handling, identity, rate limiting, and subscription plumbing; ordering and
// durability are delegated to internal/relay.
package wsapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	"github.com/Advaith04/McSpidey-1610/internal/auth"
	pb "github.com/Advaith04/McSpidey-1610/internal/pb/v1"
	"github.com/Advaith04/McSpidey-1610/internal/relay"
)

// Stable error codes. Add new ones; never reuse a code with a new meaning.
const (
	CodeBadFrame        = "BAD_FRAME"
	CodeInvalidEnvelope = "INVALID_ENVELOPE"
	CodePayloadTooLarge = "PAYLOAD_TOO_LARGE"
	CodeForbidden       = "FORBIDDEN"
	CodeRateLimited     = "RATE_LIMITED"
	CodeInternal        = "INTERNAL"
)

// Client-frame validation and policy errors. Handlers return these; dispatch
// maps them to wire codes in one place.
var (
	errBadRequest  = errors.New("bad request")
	errForbidden   = errors.New("forbidden")
	errRateLimited = errors.New("rate limited")
)

const (
	defaultMaxFrame = 1 << 20
	writeTimeout    = 10 * time.Second
	pingInterval    = 25 * time.Second
)

// Config wires the server dependencies. Zero values are replaced by defaults.
type Config struct {
	Relay      *relay.Relay
	ServerID   string
	Logger     *slog.Logger
	MaxFrame   int64
	RatePerSec float64
	RateBurst  float64
	Now        func() time.Time
}

// Server is the HTTP handler for /ws and /healthz.
type Server struct {
	cfg Config
	lim *rateLimiter
	mux *http.ServeMux
}

// New builds a Server. Relay is required; a nil Relay is a programmer error.
func New(cfg Config) *Server {
	if cfg.Relay == nil {
		panic("wsapi: nil relay")
	}
	if cfg.ServerID == "" {
		cfg.ServerID = "relayd"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxFrame <= 0 {
		cfg.MaxFrame = defaultMaxFrame
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	s := &Server{
		cfg: cfg,
		lim: newRateLimiter(cfg.RatePerSec, cfg.RateBurst, cfg.Now),
		mux: http.NewServeMux(),
	}
	s.mux.HandleFunc("/ws", s.handleWS)
	s.mux.HandleFunc("/healthz", s.handleHealth)
	return s
}

// Handler returns the HTTP mux for http.Server.
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	convs, msgs := s.cfg.Relay.Stats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":        "ok",
		"server_id":     s.cfg.ServerID,
		"conversations": convs,
		"messages":      msgs,
		"time":          s.cfg.Now().UnixMilli(),
	})
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	id, err := auth.FromHeaders(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}

	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		s.cfg.Logger.Warn("ws accept failed", "err", err)
		return
	}
	ws.SetReadLimit(s.cfg.MaxFrame)

	ctx, cancel := context.WithCancel(r.Context())
	c := &wsConn{
		srv:    s,
		ws:     ws,
		id:     id,
		ctx:    ctx,
		cancel: cancel,
		out:    make(chan *pb.ServerFrame, 256),
		subs:   make(map[string]*relay.Subscription),
	}
	defer c.close()

	s.cfg.Logger.Debug("ws connected", "user", id.UserID, "device", id.DeviceID)

	go c.writeLoop()
	c.send(&pb.ServerFrame{Body: &pb.ServerFrame_Welcome{Welcome: &pb.Welcome{
		UserId:     id.UserID,
		DeviceId:   id.DeviceID,
		ServerTime: s.cfg.Now().UnixMilli(),
		ServerId:   s.cfg.ServerID,
	}}})
	c.readLoop()
}

type wsConn struct {
	srv    *Server
	ws     *websocket.Conn
	id     auth.Identity
	ctx    context.Context
	cancel context.CancelFunc
	out    chan *pb.ServerFrame
	subs   map[string]*relay.Subscription
	mu     sync.Mutex
}

func (c *wsConn) close() {
	c.cancel()
	c.mu.Lock()
	for _, sub := range c.subs {
		c.srv.cfg.Relay.Unsubscribe(sub)
	}
	c.subs = nil
	c.mu.Unlock()
	_ = c.ws.CloseNow()
}

func (c *wsConn) readLoop() {
	for {
		typ, data, err := c.ws.Read(c.ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageBinary {
			c.sendError(CodeBadFrame, "only binary protobuf frames are accepted", "")
			continue
		}
		var frame pb.ClientFrame
		if err := proto.Unmarshal(data, &frame); err != nil {
			c.sendError(CodeBadFrame, "protobuf decode failed", "")
			continue
		}
		c.dispatch(&frame)
	}
}

// dispatch is the single place that renders handler errors as wire frames.
func (c *wsConn) dispatch(frame *pb.ClientFrame) {
	var err error
	switch body := frame.Body.(type) {
	case *pb.ClientFrame_Send:
		err = c.handleSend(body.Send)
	case *pb.ClientFrame_Subscribe:
		err = c.handleSubscribe(body.Subscribe)
	case *pb.ClientFrame_Unsubscribe:
		err = c.handleUnsubscribe(body.Unsubscribe)
	case *pb.ClientFrame_Ack:
		err = c.handleReceipt(body.Ack)
	case *pb.ClientFrame_Ping:
		c.send(&pb.ServerFrame{Body: &pb.ServerFrame_Pong{Pong: &pb.Pong{
			ClientTime: frame.GetPing().GetClientTime(),
			ServerTime: c.srv.cfg.Now().UnixMilli(),
		}}})
		return
	default:
		err = fmt.Errorf("%w: empty client frame", errBadRequest)
	}
	if err == nil {
		return
	}
	code := errorCode(err)
	if code == CodeInternal {
		c.srv.cfg.Logger.Error("client frame failed", "err", err, "user", c.id.UserID)
	}
	c.sendError(code, err.Error(), clientMsgID(frame))
}

// errorCode maps domain errors to stable wire codes. This is the only place
// the protocol learns about error taxonomy.
func errorCode(err error) string {
	switch {
	case errors.Is(err, errBadRequest), errors.Is(err, relay.ErrInvalidEnvelope):
		return CodeInvalidEnvelope
	case errors.Is(err, relay.ErrPayloadTooLarge):
		return CodePayloadTooLarge
	case errors.Is(err, errForbidden):
		return CodeForbidden
	case errors.Is(err, errRateLimited):
		return CodeRateLimited
	default:
		return CodeInternal
	}
}

func clientMsgID(frame *pb.ClientFrame) string {
	if send, ok := frame.Body.(*pb.ClientFrame_Send); ok {
		return send.Send.GetEnvelope().GetClientMsgId()
	}
	return ""
}

func (c *wsConn) handleSend(req *pb.SendRequest) error {
	env := req.GetEnvelope()
	if env == nil {
		return fmt.Errorf("%w: send requires an envelope", errBadRequest)
	}
	// Identity comes from the connection, never from the payload.
	if (env.SenderUser != "" && env.SenderUser != c.id.UserID) ||
		(env.SenderDevice != "" && env.SenderDevice != c.id.DeviceID) {
		return fmt.Errorf("%w: sender identity does not match connection", errForbidden)
	}
	env.SenderUser = c.id.UserID
	env.SenderDevice = c.id.DeviceID

	if !c.srv.lim.allow(c.id.DeviceID) {
		return fmt.Errorf("%w: too many sends; slow down", errRateLimited)
	}

	out, duplicate, err := c.srv.cfg.Relay.Append(env)
	if err != nil {
		return err
	}

	c.send(&pb.ServerFrame{Body: &pb.ServerFrame_Ack{Ack: &pb.Ack{
		ConvId:      out.ConvId,
		ClientMsgId: out.ClientMsgId,
		Seq:         out.Seq,
		Ts:          out.Ts,
		Duplicate:   duplicate,
	}}})
	return nil
}

func (c *wsConn) handleSubscribe(req *pb.SubscribeRequest) error {
	if req.GetConvId() == "" {
		return fmt.Errorf("%w: subscribe requires conv_id", errBadRequest)
	}
	sub, latest, err := c.srv.cfg.Relay.Subscribe(req.ConvId, req.SinceSeq)
	if err != nil {
		return err
	}

	c.mu.Lock()
	if old := c.subs[req.ConvId]; old != nil {
		c.srv.cfg.Relay.Unsubscribe(old)
	}
	c.subs[req.ConvId] = sub
	c.mu.Unlock()

	// Send the cursor before the pump starts so clients can set up state.
	c.send(&pb.ServerFrame{Body: &pb.ServerFrame_Subscribed{Subscribed: &pb.Subscribed{
		ConvId:    req.ConvId,
		LatestSeq: latest,
	}}})
	go c.pump(sub)
	return nil
}

func (c *wsConn) handleUnsubscribe(req *pb.UnsubscribeRequest) error {
	if req.GetConvId() == "" {
		return fmt.Errorf("%w: unsubscribe requires conv_id", errBadRequest)
	}
	c.mu.Lock()
	sub := c.subs[req.ConvId]
	delete(c.subs, req.ConvId)
	c.mu.Unlock()
	if sub != nil {
		c.srv.cfg.Relay.Unsubscribe(sub)
	}
	return nil
}

// handleReceipt turns a client ack into a receipt log entry. Receipts are
// messages, not transport state, so they replicate and sync like anything else.
func (c *wsConn) handleReceipt(ack *pb.ClientAck) error {
	if ack.GetConvId() == "" || ack.GetSeq() == 0 ||
		ack.GetKind() == pb.ReceiptKind_RECEIPT_KIND_UNSPECIFIED {
		return fmt.Errorf("%w: ack requires conv_id, seq and kind", errBadRequest)
	}
	if ack.Seq > c.srv.cfg.Relay.LatestSeq(ack.ConvId) {
		return fmt.Errorf("%w: ack references an unknown seq", errBadRequest)
	}

	payload, err := proto.Marshal(&pb.ReceiptPayload{UpToSeq: ack.Seq, Kind: ack.Kind})
	if err != nil {
		return fmt.Errorf("encode receipt: %w", err)
	}
	_, _, err = c.srv.cfg.Relay.Append(&pb.Envelope{
		ConvId:       ack.ConvId,
		ClientMsgId:  fmt.Sprintf("receipt:%s:%d:%d", c.id.DeviceID, ack.Seq, ack.Kind),
		SenderUser:   c.id.UserID,
		SenderDevice: c.id.DeviceID,
		Type:         pb.MsgType_MSG_TYPE_RECEIPT,
		Payload:      payload,
	})
	return err
}

func (c *wsConn) pump(sub *relay.Subscription) {
	for {
		select {
		case <-c.ctx.Done():
			return
		case env, ok := <-sub.Ch():
			if !ok {
				return
			}
			c.send(&pb.ServerFrame{Body: &pb.ServerFrame_Envelope{Envelope: env}})
		}
	}
}

func (c *wsConn) send(frame *pb.ServerFrame) bool {
	select {
	case c.out <- frame:
		return true
	case <-c.ctx.Done():
		return false
	}
}

func (c *wsConn) sendError(code, msg, clientMsgID string) {
	c.send(&pb.ServerFrame{Body: &pb.ServerFrame_Error{Error: &pb.Error{
		Code:        code,
		Message:     msg,
		ClientMsgId: clientMsgID,
	}}})
}

func (c *wsConn) writeLoop() {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case frame := <-c.out:
			data, err := proto.Marshal(frame)
			if err != nil {
				c.srv.cfg.Logger.Error("frame encode failed", "err", err)
				continue
			}
			ctx, cancel := context.WithTimeout(c.ctx, writeTimeout)
			err = c.ws.Write(ctx, websocket.MessageBinary, data)
			cancel()
			if err != nil {
				c.cancel() // unblock the reader/senders; the handler will return
				return
			}
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(c.ctx, writeTimeout)
			err := c.ws.Ping(ctx)
			cancel()
			if err != nil {
				c.cancel()
				return
			}
		}
	}
}
