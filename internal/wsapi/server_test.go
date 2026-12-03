package wsapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	pb "github.com/Advaith04/McSpidey-1610/internal/pb/v1"
	"github.com/Advaith04/McSpidey-1610/internal/relay"
)

func startServer(t *testing.T) *httptest.Server {
	t.Helper()
	hs := httptest.NewServer(New(Config{Relay: relay.New(relay.Config{})}).Handler())
	t.Cleanup(hs.Close)
	return hs
}

func dial(t *testing.T, hs *httptest.Server, user, device string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(hs.URL, "http") + "/ws"
	ws, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: http.Header{
		"X-User-Id":   {user},
		"X-Device-Id": {device},
	}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	return ws
}

func write(t *testing.T, ws *websocket.Conn, f *pb.ClientFrame) {
	t.Helper()
	data, err := proto.Marshal(f)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ws.Write(ctx, websocket.MessageBinary, data); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func read(t *testing.T, ws *websocket.Conn) *pb.ServerFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, data, err := ws.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var f pb.ServerFrame
	if err := proto.Unmarshal(data, &f); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &f
}

func expectWelcome(t *testing.T, ws *websocket.Conn, user, device string) {
	t.Helper()
	f := read(t, ws)
	w := f.GetWelcome()
	if w == nil || w.UserId != user || w.DeviceId != device {
		t.Fatalf("expected welcome for %s/%s, got %v", user, device, f)
	}
}

func sendText(t *testing.T, ws *websocket.Conn, conv, clientID, text string) {
	t.Helper()
	payload, _ := proto.Marshal(&pb.TextPayload{Text: text})
	write(t, ws, &pb.ClientFrame{Body: &pb.ClientFrame_Send{Send: &pb.SendRequest{
		Envelope: &pb.Envelope{
			ConvId:      conv,
			ClientMsgId: clientID,
			Type:        pb.MsgType_MSG_TYPE_TEXT,
			Payload:     payload,
		},
	}}})
}

func subscribe(t *testing.T, ws *websocket.Conn, conv string, since uint64) uint64 {
	t.Helper()
	write(t, ws, &pb.ClientFrame{Body: &pb.ClientFrame_Subscribe{Subscribe: &pb.SubscribeRequest{
		ConvId: conv, SinceSeq: since,
	}}})
	f := read(t, ws)
	sub := f.GetSubscribed()
	if sub == nil {
		t.Fatalf("expected subscribed, got %v", f)
	}
	return sub.LatestSeq
}

func TestSendSubscribeReceiptAndIdempotentResend(t *testing.T) {
	hs := startServer(t)
	alice := dial(t, hs, "alice", "alice-laptop")
	bob := dial(t, hs, "bob", "bob-laptop")
	expectWelcome(t, alice, "alice", "alice-laptop")
	expectWelcome(t, bob, "bob", "bob-laptop")

	if latest := subscribe(t, bob, "c1", 0); latest != 0 {
		t.Fatalf("bob latest = %d, want 0", latest)
	}

	sendText(t, alice, "c1", "a1", "hello")

	ack := read(t, alice).GetAck()
	if ack == nil || ack.Seq != 1 || ack.Duplicate {
		t.Fatalf("alice ack = %v, want seq 1, duplicate false", ack)
	}

	env := read(t, bob).GetEnvelope()
	if env == nil || env.Seq != 1 || env.ClientMsgId != "a1" {
		t.Fatalf("bob envelope = %v, want seq 1 client a1", env)
	}
	var text pb.TextPayload
	if err := proto.Unmarshal(env.Payload, &text); err != nil || text.Text != "hello" {
		t.Fatalf("payload = %q, err = %v", text.Text, err)
	}

	// Bob reports delivery; the server turns it into a sequenced receipt.
	write(t, bob, &pb.ClientFrame{Body: &pb.ClientFrame_Ack{Ack: &pb.ClientAck{
		ConvId: "c1", Seq: 1, Kind: pb.ReceiptKind_RECEIPT_KIND_DELIVERED,
	}}})

	// Alice subscribes after the message: she should get the receipt live.
	if latest := subscribe(t, alice, "c1", 1); latest != 1 {
		t.Fatalf("alice latest = %d, want 1", latest)
	}
	receiptEnv := read(t, alice).GetEnvelope()
	if receiptEnv == nil || receiptEnv.Type != pb.MsgType_MSG_TYPE_RECEIPT || receiptEnv.Seq != 2 {
		t.Fatalf("receipt envelope = %v, want seq 2 receipt", receiptEnv)
	}
	var receipt pb.ReceiptPayload
	if err := proto.Unmarshal(receiptEnv.Payload, &receipt); err != nil ||
		receipt.UpToSeq != 1 || receipt.Kind != pb.ReceiptKind_RECEIPT_KIND_DELIVERED {
		t.Fatalf("receipt payload = (up_to %d, kind %v), err = %v", receipt.UpToSeq, receipt.Kind, err)
	}
	// Bob is subscribed too; drain his copy so the connection stays clean.
	_ = read(t, bob)

	// Same client_msg_id: same seq, duplicate flag set, no new log entry.
	sendText(t, alice, "c1", "a1", "hello")
	resendAck := read(t, alice).GetAck()
	if resendAck == nil || resendAck.Seq != 1 || !resendAck.Duplicate {
		t.Fatalf("resend ack = %v, want seq 1, duplicate true", resendAck)
	}
}

func TestReconnectResumesFromCursor(t *testing.T) {
	hs := startServer(t)
	alice := dial(t, hs, "alice", "alice-laptop")
	expectWelcome(t, alice, "alice", "alice-laptop")

	bob := dial(t, hs, "bob", "bob-laptop")
	expectWelcome(t, bob, "bob", "bob-laptop")
	subscribe(t, bob, "c1", 0)

	sendText(t, alice, "c1", "a1", "one")
	read(t, alice) // ack
	read(t, bob)   // live delivery
	_ = bob.Close(websocket.StatusNormalClosure, "")

	sendText(t, alice, "c1", "a2", "two")
	read(t, alice) // ack

	// New device/connection resumes from the last seq it saw.
	bob2 := dial(t, hs, "bob", "bob-laptop-2")
	expectWelcome(t, bob2, "bob", "bob-laptop-2")
	if latest := subscribe(t, bob2, "c1", 1); latest != 2 {
		t.Fatalf("latest = %d, want 2", latest)
	}
	env := read(t, bob2).GetEnvelope()
	if env == nil || env.Seq != 2 || env.ClientMsgId != "a2" {
		t.Fatalf("resume envelope = %v, want seq 2 a2", env)
	}
}

func TestRateLimitRejectsBurst(t *testing.T) {
	r := relay.New(relay.Config{})
	hs := httptest.NewServer(New(Config{Relay: r, RatePerSec: 1, RateBurst: 1}).Handler())
	t.Cleanup(hs.Close)

	alice := dial(t, hs, "alice", "alice-laptop")
	expectWelcome(t, alice, "alice", "alice-laptop")

	sendText(t, alice, "c1", "a1", "one")
	if ack := read(t, alice).GetAck(); ack == nil {
		t.Fatal("first send should be accepted")
	}
	sendText(t, alice, "c1", "a2", "two")
	e := read(t, alice).GetError()
	if e == nil || e.Code != CodeRateLimited {
		t.Fatalf("second send error = %v, want %s", e, CodeRateLimited)
	}
}
