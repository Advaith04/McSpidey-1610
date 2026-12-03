// Command cli is the phase-0 client: send one message or listen to a
// conversation over the relay WebSocket.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	pb "github.com/Advaith04/McSpidey-1610/internal/pb/v1"
)

func main() {
	if err := newRoot().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "cli:", err)
		os.Exit(1)
	}
}

type options struct {
	url    string
	user   string
	device string
}

func newRoot() *cobra.Command {
	o := &options{}
	root := &cobra.Command{
		Use:           "cli",
		Short:         "McSpidey phase-0 client",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&o.url, "url", "ws://127.0.0.1:8080/ws", "relay WebSocket URL")
	root.PersistentFlags().StringVar(&o.user, "user", "", "user id (required)")
	root.PersistentFlags().StringVar(&o.device, "device", "", "device id (required)")
	root.AddCommand(newSendCmd(o), newListenCmd(o))
	return root
}

func newSendCmd(o *options) *cobra.Command {
	var conv, text, clientID, replyTo string
	cmd := &cobra.Command{
		Use:   "send",
		Short: "Send one text message and wait for the server ack",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runSend(cmd.Context(), o, conv, text, clientID, replyTo)
		},
	}
	cmd.Flags().StringVar(&conv, "conv", "", "conversation id (required)")
	cmd.Flags().StringVar(&text, "text", "", "message text (required)")
	cmd.Flags().StringVar(&clientID, "client-msg-id", "", "idempotency key (random if empty)")
	cmd.Flags().StringVar(&replyTo, "reply-to", "", "client_msg_id being replied to")
	return cmd
}

func newListenCmd(o *options) *cobra.Command {
	var conv string
	var since uint64
	var autoAck bool
	cmd := &cobra.Command{
		Use:   "listen",
		Short: "Subscribe to a conversation and print messages",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runListen(o, conv, since, autoAck)
		},
	}
	cmd.Flags().StringVar(&conv, "conv", "", "conversation id (required)")
	cmd.Flags().Uint64Var(&since, "since", 0, "replay messages with seq greater than this")
	cmd.Flags().BoolVar(&autoAck, "ack", true, "send a delivered receipt for incoming text")
	return cmd
}

func runSend(ctx context.Context, o *options, conv, text, clientID, replyTo string) error {
	if conv == "" || text == "" {
		return errors.New("--conv and --text are required")
	}
	if clientID == "" {
		clientID = newClientID()
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	ws, err := o.dial(ctx)
	if err != nil {
		return err
	}
	defer ws.CloseNow()

	welcome, err := readFrame(ctx, ws)
	if err != nil {
		return err
	}
	if welcome.GetWelcome() == nil {
		return fmt.Errorf("expected welcome, got %T", welcome.Body)
	}

	payload, err := proto.Marshal(&pb.TextPayload{Text: text, ReplyToClientMsgId: replyTo})
	if err != nil {
		return fmt.Errorf("encode text: %w", err)
	}
	err = writeFrame(ctx, ws, &pb.ClientFrame{Body: &pb.ClientFrame_Send{Send: &pb.SendRequest{
		Envelope: &pb.Envelope{
			ConvId:      conv,
			ClientMsgId: clientID,
			Type:        pb.MsgType_MSG_TYPE_TEXT,
			Payload:     payload,
		},
	}}})
	if err != nil {
		return err
	}

	for {
		f, err := readFrame(ctx, ws)
		if err != nil {
			return err
		}
		if a := f.GetAck(); a != nil && a.ClientMsgId == clientID {
			fmt.Printf("seq=%d ts=%d duplicate=%t\n", a.Seq, a.Ts, a.Duplicate)
			return nil
		}
		if e := f.GetError(); e != nil {
			return fmt.Errorf("%s: %s", e.Code, e.Message)
		}
	}
}

func runListen(o *options, conv string, since uint64, autoAck bool) error {
	if conv == "" {
		return errors.New("--conv is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ws, err := o.dial(ctx)
	if err != nil {
		return err
	}
	defer ws.CloseNow()

	welcome, err := readFrame(ctx, ws)
	if err != nil {
		return err
	}
	if w := welcome.GetWelcome(); w != nil {
		fmt.Fprintf(os.Stderr, "connected as %s/%s (server %s)\n", w.UserId, w.DeviceId, w.ServerId)
	}

	if err := writeFrame(ctx, ws, subscribeFrame(conv, since)); err != nil {
		return err
	}

	var lastSeq = since
	for {
		f, err := readFrame(ctx, ws)
		if err != nil {
			if ctx.Err() != nil {
				return nil // Ctrl-C
			}
			return err
		}

		switch {
		case f.GetSubscribed() != nil:
			s := f.GetSubscribed()
			fmt.Fprintf(os.Stderr, "subscribed conv=%s latest=%d\n", s.ConvId, s.LatestSeq)

		case f.GetEnvelope() != nil:
			env := f.GetEnvelope()
			if env.Seq <= lastSeq {
				continue // replay overlap after a resubscribe
			}
			if lastSeq > 0 && env.Seq > lastSeq+1 {
				fmt.Fprintf(os.Stderr, "gap: have %d, got %d; resubscribing\n", lastSeq, env.Seq)
				if err := writeFrame(ctx, ws, subscribeFrame(conv, lastSeq)); err != nil {
					return err
				}
				continue
			}
			fmt.Println(formatEnvelope(env))
			lastSeq = env.Seq

			if autoAck && env.Type == pb.MsgType_MSG_TYPE_TEXT && env.SenderDevice != o.device {
				if err := writeFrame(ctx, ws, ackFrame(conv, env.Seq)); err != nil {
					return err
				}
			}

		case f.GetError() != nil:
			e := f.GetError()
			fmt.Fprintf(os.Stderr, "error %s: %s\n", e.Code, e.Message)
			if e.Fatal {
				return fmt.Errorf("%s: %s", e.Code, e.Message)
			}
		}
	}
}

func (o *options) dial(ctx context.Context) (*websocket.Conn, error) {
	if o.user == "" || o.device == "" {
		return nil, errors.New("--user and --device are required")
	}
	ws, resp, err := websocket.Dial(ctx, o.url, &websocket.DialOptions{HTTPHeader: http.Header{
		"X-User-Id":   {o.user},
		"X-Device-Id": {o.device},
	}})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("dial %s: %w (http %s)", o.url, err, resp.Status)
		}
		return nil, fmt.Errorf("dial %s: %w", o.url, err)
	}
	ws.SetReadLimit(1 << 20)
	return ws, nil
}

func readFrame(ctx context.Context, ws *websocket.Conn) (*pb.ServerFrame, error) {
	typ, data, err := ws.Read(ctx)
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageBinary {
		return nil, fmt.Errorf("unexpected frame type %v", typ)
	}
	var f pb.ServerFrame
	if err := proto.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("decode frame: %w", err)
	}
	return &f, nil
}

func writeFrame(ctx context.Context, ws *websocket.Conn, f *pb.ClientFrame) error {
	data, err := proto.Marshal(f)
	if err != nil {
		return fmt.Errorf("encode frame: %w", err)
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return ws.Write(wctx, websocket.MessageBinary, data)
}

func subscribeFrame(conv string, since uint64) *pb.ClientFrame {
	return &pb.ClientFrame{Body: &pb.ClientFrame_Subscribe{Subscribe: &pb.SubscribeRequest{
		ConvId: conv, SinceSeq: since,
	}}}
}

func ackFrame(conv string, seq uint64) *pb.ClientFrame {
	return &pb.ClientFrame{Body: &pb.ClientFrame_Ack{Ack: &pb.ClientAck{
		ConvId: conv, Seq: seq, Kind: pb.ReceiptKind_RECEIPT_KIND_DELIVERED,
	}}}
}

func formatEnvelope(env *pb.Envelope) string {
	from := env.SenderUser + "/" + env.SenderDevice
	switch env.Type {
	case pb.MsgType_MSG_TYPE_TEXT:
		var p pb.TextPayload
		if err := proto.Unmarshal(env.Payload, &p); err == nil {
			out := fmt.Sprintf("[seq %d] %s: %s", env.Seq, from, p.Text)
			if p.ReplyToClientMsgId != "" {
				out += fmt.Sprintf(" (reply to %s)", p.ReplyToClientMsgId)
			}
			return out
		}
	case pb.MsgType_MSG_TYPE_RECEIPT:
		var p pb.ReceiptPayload
		if err := proto.Unmarshal(env.Payload, &p); err == nil {
			kind := "delivered"
			if p.Kind == pb.ReceiptKind_RECEIPT_KIND_READ {
				kind = "read"
			}
			return fmt.Sprintf("[seq %d] %s: receipt %s up_to=%d", env.Seq, from, kind, p.UpToSeq)
		}
	}
	return fmt.Sprintf("[seq %d] %s type=%s bytes=%d", env.Seq, from, env.Type, len(env.Payload))
}

func newClientID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("local-%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("%d-%s", time.Now().UnixNano(), hex.EncodeToString(b[:]))
}
