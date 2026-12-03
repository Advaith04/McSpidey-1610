package relay

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/Advaith04/McSpidey-1610/internal/pb/v1"
)

func textEnv(conv, device, clientID, text string) *pb.Envelope {
	return &pb.Envelope{
		ConvId:       conv,
		ClientMsgId:  clientID,
		SenderUser:   "u-" + device,
		SenderDevice: device,
		Type:         pb.MsgType_MSG_TYPE_TEXT,
		Payload:      []byte(text),
	}
}

func TestAppendAssignsMonotonicSeq(t *testing.T) {
	r := New(Config{})
	var got []uint64
	for i := 1; i <= 3; i++ {
		out, dup, err := r.Append(textEnv("c1", "d1", fmt.Sprintf("m%d", i), "hi"))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if dup {
			t.Fatalf("append %d: unexpected duplicate", i)
		}
		got = append(got, out.Seq)
		if out.Ts == 0 {
			t.Fatalf("append %d: server ts not set", i)
		}
	}
	want := []uint64{1, 2, 3}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("seqs = %v, want %v", got, want)
		}
	}
}

func TestIdempotentResendReturnsOriginalSeq(t *testing.T) {
	r := New(Config{})
	first, _, err := r.Append(textEnv("c1", "d1", "client-1", "hello"))
	if err != nil {
		t.Fatal(err)
	}

	// Same device + client_msg_id, different payload: must be ignored.
	resend := textEnv("c1", "d1", "client-1", "SHOULD NOT WIN")
	second, dup, err := r.Append(resend)
	if err != nil {
		t.Fatal(err)
	}
	if !dup {
		t.Fatal("resend was not reported as duplicate")
	}
	if second.Seq != first.Seq {
		t.Fatalf("resend seq = %d, want original %d", second.Seq, first.Seq)
	}
	if string(second.Payload) != "hello" {
		t.Fatalf("resend stored payload = %q, want original", second.Payload)
	}
	if n := len(r.Since("c1", 0)); n != 1 {
		t.Fatalf("log has %d entries, want 1 (duplicate must not append)", n)
	}
}

func TestConcurrentAppendsHaveUniqueOrderedSeqs(t *testing.T) {
	r := New(Config{})
	const n = 200

	seqs := make(chan uint64, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out, _, err := r.Append(textEnv("c1", fmt.Sprintf("d%d", i), fmt.Sprintf("m%d", i), "x"))
			if err != nil {
				t.Errorf("append: %v", err)
				return
			}
			seqs <- out.Seq
		}(i)
	}
	wg.Wait()
	close(seqs)

	seen := make(map[uint64]bool, n)
	for s := range seqs {
		if s == 0 || s > n {
			t.Fatalf("seq %d out of range 1..%d", s, n)
		}
		if seen[s] {
			t.Fatalf("duplicate seq %d", s)
		}
		seen[s] = true
	}
	if len(seen) != n {
		t.Fatalf("got %d unique seqs, want %d", len(seen), n)
	}
	// The stored log must be in the same order as the assigned seqs.
	msgs := r.Since("c1", 0)
	for i, m := range msgs {
		if m.Seq != uint64(i+1) {
			t.Fatalf("log[%d].seq = %d, want %d", i, m.Seq, i+1)
		}
	}
}

func TestSubscribeReplaysThenStreamsLive(t *testing.T) {
	r := New(Config{})
	for i := 1; i <= 5; i++ {
		if _, _, err := r.Append(textEnv("c1", "d1", fmt.Sprintf("m%d", i), "x")); err != nil {
			t.Fatal(err)
		}
	}

	sub, latest, err := r.Subscribe("c1", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Unsubscribe(sub)
	if latest != 5 {
		t.Fatalf("latest = %d, want 5", latest)
	}

	var replayed []uint64
	for i := 0; i < 3; i++ {
		select {
		case m := <-sub.Ch():
			replayed = append(replayed, m.Seq)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for replay")
		}
	}
	for i, s := range replayed {
		if s != uint64(i+3) {
			t.Fatalf("replay = %v, want [3 4 5]", replayed)
		}
	}

	if _, _, err := r.Append(textEnv("c1", "d2", "live-1", "y")); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-sub.Ch():
		if m.Seq != 6 {
			t.Fatalf("live seq = %d, want 6", m.Seq)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live frame")
	}
}

func TestSlowSubscriberDropsInsteadOfBlocking(t *testing.T) {
	r := New(Config{SubBuffer: 1})
	sub, _, err := r.Subscribe("c1", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Unsubscribe(sub)

	for i := 1; i <= 20; i++ {
		if _, _, err := r.Append(textEnv("c1", "d1", fmt.Sprintf("m%d", i), "x")); err != nil {
			t.Fatalf("append %d blocked or failed: %v", i, err)
		}
	}
	if sub.Dropped() == 0 {
		t.Fatal("expected drops for a slow subscriber")
	}
}

func TestRetentionTrimsOldMessages(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	r := New(Config{
		Retention: time.Hour,
		Clock:     func() time.Time { return now },
	})

	if _, _, err := r.Append(textEnv("c1", "d1", "old", "old")); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	second, _, err := r.Append(textEnv("c1", "d1", "new", "new"))
	if err != nil {
		t.Fatal(err)
	}

	msgs := r.Since("c1", 0)
	if len(msgs) != 1 || msgs[0].Seq != second.Seq {
		t.Fatalf("retention kept %d messages, want only seq %d", len(msgs), second.Seq)
	}

	// Dedupe entries share the retention window, so a resend after the
	// window is a new message with a new seq. That is intentional: a retry
	// eight days later must not be rejected forever, and the original ack
	// has long been lost by then.
	out, dup, err := r.Append(textEnv("c1", "d1", "old", "old"))
	if err != nil {
		t.Fatal(err)
	}
	if dup {
		t.Fatal("resend after retention was incorrectly deduped")
	}
	if out.Seq != second.Seq+1 {
		t.Fatalf("resend seq = %d, want %d", out.Seq, second.Seq+1)
	}
}

func TestValidationRejectsBadEnvelopes(t *testing.T) {
	r := New(Config{MaxPayload: 4})
	tests := []struct {
		name string
		env  *pb.Envelope
		want error
	}{
		{"nil", nil, ErrInvalidEnvelope},
		{"empty conv", textEnv("", "d1", "m1", "x"), ErrInvalidEnvelope},
		{"empty client id", textEnv("c1", "d1", "", "x"), ErrInvalidEnvelope},
		{"empty device", textEnv("c1", "", "m1", "x"), ErrInvalidEnvelope},
		{"unset type", func() *pb.Envelope { e := textEnv("c1", "d1", "m1", "x"); e.Type = 0; return e }(), ErrInvalidEnvelope},
		{"client seq", func() *pb.Envelope { e := textEnv("c1", "d1", "m1", "x"); e.Seq = 7; return e }(), ErrInvalidEnvelope},
		{"payload", textEnv("c1", "d1", "m1", "too long"), ErrPayloadTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := r.Append(tt.env); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}
