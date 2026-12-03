// Package relay implements the in-memory, per-conversation single-writer log
// from docs/architecture.md. Phase 1 swaps the storage behind the same
// semantics; the ordering guarantees and idempotency rules do not change.
package relay

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/Advaith04/McSpidey-1610/internal/pb/v1"
	"google.golang.org/protobuf/proto"
)

var (
	ErrInvalidEnvelope = errors.New("relay: invalid envelope")
	ErrPayloadTooLarge = errors.New("relay: payload too large")
)

const (
	defaultSubBuffer  = 1024
	defaultMaxPayload = 64 << 10
)

// Config controls retention and limits. Zero values mean "use the default".
type Config struct {
	// Retention is how long messages stay readable in the log. 0 means forever.
	Retention time.Duration
	// MaxPayload caps the opaque envelope payload in bytes.
	MaxPayload int
	// SubBuffer is the per-subscription buffer. A slow subscriber drops frames
	// and recovers via its cursor; it never blocks the writer.
	SubBuffer int
	// Clock is injectable for tests. Nil means time.Now.
	Clock func() time.Time
}

// Relay owns all conversations. Conversations are independent: appends to
// different conv_ids never contend.
type Relay struct {
	cfg  Config
	mu   sync.RWMutex
	conv map[string]*conversation
}

type dedupeEntry struct {
	seq uint64
	at  int64
}

type conversation struct {
	id string

	mu     sync.Mutex
	msgs   []*pb.Envelope
	base   uint64 // seq of msgs[0]; valid only when len(msgs) > 0
	next   uint64 // last assigned seq
	dedupe map[string]dedupeEntry
	subs   map[uint64]*Subscription
	nextID uint64
}

// Subscription is a live view of a conversation starting after a cursor.
type Subscription struct {
	id     uint64
	convID string
	ch     chan *pb.Envelope
	drops  atomic.Int64
}

// New creates a relay.
func New(cfg Config) *Relay {
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = defaultMaxPayload
	}
	if cfg.SubBuffer <= 0 {
		cfg.SubBuffer = defaultSubBuffer
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return &Relay{cfg: cfg, conv: make(map[string]*conversation)}
}

func (r *Relay) now() time.Time { return r.cfg.Clock() }

// Append is the only write path. It assigns the next seq for the conversation
// and returns the stored envelope. Resending the same (sender_device,
// client_msg_id) returns the original envelope with duplicate=true and does
// not write a second entry.
func (r *Relay) Append(in *pb.Envelope) (out *pb.Envelope, duplicate bool, err error) {
	if err := r.validate(in); err != nil {
		return nil, false, err
	}

	c := r.conversation(in.ConvId)
	c.mu.Lock()
	defer c.mu.Unlock()

	key := in.SenderDevice + "\x00" + in.ClientMsgId
	if e, ok := c.dedupe[key]; ok {
		if e.seq >= c.base && e.seq-c.base < uint64(len(c.msgs)) {
			return c.msgs[e.seq-c.base], true, nil
		}
		// Original was trimmed by retention; still honour idempotency.
		return &pb.Envelope{
			ConvId:       in.ConvId,
			ClientMsgId:  in.ClientMsgId,
			Seq:          e.seq,
			SenderUser:   in.SenderUser,
			SenderDevice: in.SenderDevice,
			Type:         in.Type,
			Version:      1,
		}, true, nil
	}

	c.next++
	out = proto.Clone(in).(*pb.Envelope)
	out.Seq = c.next
	out.Ts = r.now().UnixMilli()
	if out.Version == 0 {
		out.Version = 1
	}
	if len(c.msgs) == 0 {
		c.base = out.Seq
	}
	c.msgs = append(c.msgs, out)
	c.dedupe[key] = dedupeEntry{seq: out.Seq, at: out.Ts}
	r.trimLocked(c)

	for _, s := range c.subs {
		select {
		case s.ch <- out:
		default:
			s.drops.Add(1)
		}
	}
	return out, false, nil
}

// Subscribe registers a live subscription and replays everything with
// seq > since. The backlog is enqueued under the same lock that appends take,
// so no message can slip between replay and live delivery. latest is the
// conversation's current high-water mark at subscription time.
func (r *Relay) Subscribe(convID string, since uint64) (sub *Subscription, latest uint64, err error) {
	if convID == "" {
		return nil, 0, fmt.Errorf("%w: empty conv_id", ErrInvalidEnvelope)
	}
	c := r.conversation(convID)
	c.mu.Lock()
	defer c.mu.Unlock()

	sub = &Subscription{
		id:     c.nextID,
		convID: convID,
		ch:     make(chan *pb.Envelope, r.cfg.SubBuffer),
	}
	c.nextID++
	for _, m := range c.msgs {
		if m.Seq > since {
			select {
			case sub.ch <- m:
			default:
				sub.drops.Add(1)
			}
		}
	}
	c.subs[sub.id] = sub
	return sub, c.next, nil
}

// Unsubscribe detaches and closes the subscription channel. Safe to call once
// per subscription; the server owns that lifecycle.
func (r *Relay) Unsubscribe(sub *Subscription) {
	if sub == nil {
		return
	}
	r.mu.RLock()
	c := r.conv[sub.convID]
	r.mu.RUnlock()
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.subs[sub.id]; !ok {
		return
	}
	delete(c.subs, sub.id)
	close(sub.ch)
}

// Since returns the retained messages with seq > since, oldest first.
func (r *Relay) Since(convID string, since uint64) []*pb.Envelope {
	r.mu.RLock()
	c := r.conv[convID]
	r.mu.RUnlock()
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*pb.Envelope, 0, len(c.msgs))
	for _, m := range c.msgs {
		if m.Seq > since {
			out = append(out, m)
		}
	}
	return out
}

// LatestSeq is the high-water mark of a conversation (0 if it has none).
func (r *Relay) LatestSeq(convID string) uint64 {
	r.mu.RLock()
	c := r.conv[convID]
	r.mu.RUnlock()
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.next
}

// Ch is the receive side of a subscription. It is closed by Unsubscribe.
func (s *Subscription) Ch() <-chan *pb.Envelope { return s.ch }

// ConvID reports which conversation the subscription belongs to.
func (s *Subscription) ConvID() string { return s.convID }

// Dropped counts frames lost because the consumer fell behind.
func (s *Subscription) Dropped() int64 { return s.drops.Load() }

// Stats reports conversation and retained-message counts for health output.
func (r *Relay) Stats() (conversations, messages int) {
	r.mu.RLock()
	convs := make([]*conversation, 0, len(r.conv))
	for _, c := range r.conv {
		convs = append(convs, c)
	}
	r.mu.RUnlock()
	for _, c := range convs {
		c.mu.Lock()
		messages += len(c.msgs)
		c.mu.Unlock()
	}
	return len(convs), messages
}

func (r *Relay) conversation(id string) *conversation {
	r.mu.RLock()
	c := r.conv[id]
	r.mu.RUnlock()
	if c != nil {
		return c
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if c = r.conv[id]; c == nil {
		c = &conversation{
			id:     id,
			dedupe: make(map[string]dedupeEntry),
			subs:   make(map[uint64]*Subscription),
		}
		r.conv[id] = c
	}
	return c
}

func (r *Relay) validate(e *pb.Envelope) error {
	switch {
	case e == nil:
		return fmt.Errorf("%w: nil", ErrInvalidEnvelope)
	case e.ConvId == "" || len(e.ConvId) > 128:
		return fmt.Errorf("%w: conv_id", ErrInvalidEnvelope)
	case e.ClientMsgId == "" || len(e.ClientMsgId) > 128:
		return fmt.Errorf("%w: client_msg_id", ErrInvalidEnvelope)
	case e.SenderUser == "" || len(e.SenderUser) > 128:
		return fmt.Errorf("%w: sender_user", ErrInvalidEnvelope)
	case e.SenderDevice == "" || len(e.SenderDevice) > 128:
		return fmt.Errorf("%w: sender_device", ErrInvalidEnvelope)
	case e.Seq != 0:
		return fmt.Errorf("%w: clients must send seq=0", ErrInvalidEnvelope)
	case e.Type == pb.MsgType_MSG_TYPE_UNSPECIFIED:
		return fmt.Errorf("%w: type", ErrInvalidEnvelope)
	case e.Version > 1:
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidEnvelope, e.Version)
	}
	if len(e.Payload) > r.cfg.MaxPayload {
		return fmt.Errorf("%w: %d > %d bytes", ErrPayloadTooLarge, len(e.Payload), r.cfg.MaxPayload)
	}
	return nil
}

// trimLocked enforces retention. It only runs on append, so a quiet
// conversation keeps its tail until the next write; the GC job that fixes that
// arrives with the durable store in phase 1.
func (r *Relay) trimLocked(c *conversation) {
	if r.cfg.Retention <= 0 || len(c.msgs) == 0 {
		return
	}
	cutoff := r.now().Add(-r.cfg.Retention).UnixMilli()
	i := 0
	for i < len(c.msgs) && c.msgs[i].Ts < cutoff {
		i++
	}
	if i == 0 {
		return
	}
	c.msgs = append([]*pb.Envelope(nil), c.msgs[i:]...)
	if len(c.msgs) > 0 {
		c.base = c.msgs[0].Seq
	} else {
		c.base = c.next + 1
	}
	for k, e := range c.dedupe {
		if e.at < cutoff {
			delete(c.dedupe, k)
		}
	}
}
