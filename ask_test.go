package sock

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"

	sockv1 "github.com/aeryx-ai/sock-contract/gen/go/sock/v1"
)

func askMsg(id, conv string, seq int64, sender, text string) *sockv1.Message {
	return &sockv1.Message{Id: id, ConversationId: conv, Seq: seq, SenderId: sender, Body: &sockv1.Message_Text{Text: text}}
}

func askHub(deliver ...*sockv1.Message) *hub {
	return &hub{
		notified: askMsg("q", "conv-d", 5, "puppet-1", "ready?"),
		subscribe: func(_ int, ctx context.Context, s *connect.ServerStream[sockv1.SubscribeResponse]) error {
			for _, m := range deliver {
				if err := s.Send(&sockv1.SubscribeResponse{Event: &sockv1.SubscribeResponse_Message{Message: m}}); err != nil {
					return err
				}
			}
			<-ctx.Done()
			return nil
		},
	}
}

func TestAskReturnsOwnersNextMessage(t *testing.T) {
	h := askHub(
		askMsg("a3", "conv-d", 3, "owner", "old"),
		askMsg("a9", "conv-g", 9, "owner", "other chat"),
		askMsg("a6", "conv-d", 6, "owner", "yes"),
	)
	c := serveHub(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := c.Ask(ctx, "ready?")
	if err != nil || got != "yes" {
		t.Fatalf("Ask = %q, %v", got, err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.acks) != 1 || len(h.acks[0]) != 1 || h.acks[0][0] != "a6" {
		t.Fatalf("acks = %v, want [[a6]]", h.acks)
	}
}

func TestAskIgnoresOwnEcho(t *testing.T) {
	c := serveHub(t, askHub(
		askMsg("e6", "conv-d", 6, "puppet-1", "ready?"),
		askMsg("a7", "conv-d", 7, "owner", "ok"),
	))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := c.Ask(ctx, "ready?"); err != nil || got != "ok" {
		t.Fatalf("Ask = %q, %v", got, err)
	}
}

func TestAskTakesHandoff(t *testing.T) {
	h := askHub()
	c := serveHub(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q, err := c.StartAsk(ctx, "ready?")
	if err != nil {
		t.Fatal(err)
	}
	handoff := make(chan *sockv1.Message, 2)
	handoff <- askMsg("n4", "conv-d", 4, "owner", "stale")
	handoff <- askMsg("a6", "conv-d", 6, "owner", "via listen")
	got, err := c.Wait(ctx, q, handoff)
	if err != nil || got != "via listen" {
		t.Fatalf("Wait = %q, %v", got, err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.acks) != 1 || h.acks[0][0] != "a6" {
		t.Fatalf("acks = %v, want [[a6]]", h.acks)
	}
}

// WaitHandoff takes the answer only from handoff, never opening a stream, and
// acks it
func TestWaitHandoffNeverSubscribes(t *testing.T) {
	h := askHub(askMsg("s6", "conv-d", 6, "owner", "from a stream"))
	c := serveHub(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q, err := c.StartAsk(ctx, "ready?")
	if err != nil {
		t.Fatal(err)
	}
	handoff := make(chan *sockv1.Message, 2)
	handoff <- askMsg("n4", "conv-d", 4, "owner", "stale")
	handoff <- askMsg("a6", "conv-d", 6, "owner", "via listen")
	got, err := c.WaitHandoff(ctx, q, handoff)
	if err != nil || got != "via listen" {
		t.Fatalf("WaitHandoff = %q, %v", got, err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.attempts != 0 {
		t.Fatalf("subscribed %d times", h.attempts)
	}
	if len(h.acks) != 1 || h.acks[0][0] != "a6" {
		t.Fatalf("acks = %v, want [[a6]]", h.acks)
	}
}

func TestWaitHandoffEndsWithCtx(t *testing.T) {
	c := serveHub(t, askHub())
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	q, err := c.StartAsk(ctx, "ready?")
	if err != nil {
		t.Fatal(err)
	}
	handoff := make(chan *sockv1.Message)
	close(handoff)
	if _, err := c.WaitHandoff(ctx, q, handoff); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
}

func TestAskTimeout(t *testing.T) {
	c := serveHub(t, askHub())
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Ask(ctx, "ready?"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
}

func TestAskReconnects(t *testing.T) {
	h := askHub()
	answer := askMsg("a6", "conv-d", 6, "owner", "back")
	h.subscribe = func(n int, _ context.Context, s *connect.ServerStream[sockv1.SubscribeResponse]) error {
		if n == 0 {
			return Unavailable()
		}
		return s.Send(&sockv1.SubscribeResponse{Event: &sockv1.SubscribeResponse_Message{Message: answer}})
	}
	c := serveHub(t, h)
	c.listenSleep = func(context.Context, time.Duration) error { return nil }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := c.Ask(ctx, "ready?"); err != nil || got != "back" {
		t.Fatalf("Ask = %q, %v", got, err)
	}
}

func TestNotifySendsFreshKey(t *testing.T) {
	h := &hub{}
	c := serveHub(t, h)
	for range 2 {
		if _, err := c.Notify(context.Background(), "hi"); err != nil {
			t.Fatal(err)
		}
	}
	if len(h.keys) != 2 || h.keys[0] == "" || h.keys[1] == "" || h.keys[0] == h.keys[1] {
		t.Fatalf("keys = %v", h.keys)
	}
}
