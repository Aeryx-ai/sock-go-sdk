package sock

import (
	"context"

	sockv1 "github.com/aeryx-ai/sock-contract/gen/go/sock/v1"
)

// Question is a message posted to the owner that Wait can match an answer to.
type Question struct{ Message *sockv1.Message }

// StartAsk posts text to the owner and keeps the posted message, so a caller
// can hand the question to another process before it blocks in Wait.
func (c *Client) StartAsk(ctx context.Context, text string) (*Question, error) {
	m, err := c.Notify(ctx, text)
	if err != nil {
		return nil, err
	}
	return &Question{Message: m}, nil
}

// Answers reports whether m is the reply to q: later in the same
// conversation, from someone other than the asker.
func (q *Question) Answers(m *sockv1.Message) bool {
	return m != nil &&
		m.GetConversationId() == q.Message.GetConversationId() &&
		m.GetSeq() > q.Message.GetSeq() &&
		m.GetSenderId() != q.Message.GetSenderId()
}

// Wait blocks until the first message that answers q arrives on the puppet's
// stream or on handoff (nil allowed), acknowledges it and returns its text.
// The stream reconnects as Listen does. Messages that are not the answer are
// left unacknowledged, so they return on the next stream. When ctx ends, Wait
// returns ctx.Err(); a Listen failure that is final (a refused token) is
// returned as is.
func (c *Client) Wait(ctx context.Context, q *Question, handoff <-chan *sockv1.Message) (string, error) {
	lctx, cancel := context.WithCancel(ctx)
	answer := make(chan string, 1)
	finished := make(chan struct{})
	var listenErr error
	go func() {
		defer close(finished)
		listenErr = c.Listen(lctx, func(ctx context.Context, m *sockv1.Message) error {
			if !q.Answers(m) {
				return nil
			}
			if err := c.Ack(ctx, m.GetId()); err != nil {
				return err
			}
			select {
			case answer <- m.GetText():
			default:
			}
			cancel()
			return nil
		}, ListenOptions{Sleep: c.listenSleep})
	}()
	defer func() {
		cancel()
		<-finished
	}()
	return c.await(ctx, q, handoff, answer, finished, &listenErr)
}

// WaitHandoff is Wait without a stream: the answer comes only on handoff,
// for a process whose deliveries another consumer (a listener that hands the
// answer over) takes. It acknowledges the answer and returns its text, or
// ctx.Err() when ctx ends. It never subscribes, so it leases nothing.
func (c *Client) WaitHandoff(ctx context.Context, q *Question, handoff <-chan *sockv1.Message) (string, error) {
	return c.await(ctx, q, handoff, nil, nil, nil)
}

// await is the wait Wait and WaitHandoff share: the first of an answer the
// stream acked, a handed answer (acked here), the stream ending (finished,
// with *listenErr) or ctx ending. A nil answer or finished never fires.
func (c *Client) await(ctx context.Context, q *Question, handoff <-chan *sockv1.Message, answer <-chan string, finished <-chan struct{}, listenErr *error) (string, error) {
	for {
		select {
		case text := <-answer:
			return text, nil
		case m, ok := <-handoff:
			if !ok {
				handoff = nil
				continue
			}
			if q.Answers(m) {
				if err := c.Ack(ctx, m.GetId()); err != nil {
					return "", err
				}
				return m.GetText(), nil
			}
		case <-finished:
			select {
			case text := <-answer:
				return text, nil
			default:
			}
			if err := ctx.Err(); err != nil {
				return "", err
			}
			return "", *listenErr
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// Ask posts text to the owner and blocks until the owner's next message in
// the conversation, returning its text.
func (c *Client) Ask(ctx context.Context, text string) (string, error) {
	q, err := c.StartAsk(ctx, text)
	if err != nil {
		return "", err
	}
	return c.Wait(ctx, q, nil)
}
