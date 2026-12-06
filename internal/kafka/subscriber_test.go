package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/IBM/sarama"

	"event-delivery-lab/internal/event"
)

func TestConsumeClaimCommitsOnlyAfterSuccessfulHandling(t *testing.T) {
	handleErr := errors.New("database unavailable")
	for _, tc := range []struct {
		name      string
		handleErr error
		wantSteps []string
	}{
		{
			name:      "success",
			wantSteps: []string{"handle", "mark", "commit"},
		},
		{
			name:      "handler error",
			handleErr: handleErr,
			wantSteps: []string{"handle"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := event.Event{
				EventID:       "event-1",
				RequestID:     "request-1",
				Type:          event.Created,
				SchemaVersion: 1,
				Version:       1,
				OccurredAt:    time.Unix(1, 0).UTC(),
				Payload: event.Payload{
					ProductID:   1,
					WarehouseID: 2,
					Reason:      "damaged",
				},
			}
			body, err := json.Marshal(e)
			if err != nil {
				t.Fatal(err)
			}

			record := &sarama.ConsumerMessage{
				Topic:     event.Topic,
				Partition: 1,
				Offset:    42,
				Key:       []byte(e.RequestID),
				Value:     body,
			}
			messages := make(chan *sarama.ConsumerMessage, 1)
			messages <- record
			close(messages)

			var steps []string
			session := &testSession{ctx: t.Context(), steps: &steps}
			handler := &groupHandler{
				handle: func(ctx context.Context, got event.Event) error {
					steps = append(steps, "handle")
					if got != e {
						t.Fatalf("event = %+v, want %+v", got, e)
					}
					if _, ok := ctx.Deadline(); !ok {
						t.Fatal("handler context has no deadline")
					}
					return tc.handleErr
				},
			}

			err = handler.ConsumeClaim(session, &testClaim{messages: messages})
			if !errors.Is(err, tc.handleErr) {
				t.Fatalf("error = %v, want %v", err, tc.handleErr)
			}
			if !slices.Equal(steps, tc.wantSteps) {
				t.Fatalf("steps = %v, want %v", steps, tc.wantSteps)
			}
			if tc.handleErr == nil && session.marked != record {
				t.Fatal("marked a different message")
			}
		})
	}
}

func TestHandleRecordRejectsInvalidMessageWithoutCommitting(t *testing.T) {
	for _, tc := range []struct {
		name  string
		key   string
		value string
	}{
		{
			name:  "invalid JSON",
			key:   "request-1",
			value: "{",
		},
		{
			name:  "key mismatch",
			key:   "request-2",
			value: `{"request_id":"request-1"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps []string
			session := &testSession{ctx: t.Context(), steps: &steps}
			handler := &groupHandler{
				handle: func(context.Context, event.Event) error {
					t.Fatal("handled an invalid message")
					return nil
				},
			}

			err := handler.handleRecord(session, &sarama.ConsumerMessage{
				Key:   []byte(tc.key),
				Value: []byte(tc.value),
			})
			if err == nil {
				t.Fatal("expected invalid message error")
			}
			if len(steps) != 0 {
				t.Fatalf("invalid message advanced offset: %v", steps)
			}
		})
	}
}

type testSession struct {
	sarama.ConsumerGroupSession
	ctx    context.Context
	steps  *[]string
	marked *sarama.ConsumerMessage
}

func (s *testSession) Context() context.Context { return s.ctx }

func (s *testSession) MarkMessage(record *sarama.ConsumerMessage, _ string) {
	s.marked = record
	*s.steps = append(*s.steps, "mark")
}

func (s *testSession) Commit() {
	*s.steps = append(*s.steps, "commit")
}

type testClaim struct {
	sarama.ConsumerGroupClaim
	messages <-chan *sarama.ConsumerMessage
}

func (c *testClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }
