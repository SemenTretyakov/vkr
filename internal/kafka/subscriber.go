package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"

	"event-delivery-lab/internal/event"
)

type Subscriber struct {
	group sarama.ConsumerGroup
}

func NewSubscriber(broker, group string) (*Subscriber, error) {
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Offsets.AutoCommit.Enable = false

	client, err := sarama.NewConsumerGroup([]string{broker}, group, config)
	if err != nil {
		return nil, err
	}

	return &Subscriber{group: client}, nil
}

func (s *Subscriber) Run(
	ctx context.Context,
	handle func(context.Context, event.Event) error,
) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	handler := &groupHandler{handle: handle}
	done := make(chan error, 1)

	go func() {
		for runCtx.Err() == nil {
			if err := s.group.Consume(runCtx, []string{event.Topic}, handler); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	slog.Info("consumer started", "topic", event.Topic)

	var err error

	select {
	case err = <-done:
	case err = <-s.group.Errors():
		cancel()
		<-done
	case <-ctx.Done():
		cancel()
		<-done
	}

	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("consume Kafka: %w", err)
	}

	return nil
}

func (s *Subscriber) Close() {
	if err := s.group.Close(); err != nil {
		slog.Error("close Kafka subscriber", "error", err)
	}
}

type groupHandler struct {
	handle func(context.Context, event.Event) error
}

func (h *groupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *groupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *groupHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for {
		select {
		case <-session.Context().Done():
			return nil
		case record, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if err := h.handleRecord(session, record); err != nil {
				return fmt.Errorf("partition %d offset %d: %w", record.Partition, record.Offset, err)
			}
		}
	}
}

func (h *groupHandler) handleRecord(
	session sarama.ConsumerGroupSession,
	record *sarama.ConsumerMessage,
) error {
	var e event.Event
	if err := json.Unmarshal(record.Value, &e); err != nil {
		return fmt.Errorf("decode event: %w", err)
	}
	if string(record.Key) != e.RequestID {
		return errors.New("Kafka key does not match request_id")
	}

	ctx, cancel := context.WithTimeout(session.Context(), 8*time.Second)
	defer cancel()
	if err := h.handle(ctx, e); err != nil {
		return err
	}

	// The handler has persisted its result. Only now may this offset advance.
	session.MarkMessage(record, "")
	session.Commit()
	return nil
}
