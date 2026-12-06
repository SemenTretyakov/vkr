package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"

	"event-delivery-lab/internal/event"
)

type Publisher struct {
	client sarama.SyncProducerContext
}

func NewPublisher(broker string) (*Publisher, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 0
	// Preserve the existing key-to-partition mapping.
	config.Producer.Partitioner = sarama.NewMurmur2Partitioner

	client, err := sarama.NewSyncProducer([]string{broker}, config)
	if err != nil {
		return nil, err
	}

	return &Publisher{client: client.(sarama.SyncProducerContext)}, nil
}

func (p *Publisher) Publish(ctx context.Context, e event.Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}

	_, _, err = p.client.SendMessageContext(ctx, &sarama.ProducerMessage{
		Topic: event.Topic,
		Key:   sarama.StringEncoder(e.RequestID),
		Value: sarama.ByteEncoder(body),
	})
	return err
}

func (p *Publisher) Close() {
	if err := p.client.Close(); err != nil {
		slog.Error("close Kafka publisher", "error", err)
	}
}
