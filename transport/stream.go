// Package transport exchanges authenticated envelopes using a private stream
// per direction. Handlers return nil only after durable local acceptance.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/redis/go-redis/v9"
	"github.com/wyw-ai/loom-core/wire"
	"strings"
	"time"
)

const Group = "loom-v1"

type Stream struct {
	Client *redis.Client
	Route  wire.Route
	Secret []byte
}

func Client(url string) (*redis.Client, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, errors.New("invalid Redis URL")
	}
	return redis.NewClient(opt), nil
}
func (s Stream) validate() error {
	if s.Client == nil || len(s.Secret) == 0 || !s.Route.Valid() {
		return errors.New("missing authenticated stream binding")
	}
	return nil
}
func (s Stream) Send(ctx context.Context, e wire.Envelope) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.SendRaw(ctx, b)
}

// SendRaw preserves the original bytes on outbox replay.
func (s Stream) SendRaw(ctx context.Context, b []byte) error {
	if err := s.validate(); err != nil {
		return err
	}
	if _, err := wire.Decode(b, s.Route); err != nil {
		return err
	}
	return s.Client.XAdd(ctx, &redis.XAddArgs{Stream: s.Route.Key(), Values: map[string]any{"envelope": b, "mac": wire.Sign(s.Secret, b)}}).Err()
}

func (s Stream) Prepare(ctx context.Context) error {
	if err := s.validate(); err != nil {
		return err
	}
	err := s.Client.XGroupCreateMkStream(ctx, s.Route.Key(), Group, "0").Err()
	if err != nil && strings.HasPrefix(err.Error(), "BUSYGROUP ") {
		return nil
	}
	return err
}

type Delivery struct {
	ID       string
	Envelope wire.Envelope
	Raw      []byte
	Invalid  error
}

func (s Stream) consume(ctx context.Context, items []redis.XMessage, handler func(context.Context, Delivery) error) error {
	for _, msg := range items {
		b, _ := msg.Values["envelope"].(string)
		mac, _ := msg.Values["mac"].(string)
		d := Delivery{ID: msg.ID, Raw: []byte(b)}
		d.Envelope, d.Invalid = wire.Verify(s.Secret, d.Raw, mac, s.Route)
		if err := handler(ctx, d); err != nil {
			return err
		}
		if err := s.Client.XAck(ctx, s.Route.Key(), Group, msg.ID).Err(); err != nil {
			return err
		}
	}
	return nil
}

// Receive recovers abandoned work in bounded batches, interleaved with new
// work. Invalid input is delivered for quarantine, never for automatic reply.
func (s Stream) Receive(ctx context.Context, instance string, idle time.Duration, handler func(context.Context, Delivery) error) error {
	if instance == "" || idle <= 0 {
		return errors.New("consumer identity and lease required")
	}
	if err := s.Prepare(ctx); err != nil {
		return err
	}
	start := "0-0"
	for ctx.Err() == nil {
		items, next, err := s.Client.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: s.Route.Key(), Group: Group, Consumer: instance, MinIdle: idle, Start: start, Count: 16}).Result()
		if err != nil && err != redis.Nil {
			return err
		}
		if err = s.consume(ctx, items, handler); err != nil {
			return err
		}
		start = next
		if start == "" {
			start = "0-0"
		}
		rs, err := s.Client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: Group, Consumer: instance, Streams: []string{s.Route.Key(), ">"}, Count: 16, Block: 250 * time.Millisecond}).Result()
		if err != nil && err != redis.Nil {
			return err
		}
		for _, r := range rs {
			if err = s.consume(ctx, r.Messages, handler); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
