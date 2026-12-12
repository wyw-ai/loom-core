package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/wyw-ai/loom-core/wire"
)

// Redelivery must preserve signed bytes. Receipt, quarantine and acknowledgement
// are deliberately separate so an unavailable local database cannot lose work.
func TestStreamRecovery(t *testing.T) {
	endpoint := os.Getenv("LOOM_TEST_REDIS_URL")
	if endpoint == "" {
		t.Skip("set LOOM_TEST_REDIS_URL to a private test Redis")
	}
	client, err := Client(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	secret := make([]byte, 32)
	if _, err = rand.Read(secret); err != nil {
		t.Fatal(err)
	}
	route := wire.Route{Realm: "stream-test-" + hex.EncodeToString(secret[:8]), From: "a", To: "b"}
	stream := Stream{Client: client, Route: route, Secret: secret}
	defer client.Del(context.Background(), route.Key())
	deadline := time.Now().UTC().Add(time.Minute)
	e := wire.Envelope{V: 1, Realm: route.Realm, From: route.From, To: route.To, Kind: "command", Type: "test.read", SchemaVersion: 1, MessageID: "msg-a", RequestID: "req-a", CreatedAt: time.Now().UTC(), Deadline: &deadline, Payload: json.RawMessage(`{"n":1}`)}
	raw, err := json.MarshalIndent(e, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	if err = stream.SendRaw(ctx, raw); err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("storage unavailable")
	var first Delivery
	const idle = 40 * time.Millisecond
	err = stream.Receive(ctx, "b-1", idle, func(_ context.Context, d Delivery) error {
		first = d
		return unavailable
	})
	if !errors.Is(err, unavailable) || first.Invalid != nil || first.ID == "" || !bytes.Equal(raw, first.Raw) {
		t.Fatal("unconfirmed acceptance", err, first.Invalid)
	}
	pending := func(n int64) {
		t.Helper()
		p, err := client.XPending(ctx, route.Key(), Group).Result()
		if err != nil || p.Count != n {
			t.Fatalf("pending %+v, %v; expected %d", p, err, n)
		}
	}
	pending(1)
	time.Sleep(2 * idle)
	// This must be presented to quarantine, never treated as a trusted request.
	if err = client.XAdd(ctx, &redis.XAddArgs{Stream: route.Key(), Values: map[string]any{"envelope": raw, "mac": "invalid"}}).Err(); err != nil {
		t.Fatal(err)
	}
	recovered := 0
	err = stream.Receive(ctx, "b-2", idle, func(_ context.Context, d Delivery) error {
		if d.Invalid != nil {
			return unavailable
		}
		if d.ID != first.ID || !bytes.Equal(raw, d.Raw) {
			t.Fatal("pending delivery changed")
		}
		recovered++
		return nil
	})
	if !errors.Is(err, unavailable) || recovered != 1 {
		t.Fatal("recovery or quarantine failed", err, recovered)
	}
	pending(1)
	time.Sleep(2 * idle)
	e.MessageID = "msg-b"
	if err = stream.Send(ctx, e); err != nil {
		t.Fatal(err)
	}
	quarantined := 0
	err = stream.Receive(ctx, "b-3", idle, func(_ context.Context, d Delivery) error {
		if d.Invalid != nil {
			quarantined++
			return nil
		}
		if d.Envelope.MessageID != "msg-b" {
			t.Fatal("accepted work redelivered")
		}
		return unavailable
	})
	if !errors.Is(err, unavailable) || quarantined != 1 {
		t.Fatal("quarantine retry failed", err, quarantined)
	}
	pending(1)
}
