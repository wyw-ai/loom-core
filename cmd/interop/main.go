// Command interop is a protocol test peer, never part of a host service.
// It echoes a complete command payload, or a named member if explicitly set.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/wyw-ai/loom-core/transport"
	"github.com/wyw-ai/loom-core/wire"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	c, err := transport.Client(os.Getenv("LOOM_REDIS_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	route := wire.Route{Realm: os.Getenv("LOOM_REALM"), From: os.Getenv("LOOM_PEER"), To: os.Getenv("LOOM_ENDPOINT")}
	in := transport.Stream{Client: c, Secret: []byte(os.Getenv("LOOM_CORE_KEY")), Route: route}
	out := transport.Stream{Client: c, Secret: in.Secret, Route: route.Reverse()}
	if err := in.Prepare(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("ready", route.Key())
	err = in.Receive(ctx, fmt.Sprintf("interop-%d", os.Getpid()), time.Second, func(ctx context.Context, d transport.Delivery) error {
		if d.Invalid != nil {
			log.Printf("discard %s: %v", d.ID, d.Invalid)
			return nil
		}
		e := d.Envelope
		// Only the bidirectional conformance fixture initiates commands.
		if os.Getenv("LOOM_INTEROP_REVERSE") == "1" {
			now := time.Now().UTC()
			reverse := wire.Envelope{V: 1, Realm: e.Realm, From: e.To, To: e.From, Type: e.Type, SchemaVersion: 1, CreatedAt: now, Payload: e.Payload, MessageID: "reverse-" + e.MessageID}
			switch e.Kind {
			case "event":
				deadline := now.Add(time.Minute)
				reverse.Kind, reverse.RequestID, reverse.Deadline = "command", e.Event.ID, &deadline
				reverse.Cause = &wire.Ref{Realm: e.Realm, Producer: e.From, ID: e.Event.ID, Kind: "event"}
				return out.Send(ctx, reverse)
			case "receipt":
				reverse.Kind = "event"
				reverse.Event = &wire.Ref{Realm: e.Realm, Producer: e.To, ID: e.RequestID}
				reverse.Subscriptions = []wire.Subscription{{ID: "result", Revision: "v1", Position: "9"}}
				return out.Send(ctx, reverse)
			}
		}
		if e.Kind != "command" {
			fmt.Println("received", e.Kind, e.MessageID)
			return nil
		}
		reply := wire.Envelope{V: 1, Realm: e.Realm, From: e.To, To: e.From, Kind: "receipt", Type: e.Type, SchemaVersion: e.SchemaVersion, MessageID: "reply-" + e.MessageID, CreatedAt: time.Now().UTC(), Payload: e.Payload, RequestID: e.RequestID, Seq: 1, Status: "succeeded"}
		if name := os.Getenv("LOOM_ECHO_FIELD"); name != "" {
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(e.Payload, &fields); err != nil {
				return err
			}
			reply.Payload, _ = json.Marshal(map[string]any{"call_id": "interop-" + e.RequestID, "result": fields[name]})
		}
		if time.Now().After(*e.Deadline) {
			reply.Status = "rejected"
			reply.Payload = json.RawMessage("{}")
		}
		return out.Send(ctx, reply)
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
