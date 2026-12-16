package wire

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

func identityCases(t *testing.T, group string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile("../tests/fixtures/invocation." + group + ".jsonl")
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
}

func signedCommand(payload string) (Envelope, error) {
	raw := []byte(`{"v":1,"kind":"command","type":"publish","schema_version":1,"realm":"office","from":"relay","to":"publisher","message_id":"m","request_id":"r","created_at":"2026-12-13T01:00:00Z","deadline":"2026-12-13T01:00:30Z","payload":` + payload + `}`)
	key := []byte("unit-test")
	return Verify(key, raw, Sign(key, raw), Route{"office", "relay", "publisher"})
}

func TestInvocationWire(t *testing.T) {
	var valid []InvocationContext
	for _, data := range identityCases(t, "valid") {
		cmd, err := signedCommand(`{"invocation":` + string(data) + `, "arguments":{"caller":"other"}}`)
		if err != nil {
			t.Fatalf("valid %s: %v", data, err)
		}
		ctx, err := cmd.RequireInvocation()
		if err != nil {
			t.Fatal(err)
		}
		round, err := json.Marshal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var expected, got any
		if json.Unmarshal(data, &expected) != nil || json.Unmarshal(round, &got) != nil || !reflect.DeepEqual(expected, got) {
			t.Fatalf("round trip %s => %s", data, round)
		}
		valid = append(valid, ctx)
	}
	if !reflect.DeepEqual(valid[1], valid[2]) || valid[3].Caller == valid[4].Caller {
		t.Fatal("identity comparison")
	}
	for _, data := range identityCases(t, "invalid") {
		if json.Unmarshal(data, &InvocationContext{}) == nil {
			t.Errorf("accepted %s", data)
		}
		if _, err := signedCommand(`{"invocation":` + string(data) + `}`); err == nil {
			t.Errorf("accepted signed %s", data)
		}
	}
	for _, id := range []string{"", " x", string([]byte{0xff})} {
		if _, err := json.Marshal(InvocationContext{Caller: ActorRef{"office", id}}); err == nil {
			t.Errorf("serialized %q", id)
		}
	}
	if _, err := signedCommand(`{"invoc\u0061tion":null}`); err == nil {
		t.Fatal("accepted a null invocation under an escaped key")
	}
	if err := json.Unmarshal([]byte(`{"issuer":"one","subject":"x","subject":"jev"}`), &ActorRef{}); err == nil {
		t.Fatal("duplicate standalone actor field")
	}
}

func TestInvocationBinding(t *testing.T) {
	caller := ActorRef{"automation.office", "rule-17"}
	subject := ActorRef{"one.canfuu", "jev"}
	for _, data := range identityCases(t, "valid")[:2] {
		var ctx InvocationContext
		if err := json.Unmarshal(data, &ctx); err != nil {
			t.Fatal(err)
		}
		expected, target := caller, (*ActorRef)(nil)
		if ctx.OnBehalfOf != nil {
			expected, target = subject, &subject
		}
		if actor, err := ctx.BoundActor(caller, target); err != nil || actor != expected {
			t.Fatalf("binding %v %v", actor, err)
		}
		if _, err := ctx.BoundActor(ActorRef{"automation.office", "Rule-17"}, target); err == nil {
			t.Fatal("changed caller")
		}
		other := ActorRef{"another.issuer", "jev"}
		for _, delegated := range []*ActorRef{nil, &subject, &other, ctx.Initiator} {
			if reflect.DeepEqual(delegated, target) {
				continue
			}
			if _, err := ctx.BoundActor(caller, delegated); err == nil {
				t.Fatal("delegation mismatch")
			}
		}
	}
	cmd, err := signedCommand(`{"arguments":{"invocation":{"caller":{"issuer":"one","subject":"jev"}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if ctx, err := cmd.Invocation(); ctx != nil || err != nil {
		t.Fatal("system command")
	}
	if _, err := cmd.RequireInvocation(); err == nil {
		t.Fatal("identity taken from arguments")
	}
	cmd.Payload = json.RawMessage(`{"invocation":null,"invocation":{"caller":{"issuer":"one","subject":"jev"}}}`)
	if _, err := cmd.Invocation(); err == nil {
		t.Fatal("duplicate local invocation")
	}
	cmd.Kind = "receipt"
	cmd.Payload = json.RawMessage(`{"invocation":{"caller":{"issuer":"one","subject":"jev"}}}`)
	if _, err := cmd.RequireInvocation(); err == nil {
		t.Fatal("receipt delegated an operation")
	}
}
