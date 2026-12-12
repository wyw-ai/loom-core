package wire

import (
	"strings"
	"testing"
)

func TestSignedEnvelope(t *testing.T) {
	const raw = `{"v":1,"kind":"command","type":"read","realm":"local","from":"a","to":"b","message_id":"m1","schema_version":1,"created_at":"2026-12-11T01:02:03Z","payload":{"exact":9007199254740991},"request_id":"r","deadline":"2026-12-11T01:04:03Z"}`
	route := Route{"local", "a", "b"}
	key := []byte("ephemeral-test-key")
	mac := Sign(key, []byte(raw))
	e, err := Verify(key, []byte(raw), mac, route)
	if err != nil || e.RequestID != "r" {
		t.Fatalf("valid request: %v", err)
	}
	if _, err = Verify(key, []byte(raw), mac, route.Reverse()); err == nil {
		t.Fatal("untrusted destination accepted")
	}
	if _, err = Verify(key, []byte(raw+" "), mac, route); err == nil {
		t.Fatal("tamper accepted")
	}
	for _, invalid := range []string{
		raw + "{}", strings.Replace(raw, `"v":1`, `"v":1,"V":1`, 1),
		strings.Replace(raw, `"exact"`, `"exact":4,"exact"`, 1),
		strings.Replace(raw, `"exact"`, `"ex\u0061ct":4,"exact"`, 1),
		strings.Replace(raw, `"schema_version":1`, `"schema_version":9007199254740992`, 1),
		strings.Replace(raw, `"payload"`, `"status":null,"payload"`, 1),
		strings.Replace(raw, `"payload"`, `"status":"succeeded","payload"`, 1),
		strings.Replace(raw, `"payload"`, `"cause_ref":{"kind":"event","id":"x","producer":"a","Realm":"local"},"payload"`, 1),
		strings.Replace(raw, `"payload"`, `"routing_key":"   ","payload"`, 1),
		strings.Replace(raw, `"request_id"`, `"unknown":1,"request_id"`, 1),
		strings.Replace(raw, "Z", "+00:00", 1),
	} {
		if _, err := Decode([]byte(invalid), route); err == nil {
			t.Fatalf("invalid envelope accepted: %s", invalid)
		}
	}
}
