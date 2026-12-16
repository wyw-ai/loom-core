package storage

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/wyw-ai/loom-core/wire"
)

func TestReplayBindsWholeInvocation(t *testing.T) {
	s, cmd := store(t), command()
	accept := func(c wire.InvocationContext) error {
		var err error
		cmd.Payload, err = json.Marshal(map[string]any{"invocation": c})
		must(t, err)
		return s.Accept(t.Context(), cmd, packet(cmd), "principal")
	}
	c := wire.InvocationContext{
		Caller:     wire.ActorRef{Issuer: "office", Subject: "rule"},
		OnBehalfOf: &wire.ActorRef{Issuer: "one", Subject: "jev"},
		Initiator:  &wire.ActorRef{Issuer: "accounts", Subject: "user"},
	}
	must(t, accept(c))
	cmd.MessageID = "replay"
	must(t, accept(c))
	cmd.MessageID = "changed"
	other := wire.ActorRef{Issuer: "office", Subject: "other"}
	for _, changed := range []wire.InvocationContext{
		{Caller: other, OnBehalfOf: c.OnBehalfOf, Initiator: c.Initiator},
		{Caller: c.Caller, OnBehalfOf: &other, Initiator: c.Initiator},
		{Caller: c.Caller, OnBehalfOf: c.OnBehalfOf, Initiator: &other},
		{Caller: c.Caller, OnBehalfOf: c.OnBehalfOf},
		{Caller: c.Caller, Initiator: c.Initiator},
	} {
		if !errors.Is(accept(changed), ErrRequestChanged) {
			t.Fatal("changed invocation accepted")
		}
	}
}
