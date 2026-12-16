package wire

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ActorRef is an exact, case-sensitive pair assigned by the issuer.
type ActorRef struct {
	Issuer  string `json:"issuer"`
	Subject string `json:"subject"`
}

func (a ActorRef) Validate() error {
	for _, id := range []string{a.Issuer, a.Subject} {
		if id == "" || !utf8.ValidString(id) || strings.ContainsFunc(id, func(r rune) bool {
			return unicode.IsSpace(r) || r == '\ufeff'
		}) {
			return errors.New("invalid actor identifier")
		}
	}
	return nil
}

func (a ActorRef) MarshalJSON() ([]byte, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	type actor ActorRef
	return json.Marshal(actor(a))
}

func (a *ActorRef) UnmarshalJSON(data []byte) error {
	type actor ActorRef
	var value actor
	if err := decodeIdentity(data, &value, "issuer", "subject"); err != nil {
		return err
	}
	if err := ActorRef(value).Validate(); err != nil {
		return err
	}
	*a = ActorRef(value)
	return nil
}

type InvocationContext struct {
	Caller     ActorRef  `json:"caller"`
	OnBehalfOf *ActorRef `json:"on_behalf_of,omitempty"`
	Initiator  *ActorRef `json:"initiator,omitempty"`
}

func (c InvocationContext) Validate() error {
	for _, actor := range []*ActorRef{&c.Caller, c.OnBehalfOf, c.Initiator} {
		if actor != nil {
			if err := actor.Validate(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *InvocationContext) UnmarshalJSON(data []byte) error {
	type context InvocationContext
	var value context
	if err := decodeIdentity(data, &value, "caller", "on_behalf_of", "initiator"); err != nil {
		return err
	}
	if err := InvocationContext(value).Validate(); err != nil {
		return err
	}
	*c = InvocationContext(value)
	return nil
}

// BoundActor checks independent host evidence for this operation. A direct
// binding accepts no delegation. The initiator is for attribution only.
func (c InvocationContext) BoundActor(authenticated ActorRef, delegated *ActorRef) (ActorRef, error) {
	if err := c.Validate(); err != nil {
		return ActorRef{}, err
	}
	if c.Caller != authenticated || (c.OnBehalfOf == nil) != (delegated == nil) ||
		(delegated != nil && *c.OnBehalfOf != *delegated) {
		return ActorRef{}, errors.New("invocation binding mismatch")
	}
	if delegated != nil {
		return *delegated, nil
	}
	return authenticated, nil
}

// Invocation reads only payload.invocation on a command.
func (e Envelope) Invocation() (*InvocationContext, error) {
	if e.Kind != "command" {
		return nil, errors.New("expected command")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(e.Payload, &fields); err != nil || fields == nil {
		return nil, errors.New("invalid command payload")
	}
	raw, ok := fields["invocation"]
	if !ok {
		return nil, nil
	}
	// Locally built envelopes can reach this method without Decode.
	if err := unique(json.NewDecoder(bytes.NewReader(e.Payload)), 0); err != nil {
		return nil, err
	}
	var c InvocationContext
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// RequireInvocation is for actions that cannot use service credentials alone.
func (e Envelope) RequireInvocation() (InvocationContext, error) {
	c, err := e.Invocation()
	if err != nil {
		return InvocationContext{}, err
	}
	if c == nil {
		return InvocationContext{}, errors.New("missing invocation")
	}
	return *c, nil
}

func decodeIdentity(data []byte, dest any, allowed ...string) error {
	if err := exactNames(data, allowed...); err != nil {
		return err
	}
	if err := unique(json.NewDecoder(bytes.NewReader(data)), 0); err != nil {
		return err
	}
	if !utf8.Valid(data) || !pairedSurrogates(data) {
		return errors.New("invalid identity encoding")
	}
	return json.Unmarshal(data, dest)
}

// encoding/json silently replaces lone UTF-16 surrogates with U+FFFD.
// Reject them in syntactically valid JSON before comparing identities.
func pairedSurrogates(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		code, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		if code < 0xd800 || code > 0xdfff {
			continue
		}
		if code >= 0xdc00 || i+6 >= len(raw) || string(raw[i+1:i+3]) != "\\u" {
			return false
		}
		low, _ := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
		if low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}
