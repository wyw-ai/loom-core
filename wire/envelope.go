// Package wire implements the cross-deployment v1 message contract. The
// caller supplies the authenticated peer, never a destination from payload.
package wire

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const MaxSize = 2 << 20
const MaxInt = 9007199254740991

var routePart = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,95}$")

func RoutePart(s string) bool { return routePart.MatchString(s) }

type Route struct{ Realm, From, To string }

func (r Route) Valid() bool {
	return RoutePart(r.Realm) && RoutePart(r.From) && RoutePart(r.To) && r.From != r.To
}
func (r Route) Key() string    { return "loom:" + r.Realm + ":" + r.From + ":" + r.To + ":v1" }
func (r Route) Reverse() Route { return Route{r.Realm, r.To, r.From} }

type Ref struct {
	Realm    string `json:"realm"`
	Producer string `json:"producer"`
	ID       string `json:"id"`
	Kind     string `json:"kind,omitempty"`
}

func (r Ref) valid() bool { return RoutePart(r.Realm) && RoutePart(r.Producer) && nonempty(r.ID) }

type Subscription struct {
	ID       string `json:"id"`
	Revision string `json:"revision"`
	Position string `json:"position,omitempty"`
}
type Envelope struct {
	V             int                        `json:"v"`
	Realm         string                     `json:"realm"`
	From          string                     `json:"from"`
	To            string                     `json:"to"`
	Kind          string                     `json:"kind"`
	Type          string                     `json:"type"`
	SchemaVersion int64                      `json:"schema_version"`
	MessageID     string                     `json:"message_id"`
	CreatedAt     time.Time                  `json:"created_at"`
	Payload       json.RawMessage            `json:"payload"`
	Extensions    map[string]json.RawMessage `json:"extensions,omitempty"`
	Cause         *Ref                       `json:"cause_ref,omitempty"`
	Event         *Ref                       `json:"event_ref,omitempty"`
	Subscriptions []Subscription             `json:"subscriptions,omitempty"`
	RequestID     string                     `json:"request_id,omitempty"`
	Deadline      *time.Time                 `json:"deadline,omitempty"`
	RoutingKey    string                     `json:"routing_key,omitempty"`
	Seq           int64                      `json:"seq,omitempty"`
	Status        string                     `json:"status,omitempty"`
}

func (e Envelope) Route() Route { return Route{e.Realm, e.From, e.To} }
func nonempty(s string) bool    { return strings.TrimSpace(s) != "" }
func (e Envelope) Validate() error {
	bad := errors.New("invalid v1 envelope")
	if e.V != 1 || !e.Route().Valid() || !nonempty(e.Type) || !nonempty(e.MessageID) || e.SchemaVersion < 1 || e.SchemaVersion > MaxInt || e.CreatedAt.IsZero() || e.CreatedAt.Location() != time.UTC {
		return bad
	}
	payload := bytes.TrimSpace(e.Payload)
	if len(payload) == 0 || payload[0] != '{' || !json.Valid(payload) {
		return bad
	}
	if e.Cause != nil && (!e.Cause.valid() || (e.Cause.Kind != "event" && e.Cause.Kind != "message")) {
		return bad
	}
	if e.Kind != "event" && (e.Subscriptions != nil || e.Event != nil || !nonempty(e.RequestID)) {
		return bad
	}
	if e.Kind != "command" && (e.Deadline != nil || e.RoutingKey != "") {
		return bad
	}
	if e.Kind != "receipt" && (e.Seq != 0 || e.Status != "") {
		return bad
	}
	switch e.Kind {
	case "event":
		if e.Event == nil || !e.Event.valid() || e.Event.Kind != "" || e.RequestID != "" || len(e.Subscriptions) == 0 {
			return bad
		}
		seen := map[string]bool{}
		for _, s := range e.Subscriptions {
			if !nonempty(s.ID) || seen[s.ID] || !nonempty(s.Revision) || (s.Position != "" && !nonempty(s.Position)) {
				return bad
			}
			seen[s.ID] = true
		}
	case "command":
		if e.Deadline == nil || e.Deadline.IsZero() || e.Deadline.Location() != time.UTC || (e.RoutingKey != "" && !nonempty(e.RoutingKey)) {
			return bad
		}
		// Avoid copying large argument payloads with no invocation. A key
		// containing Unicode escapes must still go through exact decoding.
		if bytes.Contains(payload, []byte(`"invocation"`)) || bytes.Contains(payload, []byte(`\u`)) {
			if _, err := e.Invocation(); err != nil {
				return err
			}
		}
	case "receipt":
		if e.Seq < 1 || e.Seq > MaxInt {
			return bad
		}
		switch e.Status {
		case "accepted", "progress", "succeeded", "failed", "rejected", "cancelled", "unknown":
		default:
			return bad
		}
	default:
		return bad
	}
	return nil
}

// Reject ambiguous names before decoding. Cross-language parsers need not
// agree which occurrence of a duplicate should win, including in payloads.
func unique(d *json.Decoder, depth int) error {
	if depth > 128 {
		return errors.New("JSON nesting limit exceeded")
	}
	tok, err := d.Token()
	if err != nil {
		return err
	}
	switch tok {
	case json.Delim('{'):
		names := map[string]bool{}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok || names[name] {
				return errors.New("invalid or duplicate JSON key")
			}
			names[name] = true
			if err = unique(d, depth+1); err != nil {
				return err
			}
		}
	case json.Delim('['):
		for d.More() {
			if err = unique(d, depth+1); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err = d.Token()
	return err
}
func Decode(data []byte, expected Route) (Envelope, error) {
	var e Envelope
	if len(data) > MaxSize || !utf8.Valid(data) {
		return e, errors.New("invalid envelope encoding or size")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := unique(d, 0); err != nil {
		return e, err
	}
	if _, err := d.Token(); err != io.EOF {
		return e, errors.New("expected a single JSON object")
	}
	d = json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&e); err != nil {
		return e, err
	}
	if e.Route() != expected {
		return e, errors.New("untrusted route")
	}
	if err := e.Validate(); err != nil {
		return e, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return e, err
	}
	for key, v := range fields {
		valid := false
		switch key {
		case "v", "kind", "realm", "from", "to", "type", "schema_version", "message_id", "created_at", "payload", "extensions", "cause_ref":
			valid = true
		case "subscriptions", "event_ref":
			valid = e.Kind == "event"
		case "request_id":
			valid = e.Kind != "event"
		case "seq", "status":
			valid = e.Kind == "receipt"
		case "deadline", "routing_key":
			valid = e.Kind == "command"
		}
		if !valid || bytes.Equal(v, []byte("null")) || bytes.Equal(v, []byte(`""`)) {
			return e, fmt.Errorf("invalid field %q", key)
		}
	}
	// encoding/json also accepts case-insensitive field names, null in
	// optional values, and offsets for UTC. The wire contract does not.
	for _, name := range []string{"created_at", "deadline"} {
		if value, ok := fields[name]; ok {
			if !bytes.HasSuffix(value, []byte(`Z"`)) {
				return e, errors.New("timestamps require UTC Z")
			}
		}
	}
	for _, name := range []string{"cause_ref", "event_ref"} {
		if value, ok := fields[name]; ok {
			allowed := []string{"realm", "producer", "id"}
			if name == "cause_ref" {
				allowed = append(allowed, "kind")
			}
			if err := exactNames(value, allowed...); err != nil {
				return e, err
			}
		}
	}
	if value, ok := fields["subscriptions"]; ok {
		var rows []json.RawMessage
		if err := json.Unmarshal(value, &rows); err != nil {
			return e, err
		}
		for _, row := range rows {
			if err := exactNames(row, "id", "revision", "position"); err != nil {
				return e, err
			}
		}
	}
	return e, nil
}

func exactNames(body []byte, allowed ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return err
	}
	for name, value := range fields {
		if !slices.Contains(allowed, name) || bytes.Equal(value, []byte("null")) || bytes.Equal(value, []byte(`""`)) {
			return fmt.Errorf("invalid nested field %q", name)
		}
	}
	return nil
}
func Sign(secret, data []byte) string {
	h := hmac.New(sha256.New, secret)
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}
func Verify(secret, data []byte, mac string, route Route) (Envelope, error) {
	if len(secret) == 0 || len(data) > MaxSize || !hmac.Equal([]byte(Sign(secret, data)), []byte(mac)) {
		return Envelope{}, errors.New("invalid envelope authentication")
	}
	return Decode(data, route)
}
