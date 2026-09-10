package leat

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// Cross-language interop corpus, vendored from mcp-dispatch's
// tests/interop/wire-fixtures/ at github.com/justinstimatze/mcp-dispatch
// v0.11.6 (commit 7a9accffd0b0dccb8f3e67ba0f81f6a9d57dda95). Re-sync from
// that repo when its WIRE_VERSION bumps; see testdata/interop/wire-fixtures/
// README.md for the source's own contract: struct-level equivalence, not
// byte-identical serialization —
// mcp-dispatch's Envelope.to_json() always writes all 11 header keys
// (nulls included), while leat's Go struct uses omitempty on the nullable
// fields. An omitted key and an explicit null are wire-equivalent by
// design (see the doc comment on Envelope in envelope.go), so this loader
// checks decoded field values, never raw bytes, against the other
// language's output.

const fixtureDir = "testdata/interop/wire-fixtures"

type fixtureManifest struct {
	WireVersion int      `json:"wire_version"`
	Cases       []string `json:"cases"`
}

type fixtureEnvelope struct {
	Type    string          `json:"type"`
	From    string          `json:"from"`
	To      *string         `json:"to"`
	Chan    *string         `json:"chan"`
	Key     *string         `json:"key"`
	ID      string          `json:"id"`
	Ts      string          `json:"ts"`
	Seq     int             `json:"seq"`
	TTL     *int            `json:"ttl"`
	Version int             `json:"version"`
	Sig     *string         `json:"sig"`
	Body    json.RawMessage `json:"body"`
}

type fixtureCase struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Envelope    fixtureEnvelope `json:"envelope"`
	JSONL       string          `json:"jsonl"`
}

func loadFixtureManifest(t *testing.T) fixtureManifest {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(fixtureDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var m fixtureManifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	return m
}

func loadFixtureCase(t *testing.T, file string) fixtureCase {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(fixtureDir, file))
	if err != nil {
		t.Fatalf("read fixture %s: %v", file, err)
	}
	var c fixtureCase
	if err := json.Unmarshal(data, &c); err != nil {
		t.Fatalf("parse fixture %s: %v", file, err)
	}
	return c
}

func strDeref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func intDeref(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

// bodyEquivalent compares two body payloads by decoded value: a wire-absent
// body, an explicit "body":null, and an omitted key can all be byte-distinct
// while meaning the same thing.
func bodyEquivalent(t *testing.T, a, b json.RawMessage) bool {
	t.Helper()
	var av, bv any
	if len(a) > 0 {
		if err := json.Unmarshal(a, &av); err != nil {
			t.Fatalf("unmarshal body %s: %v", a, err)
		}
	}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &bv); err != nil {
			t.Fatalf("unmarshal body %s: %v", b, err)
		}
	}
	return reflect.DeepEqual(av, bv)
}

// TestInteropFixturesRead parses mcp-dispatch's own known-good wire bytes and
// asserts leat's decoder produces the same field values.
func TestInteropFixturesRead(t *testing.T) {
	manifest := loadFixtureManifest(t)
	if manifest.WireVersion != WireVersion {
		t.Fatalf("fixture wire_version %d does not match leat.WireVersion %d", manifest.WireVersion, WireVersion)
	}
	for _, file := range manifest.Cases {
		t.Run(file, func(t *testing.T) {
			fc := loadFixtureCase(t, file)
			env, err := ParseLine([]byte(fc.JSONL))
			if err != nil {
				t.Fatalf("ParseLine: %v", err)
			}
			want := fc.Envelope
			switch {
			case env.Type != want.Type:
				t.Errorf("Type = %q, want %q", env.Type, want.Type)
			case env.From != want.From:
				t.Errorf("From = %q, want %q", env.From, want.From)
			case env.To != strDeref(want.To):
				t.Errorf("To = %q, want %q", env.To, strDeref(want.To))
			case env.Chan != strDeref(want.Chan):
				t.Errorf("Chan = %q, want %q", env.Chan, strDeref(want.Chan))
			case env.Key != strDeref(want.Key):
				t.Errorf("Key = %q, want %q", env.Key, strDeref(want.Key))
			case env.ID != want.ID:
				t.Errorf("ID = %q, want %q", env.ID, want.ID)
			case env.Ts != want.Ts:
				t.Errorf("Ts = %q, want %q", env.Ts, want.Ts)
			case env.Seq != want.Seq:
				t.Errorf("Seq = %d, want %d", env.Seq, want.Seq)
			case env.TTL != intDeref(want.TTL):
				t.Errorf("TTL = %d, want %d", env.TTL, intDeref(want.TTL))
			case env.Version != want.Version:
				t.Errorf("Version = %d, want %d", env.Version, want.Version)
			case env.Sig != strDeref(want.Sig):
				t.Errorf("Sig = %q, want %q", env.Sig, strDeref(want.Sig))
			}
			if !bodyEquivalent(t, env.Body, want.Body) {
				t.Errorf("Body = %s, want %s", env.Body, want.Body)
			}
		})
	}
}

// TestInteropFixturesWriteRoundTrip builds a leat Envelope from each fixture's
// canonical field values, serializes it, and re-parses leat's own output —
// the intra-language round trip the fixture corpus's own README asks each
// side to assert against itself, since a cross-language byte comparison
// would fail on omitempty vs. explicit-null cases by design (see
// lww-atom-seq-zero and ttl-zero-equals-never-expire-null-body).
func TestInteropFixturesWriteRoundTrip(t *testing.T) {
	manifest := loadFixtureManifest(t)
	for _, file := range manifest.Cases {
		t.Run(file, func(t *testing.T) {
			fc := loadFixtureCase(t, file)
			want := fc.Envelope
			body := want.Body
			if len(body) == 0 {
				body = json.RawMessage("null")
			}
			env := Envelope{
				Type:    want.Type,
				From:    want.From,
				To:      strDeref(want.To),
				Chan:    strDeref(want.Chan),
				Key:     strDeref(want.Key),
				ID:      want.ID,
				Ts:      want.Ts,
				Seq:     want.Seq,
				TTL:     intDeref(want.TTL),
				Version: want.Version,
				Sig:     strDeref(want.Sig),
				Body:    body,
			}
			line, err := env.MarshalLine()
			if err != nil {
				t.Fatalf("MarshalLine: %v", err)
			}
			back, err := ParseLine(line)
			if err != nil {
				t.Fatalf("ParseLine(own output): %v", err)
			}
			if back.Type != env.Type || back.From != env.From || back.To != env.To ||
				back.Chan != env.Chan || back.Key != env.Key || back.ID != env.ID ||
				back.Ts != env.Ts || back.Seq != env.Seq || back.TTL != env.TTL ||
				back.Version != env.Version || back.Sig != env.Sig {
				t.Errorf("round trip mismatch:\n got  %+v\n want %+v", back, env)
			}
			if !bodyEquivalent(t, back.Body, env.Body) {
				t.Errorf("round trip body mismatch:\n got  %s\n want %s", back.Body, env.Body)
			}
		})
	}
}
