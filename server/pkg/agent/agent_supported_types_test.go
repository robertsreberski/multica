package agent

import (
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestSupportedTypesLockstepWithNew guards the iron-rule whitelist: every type
// in SupportedTypes must be constructable by New, and New must reject anything
// not in SupportedTypes. This is the single source of truth the custom runtime
// profile protocol_family validation (handler) and the runtime_profile
// protocol_family CHECK (migration 120 plus later tightening migrations) are aligned to. If a backend is added
// to New, it must be added here too — and to the migration CHECK.
func TestSupportedTypesLockstepWithNew(t *testing.T) {
	cfg := Config{Logger: slog.Default()}

	for _, typ := range SupportedTypes {
		if !IsSupportedType(typ) {
			t.Errorf("IsSupportedType(%q) = false, but it is in SupportedTypes", typ)
		}
		if _, err := New(typ, cfg); err != nil {
			t.Errorf("New(%q) returned error for a SupportedTypes entry: %v", typ, err)
		}
	}

	// A type outside the whitelist must be rejected by both.
	const bogus = "definitely-not-a-real-backend"
	if IsSupportedType(bogus) {
		t.Errorf("IsSupportedType(%q) = true, want false", bogus)
	}
	if _, err := New(bogus, cfg); err == nil {
		t.Errorf("New(%q) succeeded, want error for an unsupported type", bogus)
	}
}

// TestSupportedTypesMatchesMigrationWhitelist pins the exact set so a drift
// from the runtime_profile.protocol_family CHECK fails loudly.
func TestSupportedTypesMatchesMigrationWhitelist(t *testing.T) {
	want := map[string]bool{
		"acp":    true,
		"claude": true, "codebuddy": true, "codex": true, "copilot": true,
		"opencode": true, "deveco": true, "openclaw": true, "hermes": true,
		"pi": true, "cursor": true, "kimi": true, "kiro": true, "antigravity": true,
		"qoder": true, "qoderclicn": true, "traecli": true, "grok": true, "qwen": true,
	}
	if len(SupportedTypes) != len(want) {
		t.Fatalf("SupportedTypes has %d entries, migration whitelist has %d; keep them in lockstep", len(SupportedTypes), len(want))
	}
	for _, typ := range SupportedTypes {
		if !want[typ] {
			t.Errorf("SupportedTypes contains %q which is not in the migration 120 protocol_family CHECK", typ)
		}
	}
}

// TestLatestRuntimeProfileConstraintIncludesACP catches an upstream migration
// that rewrites the protocol-family CHECK after the fork extension and
// accidentally drops generic ACP. Keeping this as a scan rather than pinning a
// single filename makes future migration conflict resolution fail loudly.
func TestLatestRuntimeProfileConstraintIncludesACP(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.up.sql"))
	if err != nil {
		t.Fatalf("glob migrations: %v", err)
	}
	var constraints []string
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if strings.Contains(string(raw), "runtime_profile_protocol_family_check") {
			constraints = append(constraints, path)
		}
	}
	if len(constraints) == 0 {
		t.Fatal("no runtime_profile protocol-family constraint migration found")
	}
	sort.Strings(constraints)
	latest := constraints[len(constraints)-1]
	raw, err := os.ReadFile(latest)
	if err != nil {
		t.Fatalf("read latest constraint migration %s: %v", latest, err)
	}
	if !strings.Contains(string(raw), "'acp'") {
		t.Fatalf("latest runtime_profile constraint migration %s omits generic ACP", latest)
	}
}
