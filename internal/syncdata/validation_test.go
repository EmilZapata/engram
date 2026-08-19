package syncdata

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateJSONRejectsOnlySemanticNUL(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr bool
	}{
		{name: "nul", payload: `{"content":"bad\u0000value"}`, wantErr: true},
		{name: "other control character", payload: `{"content":"line\nfeed"}`},
		{name: "literal escape text", payload: `{"content":"literal \\u0000 text"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateJSON([]byte(tt.payload))
			if tt.wantErr && !errors.Is(err, ErrNUL) {
				t.Fatalf("expected ErrNUL, got %v", err)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("expected valid payload, got %v", err)
			}
		})
	}
}

func TestReplaceNULInMutationPayloadPreservesDoubleEncoding(t *testing.T) {
	repaired, count, err := ReplaceNULInMutationPayload([]byte(`"{\"content\":\"bad\\u0000value\"}"`))
	if err != nil {
		t.Fatalf("ReplaceNULInMutationPayload: %v", err)
	}
	if count != 1 || !strings.ContainsRune(string(repaired), '\uFFFD') {
		t.Fatalf("unexpected repair count=%d payload=%s", count, repaired)
	}
	if err := ValidateMutationPayload(repaired); err != nil {
		t.Fatalf("repaired payload remains invalid: %v", err)
	}
}

func TestNULFieldsInMutationPayloadDistinguishesContentFromIdentifiers(t *testing.T) {
	fields, err := NULFieldsInMutationPayload([]byte(`{"sync_id":"bad\u0000id","content":"bad\u0000content","scope":"project"}`))
	if err != nil {
		t.Fatalf("NULFieldsInMutationPayload: %v", err)
	}
	if strings.Join(fields, ",") != "content,sync_id" {
		t.Fatalf("fields=%v", fields)
	}
}

func TestNULFieldsInMutationPayloadReportsJSONKeysAsStructural(t *testing.T) {
	fields, err := NULFieldsInMutationPayload([]byte(`{"content":{"bad\u0000key":"value"}}`))
	if err != nil {
		t.Fatalf("NULFieldsInMutationPayload: %v", err)
	}
	if strings.Join(fields, ",") != "content.<key>" {
		t.Fatalf("fields=%v", fields)
	}
}
