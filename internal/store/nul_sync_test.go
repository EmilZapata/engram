package store

import (
	"database/sql"
	"strings"
	"testing"
)

func TestAuthoritativeWritesRejectNULWithoutMutation(t *testing.T) {
	s := newTestStore(t)
	if err := s.CreateSession("nul-session", "nul-project", "/tmp/nul-project"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := s.EnrollProject("nul-project"); err != nil {
		t.Fatalf("EnrollProject: %v", err)
	}

	tests := []struct {
		name string
		call func() error
	}{
		{
			name: "add observation title",
			call: func() error {
				_, err := s.AddObservation(AddObservationParams{SessionID: "nul-session", Type: "note", Title: "bad\x00title", Content: "content", Project: "nul-project", Scope: "project"})
				return err
			},
		},
		{
			name: "add observation content",
			call: func() error {
				_, err := s.AddObservation(AddObservationParams{SessionID: "nul-session", Type: "note", Title: "title", Content: "bad\x00content", Project: "nul-project", Scope: "project"})
				return err
			},
		},
		{
			name: "add prompt",
			call: func() error {
				_, err := s.AddPrompt(AddPromptParams{SessionID: "nul-session", Content: "bad\x00prompt", Project: "nul-project"})
				return err
			},
		},
		{
			name: "add prompt if missing",
			call: func() error {
				_, _, err := s.AddPromptIfMissing(AddPromptParams{SessionID: "nul-session", Content: "bad\x00prompt", Project: "nul-project"})
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			beforeObservations := scalarInt(t, s, `SELECT count(*) FROM observations`)
			beforePrompts := scalarInt(t, s, `SELECT count(*) FROM user_prompts`)
			beforeMutations := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`)
			err := tt.call()
			if err == nil || !strings.Contains(err.Error(), "U+0000") {
				t.Fatalf("expected U+0000 validation error, got %v", err)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM observations`); got != beforeObservations {
				t.Fatalf("observations changed: before=%d after=%d", beforeObservations, got)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM user_prompts`); got != beforePrompts {
				t.Fatalf("prompts changed: before=%d after=%d", beforePrompts, got)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`); got != beforeMutations {
				t.Fatalf("mutations changed: before=%d after=%d", beforeMutations, got)
			}
		})
	}
}

func TestUpdateObservationRejectsNULWithoutChangingSourceOrMutationJournal(t *testing.T) {
	s := newTestStore(t)
	if err := s.CreateSession("nul-update-session", "nul-project", "/tmp/nul-project"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := s.EnrollProject("nul-project"); err != nil {
		t.Fatalf("EnrollProject: %v", err)
	}
	id, err := s.AddObservation(AddObservationParams{SessionID: "nul-update-session", Type: "note", Title: "safe", Content: "safe", Project: "nul-project", Scope: "project"})
	if err != nil {
		t.Fatalf("AddObservation: %v", err)
	}
	beforeMutations := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`)
	bad := "unsafe\x00content"
	if _, err := s.UpdateObservation(id, UpdateObservationParams{Content: &bad}); err == nil || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("expected U+0000 validation error, got %v", err)
	}
	obs, err := s.GetObservation(id)
	if err != nil {
		t.Fatalf("GetObservation: %v", err)
	}
	if obs.Content != "safe" || obs.RevisionCount != 1 {
		t.Fatalf("observation changed after rejected update: %+v", obs)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`); got != beforeMutations {
		t.Fatalf("mutations changed: before=%d after=%d", beforeMutations, got)
	}
}

func TestSessionWritesRejectNULBeforePersistence(t *testing.T) {
	s := newTestStore(t)
	if err := s.CreateSession("bad-session", "nul-project", "/tmp/bad\x00directory"); err == nil || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("expected CreateSession U+0000 error, got %v", err)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM sessions WHERE id = ?`, "bad-session"); got != 0 {
		t.Fatalf("rejected session persisted: %d", got)
	}
	if err := s.CreateSession("safe-session", "nul-project", "/tmp/safe"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	beforeMutations := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`)
	if err := s.EndSession("safe-session", "bad\x00summary"); err == nil || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("expected EndSession U+0000 error, got %v", err)
	}
	var endedAt *string
	if err := s.db.QueryRow(`SELECT ended_at FROM sessions WHERE id = ?`, "safe-session").Scan(&endedAt); err != nil {
		t.Fatalf("load session: %v", err)
	}
	if endedAt != nil {
		t.Fatalf("rejected session end persisted: %v", endedAt)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`); got != beforeMutations {
		t.Fatalf("rejected session end enqueued mutation: before=%d after=%d", beforeMutations, got)
	}
}

func TestPreEnrollmentRelationWritesRejectNUL(t *testing.T) {
	s := newTestStore(t)
	if err := s.CreateSession("relation-session", "relation-project", "/tmp/relation"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sourceID, err := s.AddObservation(AddObservationParams{SessionID: "relation-session", Type: "note", Title: "source", Content: "source", Project: "relation-project", Scope: "project"})
	if err != nil {
		t.Fatalf("AddObservation source: %v", err)
	}
	targetID, err := s.AddObservation(AddObservationParams{SessionID: "relation-session", Type: "note", Title: "target", Content: "target", Project: "relation-project", Scope: "project"})
	if err != nil {
		t.Fatalf("AddObservation target: %v", err)
	}
	var sourceSyncID, targetSyncID string
	if err := s.db.QueryRow(`SELECT sync_id FROM observations WHERE id = ?`, sourceID).Scan(&sourceSyncID); err != nil {
		t.Fatalf("source sync id: %v", err)
	}
	if err := s.db.QueryRow(`SELECT sync_id FROM observations WHERE id = ?`, targetID).Scan(&targetSyncID); err != nil {
		t.Fatalf("target sync id: %v", err)
	}
	if _, err := s.SaveRelation(SaveRelationParams{SyncID: "bad\x00relation", SourceID: sourceSyncID, TargetID: targetSyncID}); err == nil || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("expected SaveRelation U+0000 error, got %v", err)
	}
	relation, err := s.SaveRelation(SaveRelationParams{SyncID: "rel-pre-enrollment", SourceID: sourceSyncID, TargetID: targetSyncID})
	if err != nil {
		t.Fatalf("SaveRelation: %v", err)
	}
	reason := "bad\x00reason"
	if _, err := s.JudgeRelation(JudgeRelationParams{JudgmentID: relation.SyncID, Relation: RelationRelated, Reason: &reason, MarkedByActor: "tester", MarkedByKind: "human"}); err == nil || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("expected JudgeRelation U+0000 error, got %v", err)
	}
	stored, err := s.GetRelation(relation.SyncID)
	if err != nil {
		t.Fatalf("GetRelation: %v", err)
	}
	if stored.JudgmentStatus != JudgmentStatusPending || stored.Reason != nil {
		t.Fatalf("rejected judgment mutated relation: %+v", stored)
	}
}

func TestPromptTombstoneWritesRejectNULWithoutMutation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*syncPromptPayload)
	}{
		{name: "sync id", mutate: func(p *syncPromptPayload) { p.SyncID = "bad\x00sync-id" }},
		{name: "session id", mutate: func(p *syncPromptPayload) { p.SessionID = "bad\x00session-id" }},
		{name: "project", mutate: func(p *syncPromptPayload) { p.Project = nullableString("bad\x00project") }},
		{name: "deleted at", mutate: func(p *syncPromptPayload) { p.DeletedAt = nullableString("2026-08-19\x0010:00:00") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestStore(t)
			deletedAt := "2026-08-19 10:00:00"
			payload := syncPromptPayload{SyncID: "prompt-safe", SessionID: "session-safe", Project: nullableString("project-safe"), Deleted: true, HardDelete: true, DeletedAt: &deletedAt}
			tt.mutate(&payload)
			err := s.withTx(func(tx *sql.Tx) error { return s.applyPromptDeleteTx(tx, payload) })
			if err == nil || !strings.Contains(err.Error(), "U+0000") {
				t.Fatalf("expected U+0000 validation error, got %v", err)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM prompt_tombstones`); got != 0 {
				t.Fatalf("rejected tombstone persisted: %d", got)
			}
		})
	}
}

func TestDeletePromptRejectsLegacyNULBeforeTombstonePersistence(t *testing.T) {
	tests := []struct {
		name   string
		column string
	}{
		{name: "sync id", column: "sync_id"},
		{name: "project", column: "project"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestStore(t)
			if err := s.CreateSession("legacy-tombstone-session", "legacy-tombstone-project", "/work/tombstone"); err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			promptID, err := s.AddPrompt(AddPromptParams{SessionID: "legacy-tombstone-session", Content: "safe", Project: "legacy-tombstone-project"})
			if err != nil {
				t.Fatalf("AddPrompt: %v", err)
			}
			if _, err := s.db.Exec(`UPDATE user_prompts SET `+tt.column+` = ? WHERE id = ?`, "bad\x00"+tt.column, promptID); err != nil {
				t.Fatalf("poison prompt tombstone source: %v", err)
			}
			beforeMutations := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`)
			if err := s.DeletePrompt(promptID); err == nil || !strings.Contains(err.Error(), "U+0000") {
				t.Fatalf("expected U+0000 validation error, got %v", err)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM user_prompts WHERE id = ?`, promptID); got != 1 {
				t.Fatalf("rejected delete removed source prompt: %d", got)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM prompt_tombstones`); got != 0 {
				t.Fatalf("rejected delete persisted tombstone: %d", got)
			}
			if got := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`); got != beforeMutations {
				t.Fatalf("rejected delete changed mutations: before=%d after=%d", beforeMutations, got)
			}
		})
	}
}

func TestPromptTombstoneUpdateRejectsNULWithoutChangingExistingRow(t *testing.T) {
	s := newTestStore(t)
	const originalDeletedAt = "2026-08-19 09:00:00"
	if _, err := s.db.Exec(`INSERT INTO prompt_tombstones (sync_id, session_id, project, deleted_at) VALUES (?, ?, ?, ?)`, "prompt-existing", "session-existing", "project-existing", originalDeletedAt); err != nil {
		t.Fatalf("insert existing tombstone: %v", err)
	}
	badDeletedAt := "2026-08-19\x0010:00:00"
	payload := syncPromptPayload{SyncID: "prompt-existing", SessionID: "session-updated", Project: nullableString("project-updated"), Deleted: true, HardDelete: true, DeletedAt: &badDeletedAt}
	if err := s.withTx(func(tx *sql.Tx) error { return s.applyPromptDeleteTx(tx, payload) }); err == nil || !strings.Contains(err.Error(), "U+0000") {
		t.Fatalf("expected U+0000 validation error, got %v", err)
	}
	if got := scalarString(t, s, `SELECT session_id || '|' || project || '|' || deleted_at FROM prompt_tombstones WHERE sync_id = ?`, "prompt-existing"); got != "session-existing|project-existing|"+originalDeletedAt {
		t.Fatalf("rejected tombstone update changed row: %q", got)
	}
}

func TestPromptTombstoneWritesAcceptNonNULControls(t *testing.T) {
	s := newTestStore(t)
	deletedAt := "2026-08-19 10:00:00"
	payload := syncPromptPayload{SyncID: "prompt-\tcontrol", SessionID: "session-\ncontrol", Project: nullableString("project-control"), Deleted: true, HardDelete: true, DeletedAt: &deletedAt}
	if err := s.withTx(func(tx *sql.Tx) error { return s.applyPromptDeleteTx(tx, payload) }); err != nil {
		t.Fatalf("applyPromptDeleteTx with non-NUL controls: %v", err)
	}
	if got := scalarString(t, s, `SELECT sync_id FROM prompt_tombstones`); got != payload.SyncID {
		t.Fatalf("sync_id=%q want %q", got, payload.SyncID)
	}
	if err := s.CreateSession("session-\tcontrol", "project-control", "/work/control"); err != nil {
		t.Fatalf("CreateSession with non-NUL control: %v", err)
	}
	promptID, err := s.AddPrompt(AddPromptParams{SessionID: "session-\tcontrol", Content: "prompt\ncontrol", Project: "project-control"})
	if err != nil {
		t.Fatalf("AddPrompt with non-NUL control: %v", err)
	}
	if err := s.DeletePrompt(promptID); err != nil {
		t.Fatalf("DeletePrompt with non-NUL control: %v", err)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM prompt_tombstones WHERE session_id = ?`, "session-\tcontrol"); got != 1 {
		t.Fatalf("local tombstone with non-NUL control count=%d", got)
	}
}
