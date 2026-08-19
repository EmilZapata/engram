package store

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEstimateSessionProjectReclassificationDoesNotMutate(t *testing.T) {
	s := newTestStore(t)
	seedRepairRows(t, s, "repair-s1", "sias-app")

	counts, err := s.EstimateSessionProjectReclassification([]SessionProjectReclassification{{SessionID: "repair-s1", FromProject: "sias-app", ToProject: "engram"}})
	if err != nil {
		t.Fatalf("EstimateSessionProjectReclassification: %v", err)
	}
	if counts.Sessions != 1 || counts.Observations != 1 || counts.Prompts != 1 {
		t.Fatalf("counts=%+v", counts)
	}
	assertRepairProjects(t, s, "repair-s1", "sias-app", "sias-app", "sias-app")
}

func TestNULSyncDataDiagnosisAndRepair(t *testing.T) {
	s := newTestStore(t)
	seedRepairRows(t, s, "nul-repair-session", "nul-repair-project")
	seedRepairRows(t, s, "nul-other-session", "nul-other-project")
	if err := s.EnrollProject("nul-repair-project"); err != nil {
		t.Fatalf("EnrollProject: %v", err)
	}

	var observationID, promptID int64
	var observationSyncID, promptSyncID string
	if err := s.db.QueryRow(`SELECT id, sync_id FROM observations WHERE project = ?`, "nul-repair-project").Scan(&observationID, &observationSyncID); err != nil {
		t.Fatalf("load observation: %v", err)
	}
	if err := s.db.QueryRow(`SELECT id, sync_id FROM user_prompts WHERE project = ?`, "nul-repair-project").Scan(&promptID, &promptSyncID); err != nil {
		t.Fatalf("load prompt: %v", err)
	}
	if _, err := s.db.Exec(`UPDATE observations SET content = ? WHERE id = ?`, "poisoned\x00observation", observationID); err != nil {
		t.Fatalf("poison observation: %v", err)
	}
	if _, err := s.db.Exec(`UPDATE user_prompts SET content = ? WHERE id = ?`, "poisoned\x00prompt", promptID); err != nil {
		t.Fatalf("poison prompt: %v", err)
	}
	observationPayload, _ := json.Marshal(map[string]any{"sync_id": observationSyncID, "session_id": "nul-repair-session", "type": "bugfix", "title": "repair", "content": "poisoned\x00observation", "scope": "project", "project": "nul-repair-project"})
	promptPayload, _ := json.Marshal(map[string]any{"sync_id": promptSyncID, "session_id": "nul-repair-session", "content": "poisoned\x00prompt", "project": "nul-repair-project"})
	if _, err := s.db.Exec(`UPDATE sync_mutations SET payload = ? WHERE project = ? AND entity = ? AND acked_at IS NULL`, string(observationPayload), "nul-repair-project", SyncEntityObservation); err != nil {
		t.Fatalf("poison observation mutations: %v", err)
	}
	if _, err := s.db.Exec(`UPDATE sync_mutations SET payload = ? WHERE project = ? AND entity = ? AND acked_at IS NULL`, string(promptPayload), "nul-repair-project", SyncEntityPrompt); err != nil {
		t.Fatalf("poison prompt mutations: %v", err)
	}
	if _, err := s.db.Exec(`INSERT INTO sync_mutations (target_key, entity, entity_key, op, payload, source, project) VALUES (?, ?, ?, ?, ?, ?, ?)`, DefaultSyncTargetKey, SyncEntityObservation, observationSyncID, SyncOpUpsert, string(observationPayload), SyncSourceLocal, "nul-repair-project"); err != nil {
		t.Fatalf("insert second poisoned mutation: %v", err)
	}
	if _, err := s.db.Exec(`UPDATE observations SET content = ? WHERE project = ?`, "other\x00poison", "nul-other-project"); err != nil {
		t.Fatalf("poison other project: %v", err)
	}
	if _, err := s.db.Exec(`UPDATE sync_state SET last_acked_seq = 77 WHERE target_key = ?`, DefaultSyncTargetKey); err != nil {
		t.Fatalf("seed last_acked_seq: %v", err)
	}

	diagnosis, err := s.DiagnoseNULSyncData("nul-repair-project")
	if err != nil {
		t.Fatalf("DiagnoseNULSyncData: %v", err)
	}
	if diagnosis.SourceRows != 2 || diagnosis.PendingMutations != 3 {
		t.Fatalf("unexpected diagnosis: %+v", diagnosis)
	}
	beforeMutationCount := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`)
	dryRun, err := s.RepairNULSyncData("nul-repair-project", false)
	if err != nil {
		t.Fatalf("RepairNULSyncData dry-run: %v", err)
	}
	if dryRun.Applied || dryRun.BackupPath != "" {
		t.Fatalf("dry-run mutated state: %+v", dryRun)
	}
	if got := scalarString(t, s, `SELECT content FROM observations WHERE id = ?`, observationID); !strings.ContainsRune(got, '\x00') {
		t.Fatalf("dry-run changed observation content: %q", got)
	}

	applied, err := s.RepairNULSyncData("nul-repair-project", true)
	if err != nil {
		t.Fatalf("RepairNULSyncData apply: %v", err)
	}
	if !applied.Applied || applied.ObservationsRepaired != 1 || applied.PromptsRepaired != 1 || applied.PendingMutationsRepaired != 3 {
		t.Fatalf("unexpected apply result: %+v", applied)
	}
	if applied.BackupPath == "" {
		t.Fatal("expected verified backup path")
	}
	if _, err := os.Stat(applied.BackupPath); err != nil {
		t.Fatalf("backup missing: %v", err)
	}
	backupInfo, err := os.Stat(applied.BackupPath)
	if err != nil {
		t.Fatalf("stat backup: %v", err)
	}
	if backupInfo.Mode().Perm() != 0600 {
		t.Fatalf("backup mode=%#o want 0600", backupInfo.Mode().Perm())
	}
	dirInfo, err := os.Stat(filepath.Dir(applied.BackupPath))
	if err != nil {
		t.Fatalf("stat backup dir: %v", err)
	}
	if dirInfo.Mode().Perm() != 0700 {
		t.Fatalf("backup dir mode=%#o want 0700", dirInfo.Mode().Perm())
	}
	backupDB, err := sql.Open("sqlite", applied.BackupPath)
	if err != nil {
		t.Fatalf("open backup: %v", err)
	}
	var backupContent string
	if err := backupDB.QueryRow(`SELECT content FROM observations WHERE id = ?`, observationID).Scan(&backupContent); err != nil {
		backupDB.Close()
		t.Fatalf("read backup pre-state: %v", err)
	}
	backupDB.Close()
	if backupContent != "poisoned\x00observation" {
		t.Fatalf("backup does not match modified pre-state: %q", backupContent)
	}
	if got := scalarString(t, s, `SELECT content FROM observations WHERE id = ?`, observationID); got != "poisoned\uFFFDobservation" {
		t.Fatalf("unexpected repaired observation: %q", got)
	}
	if got := scalarString(t, s, `SELECT content FROM user_prompts WHERE id = ?`, promptID); got != "poisoned\uFFFDprompt" {
		t.Fatalf("unexpected repaired prompt: %q", got)
	}
	afterDiagnosis, err := s.DiagnoseNULSyncData("nul-repair-project")
	if err != nil {
		t.Fatalf("diagnose after repair: %v", err)
	}
	if afterDiagnosis.SourceRows != 0 || afterDiagnosis.PendingMutations != 0 {
		t.Fatalf("repair left contamination: %+v", afterDiagnosis)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM sync_mutations`); got != beforeMutationCount {
		t.Fatalf("repair changed mutation count: before=%d after=%d", beforeMutationCount, got)
	}
	if got := scalarInt(t, s, `SELECT last_acked_seq FROM sync_state WHERE target_key = ?`, DefaultSyncTargetKey); got != 77 {
		t.Fatalf("repair changed last_acked_seq: %d", got)
	}
	if got := scalarString(t, s, `SELECT content FROM observations WHERE project = ?`, "nul-other-project"); !strings.ContainsRune(got, '\x00') {
		t.Fatalf("project-scoped repair changed another project: %q", got)
	}

	second, err := s.RepairNULSyncData("nul-repair-project", true)
	if err != nil {
		t.Fatalf("second RepairNULSyncData: %v", err)
	}
	if second.Applied || second.BackupPath != "" || second.ObservationsRepaired != 0 || second.PromptsRepaired != 0 || second.PendingMutationsRepaired != 0 {
		t.Fatalf("expected idempotent no-op, got %+v", second)
	}
}

func TestNULDiagnosisCoversLegacySessionsRelationsAndIdentifiers(t *testing.T) {
	t.Run("session and pre-enrollment relation free text are repairable and block export", func(t *testing.T) {
		s := newTestStore(t)
		seedRepairRows(t, s, "legacy-export-session", "legacy-export-project")
		targetID, err := s.AddObservation(AddObservationParams{SessionID: "legacy-export-session", Type: "note", Title: "target", Content: "target", Project: "legacy-export-project", Scope: "project"})
		if err != nil {
			t.Fatalf("AddObservation target: %v", err)
		}
		var sourceSyncID, targetSyncID string
		if err := s.db.QueryRow(`SELECT sync_id FROM observations WHERE session_id = ? ORDER BY id LIMIT 1`, "legacy-export-session").Scan(&sourceSyncID); err != nil {
			t.Fatalf("source sync id: %v", err)
		}
		if err := s.db.QueryRow(`SELECT sync_id FROM observations WHERE id = ?`, targetID).Scan(&targetSyncID); err != nil {
			t.Fatalf("target sync id: %v", err)
		}
		relation, err := s.SaveRelation(SaveRelationParams{SyncID: "rel-legacy-export", SourceID: sourceSyncID, TargetID: targetSyncID})
		if err != nil {
			t.Fatalf("SaveRelation: %v", err)
		}
		if _, err := s.db.Exec(`UPDATE sessions SET summary = ? WHERE id = ?`, "bad\x00summary", "legacy-export-session"); err != nil {
			t.Fatalf("poison session: %v", err)
		}
		if _, err := s.db.Exec(`UPDATE memory_relations SET reason = ?, judgment_status = 'judged', marked_by_actor = 'tester', marked_by_kind = 'human' WHERE sync_id = ?`, "bad\x00reason", relation.SyncID); err != nil {
			t.Fatalf("poison relation: %v", err)
		}
		report, err := s.DiagnoseNULSyncData("legacy-export-project")
		if err != nil {
			t.Fatalf("DiagnoseNULSyncData: %v", err)
		}
		if report.SourceRows != 2 || report.RepairableCount != 2 || report.BlockedCount != 0 {
			t.Fatalf("unexpected diagnosis: %+v", report)
		}
		if _, err := s.ExportProject("legacy-export-project"); err == nil || !strings.Contains(err.Error(), "U+0000") {
			t.Fatalf("expected session export rejection, got %v", err)
		}
		if _, err := s.ExportRelationMutations("legacy-export-project"); err == nil || !strings.Contains(err.Error(), "U+0000") {
			t.Fatalf("expected relation export rejection, got %v", err)
		}
		result, err := s.RepairNULSyncData("legacy-export-project", true)
		if err != nil {
			t.Fatalf("RepairNULSyncData: %v", err)
		}
		if result.SessionsRepaired != 1 || result.RelationsRepaired != 1 {
			t.Fatalf("unexpected repair result: %+v", result)
		}
	})

	t.Run("identifier contamination is detected and not auto repaired", func(t *testing.T) {
		s := newTestStore(t)
		seedRepairRows(t, s, "legacy-id-session", "legacy-id-project")
		if _, err := s.db.Exec(`UPDATE observations SET sync_id = ? WHERE project = ?`, "bad\x00sync-id", "legacy-id-project"); err != nil {
			t.Fatalf("poison identifier: %v", err)
		}
		report, err := s.DiagnoseNULSyncData("legacy-id-project")
		if err != nil {
			t.Fatalf("DiagnoseNULSyncData: %v", err)
		}
		if report.BlockedCount == 0 {
			t.Fatalf("expected blocked identifier finding, got %+v", report)
		}
		result, err := s.RepairNULSyncData("legacy-id-project", true)
		if err == nil || !strings.Contains(err.Error(), "linked references explicitly") {
			t.Fatalf("expected actionable blocked repair error, got result=%+v err=%v", result, err)
		}
		if result.Applied || result.BackupPath != "" {
			t.Fatalf("blocked repair must not mutate or retain backup: %+v", result)
		}
		if got := scalarString(t, s, `SELECT sync_id FROM observations WHERE project = ?`, "legacy-id-project"); got != "bad\x00sync-id" {
			t.Fatalf("identifier was silently rewritten: %q", got)
		}
	})

	t.Run("mutation payload identifiers are blocked instead of rewritten", func(t *testing.T) {
		s := newTestStore(t)
		seedRepairRows(t, s, "legacy-payload-id-session", "legacy-payload-id-project")
		payload := `{"sync_id":"bad\u0000sync-id","session_id":"legacy-payload-id-session","type":"note","title":"safe","content":"safe","scope":"project"}`
		if _, err := s.db.Exec(`UPDATE sync_mutations SET payload = ? WHERE project = ? AND entity = ?`, payload, "legacy-payload-id-project", SyncEntityObservation); err != nil {
			t.Fatalf("poison mutation identifier: %v", err)
		}
		report, err := s.DiagnoseNULSyncData("legacy-payload-id-project")
		if err != nil {
			t.Fatalf("DiagnoseNULSyncData: %v", err)
		}
		if report.BlockedCount != 1 || report.RepairableCount != 0 || report.Findings[0].Kind != "pending_mutation_payload_structural" {
			t.Fatalf("expected blocked mutation identifier, got %+v", report)
		}
		if _, err := s.RepairNULSyncData("legacy-payload-id-project", true); err == nil {
			t.Fatal("expected identifier repair to fail closed")
		}
		if got := scalarString(t, s, `SELECT payload FROM sync_mutations WHERE project = ? AND entity = ?`, "legacy-payload-id-project", SyncEntityObservation); got != payload {
			t.Fatalf("mutation identifier payload was rewritten: %q", got)
		}
	})

	t.Run("relation identifiers are detected and block export", func(t *testing.T) {
		s := newTestStore(t)
		seedRepairRows(t, s, "legacy-relation-id-session", "legacy-relation-id-project")
		targetID, err := s.AddObservation(AddObservationParams{SessionID: "legacy-relation-id-session", Type: "note", Title: "target", Content: "target", Project: "legacy-relation-id-project", Scope: "project"})
		if err != nil {
			t.Fatalf("AddObservation target: %v", err)
		}
		var sourceSyncID, targetSyncID string
		if err := s.db.QueryRow(`SELECT sync_id FROM observations WHERE session_id = ? ORDER BY id LIMIT 1`, "legacy-relation-id-session").Scan(&sourceSyncID); err != nil {
			t.Fatalf("source sync id: %v", err)
		}
		if err := s.db.QueryRow(`SELECT sync_id FROM observations WHERE id = ?`, targetID).Scan(&targetSyncID); err != nil {
			t.Fatalf("target sync id: %v", err)
		}
		relation, err := s.SaveRelation(SaveRelationParams{SyncID: "rel-legacy-identifier", SourceID: sourceSyncID, TargetID: targetSyncID})
		if err != nil {
			t.Fatalf("SaveRelation: %v", err)
		}
		if _, err := s.db.Exec(`UPDATE memory_relations SET source_id = ? WHERE id = ?`, "bad\x00source-id", relation.ID); err != nil {
			t.Fatalf("poison relation identifier: %v", err)
		}
		report, err := s.DiagnoseNULSyncData("legacy-relation-id-project")
		if err != nil {
			t.Fatalf("DiagnoseNULSyncData: %v", err)
		}
		if report.BlockedCount == 0 {
			t.Fatalf("expected blocked relation identifier, got %+v", report)
		}
		if _, err := s.ExportRelationMutations("legacy-relation-id-project"); err == nil || !strings.Contains(err.Error(), "U+0000") {
			t.Fatalf("expected relation export rejection, got %v", err)
		}
	})
}

func TestPromptTombstoneNULDiagnosisBlocksRepairWithoutMutation(t *testing.T) {
	tests := []struct {
		name      string
		field     string
		syncID    string
		sessionID string
		project   string
		deletedAt string
	}{
		{name: "sync id", field: "sync_id", syncID: "bad\x00sync-id", sessionID: "tombstone-session", project: "tombstone-project", deletedAt: "2026-08-19 10:00:00"},
		{name: "session id", field: "session_id", syncID: "prompt-session-id", sessionID: "bad\x00session-id", project: "tombstone-project", deletedAt: "2026-08-19 10:00:00"},
		{name: "project routing", field: "project", syncID: "prompt-project", sessionID: "tombstone-session", project: "tombstone-project\x00bad", deletedAt: "2026-08-19 10:00:00"},
		{name: "deleted timestamp", field: "deleted_at", syncID: "prompt-deleted-at", sessionID: "tombstone-session", project: "tombstone-project", deletedAt: "2026-08-19\x0010:00:00"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestStore(t)
			if err := s.CreateSession("tombstone-session", "tombstone-project", "/work/tombstone"); err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			if _, err := s.db.Exec(`INSERT INTO prompt_tombstones (sync_id, session_id, project, deleted_at) VALUES (?, ?, ?, ?)`, tt.syncID, tt.sessionID, tt.project, tt.deletedAt); err != nil {
				t.Fatalf("insert legacy tombstone: %v", err)
			}
			if err := s.CreateSession("other-tombstone-session", "other-tombstone-project", "/work/other-tombstone"); err != nil {
				t.Fatalf("CreateSession other project: %v", err)
			}
			if _, err := s.db.Exec(`INSERT INTO prompt_tombstones (sync_id, session_id, project, deleted_at) VALUES (?, ?, ?, ?)`, "other-prompt", "other-tombstone-session", "other-tombstone-project", "bad\x00timestamp"); err != nil {
				t.Fatalf("insert other-project tombstone: %v", err)
			}
			report, err := s.DiagnoseNULSyncData("tombstone-project")
			if err != nil {
				t.Fatalf("DiagnoseNULSyncData: %v", err)
			}
			if report.SourceRows != 1 || report.BlockedCount != 1 || report.RepairableCount != 0 || len(report.Findings) != 1 {
				t.Fatalf("unexpected tombstone diagnosis: %+v", report)
			}
			finding := report.Findings[0]
			if finding.Kind != "prompt_tombstone_structural" || strings.Join(finding.Fields, ",") != tt.field || finding.Repairable {
				t.Fatalf("unexpected tombstone finding: %+v", finding)
			}
			dryRun, err := s.RepairNULSyncData("tombstone-project", false)
			if err != nil || dryRun.Applied || dryRun.BlockedCount != 1 {
				t.Fatalf("unexpected dry-run result=%+v err=%v", dryRun, err)
			}
			before := scalarString(t, s, `SELECT sync_id || '|' || ifnull(session_id, '') || '|' || ifnull(project, '') || '|' || deleted_at FROM prompt_tombstones WHERE sync_id = ?`, tt.syncID)
			result, err := s.RepairNULSyncData("tombstone-project", true)
			if err == nil || !strings.Contains(err.Error(), "linked references explicitly") || result.Applied {
				t.Fatalf("expected blocked repair, got result=%+v err=%v", result, err)
			}
			after := scalarString(t, s, `SELECT sync_id || '|' || ifnull(session_id, '') || '|' || ifnull(project, '') || '|' || deleted_at FROM prompt_tombstones WHERE sync_id = ?`, tt.syncID)
			if after != before {
				t.Fatalf("blocked repair mutated tombstone: before=%q after=%q", before, after)
			}
		})
	}
}

func TestApplySessionProjectReclassificationBacksUpAndUpdatesAllowedTables(t *testing.T) {
	s := newTestStore(t)
	seedRepairRows(t, s, "repair-s1", "sias-app")
	beforeSyncState := scalarString(t, s, `SELECT COALESCE(group_concat(target_key || ':' || last_acked_seq || ':' || last_pulled_seq, ','), '') FROM sync_state`)
	beforeMutations := scalarString(t, s, `SELECT COALESCE(group_concat(seq || ':' || entity || ':' || entity_key || ':' || project, ','), '') FROM sync_mutations`)
	beforeSessionCount := scalarInt(t, s, `SELECT count(*) FROM sessions`)
	beforeObservationCount := scalarInt(t, s, `SELECT count(*) FROM observations`)
	beforePromptCount := scalarInt(t, s, `SELECT count(*) FROM user_prompts`)

	result, err := s.ApplySessionProjectReclassification([]SessionProjectReclassification{{SessionID: "repair-s1", FromProject: "sias-app", ToProject: "engram"}})
	if err != nil {
		t.Fatalf("ApplySessionProjectReclassification: %v", err)
	}
	if result.BackupPath == "" {
		t.Fatal("expected backup path")
	}
	if _, err := os.Stat(result.BackupPath); err != nil {
		t.Fatalf("backup missing: %v", err)
	}
	if filepath.Dir(result.BackupPath) != filepath.Join(s.cfg.DataDir, "backups") {
		t.Fatalf("backup path outside backups dir: %s", result.BackupPath)
	}
	if result.Counts.Sessions != 1 || result.Counts.Observations != 1 || result.Counts.Prompts != 1 {
		t.Fatalf("counts=%+v", result.Counts)
	}
	assertRepairProjects(t, s, "repair-s1", "engram", "engram", "engram")
	if got := scalarString(t, s, `SELECT COALESCE(group_concat(target_key || ':' || last_acked_seq || ':' || last_pulled_seq, ','), '') FROM sync_state`); got != beforeSyncState {
		t.Fatalf("sync_state changed: before=%q after=%q", beforeSyncState, got)
	}
	if got := scalarString(t, s, `SELECT COALESCE(group_concat(seq || ':' || entity || ':' || entity_key || ':' || project, ','), '') FROM sync_mutations`); got != beforeMutations {
		t.Fatalf("sync_mutations changed: before=%q after=%q", beforeMutations, got)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM sessions`); got != beforeSessionCount {
		t.Fatalf("session count changed: before=%d after=%d", beforeSessionCount, got)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM observations`); got != beforeObservationCount {
		t.Fatalf("observation count changed: before=%d after=%d", beforeObservationCount, got)
	}
	if got := scalarInt(t, s, `SELECT count(*) FROM user_prompts`); got != beforePromptCount {
		t.Fatalf("prompt count changed: before=%d after=%d", beforePromptCount, got)
	}
}

func seedRepairRows(t *testing.T, s *Store, sessionID, project string) {
	t.Helper()
	if err := s.CreateSession(sessionID, project, "/work/engram"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := s.AddObservation(AddObservationParams{SessionID: sessionID, Type: "bugfix", Title: "repair", Content: "content", Project: project, Scope: "project"}); err != nil {
		t.Fatalf("AddObservation: %v", err)
	}
	if _, err := s.AddPrompt(AddPromptParams{SessionID: sessionID, Content: "prompt", Project: project}); err != nil {
		t.Fatalf("AddPrompt: %v", err)
	}
}

func assertRepairProjects(t *testing.T, s *Store, sessionID, sessionProject, observationProject, promptProject string) {
	t.Helper()
	if got := scalarString(t, s, `SELECT project FROM sessions WHERE id = ?`, sessionID); got != sessionProject {
		t.Fatalf("session project=%q want %q", got, sessionProject)
	}
	if got := scalarString(t, s, `SELECT project FROM observations WHERE session_id = ?`, sessionID); got != observationProject {
		t.Fatalf("observation project=%q want %q", got, observationProject)
	}
	if got := scalarString(t, s, `SELECT project FROM user_prompts WHERE session_id = ?`, sessionID); got != promptProject {
		t.Fatalf("prompt project=%q want %q", got, promptProject)
	}
}

func scalarString(t *testing.T, s *Store, query string, args ...any) string {
	t.Helper()
	var got string
	if err := s.db.QueryRow(query, args...).Scan(&got); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return got
}

func scalarInt(t *testing.T, s *Store, query string, args ...any) int {
	t.Helper()
	var got int
	if err := s.db.QueryRow(query, args...).Scan(&got); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return got
}
