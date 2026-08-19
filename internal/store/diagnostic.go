package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Gentleman-Programming/engram/internal/syncdata"
	sqlite "modernc.org/sqlite"
)

// DiagnosticSessionEvidence is the read-only session projection used by
// operational diagnostics. It intentionally avoids observation/prompt payloads.
type DiagnosticSessionEvidence struct {
	ID        string `json:"id"`
	Project   string `json:"project"`
	Directory string `json:"directory"`
	Name      string `json:"name"`
}

// SyncMutationPayloadValidation describes deterministic required-field issues
// in a pending sync mutation payload.
type SyncMutationPayloadValidation struct {
	Entity        string   `json:"entity"`
	Op            string   `json:"op"`
	EntityKey     string   `json:"entity_key,omitempty"`
	MissingFields []string `json:"missing_fields,omitempty"`
	ReasonCode    string   `json:"reason_code,omitempty"`
	Message       string   `json:"message,omitempty"`
}

// SQLiteLockSnapshot captures conservative SQLite lock/contention indicators.
// wal_checkpoint(PASSIVE) is an observational probe for this diagnostic surface;
// callers must not interpret it as a repair action.
type SQLiteLockSnapshot struct {
	JournalMode        string `json:"journal_mode"`
	BusyTimeoutMS      int    `json:"busy_timeout_ms"`
	CheckpointBusy     int    `json:"checkpoint_busy"`
	CheckpointLog      int    `json:"checkpoint_log"`
	CheckpointedFrames int    `json:"checkpointed_frames"`
}

type SessionProjectReclassification struct {
	SessionID   string
	FromProject string
	ToProject   string
}

type SessionProjectReclassificationCounts struct {
	Sessions     int64
	Observations int64
	Prompts      int64
}

type SessionProjectReclassificationResult struct {
	Counts     SessionProjectReclassificationCounts
	BackupPath string
}

type NULSyncDataFinding struct {
	Project    string   `json:"project,omitempty"`
	Kind       string   `json:"kind"`
	RowID      int64    `json:"row_id,omitempty"`
	SyncID     string   `json:"sync_id,omitempty"`
	Seq        int64    `json:"seq,omitempty"`
	Entity     string   `json:"entity,omitempty"`
	EntityKey  string   `json:"entity_key,omitempty"`
	Fields     []string `json:"fields"`
	Repairable bool     `json:"repairable"`
	Message    string   `json:"message"`
}

type NULSyncDataReport struct {
	Project          string               `json:"project"`
	SourceRows       int                  `json:"source_rows"`
	PendingMutations int                  `json:"pending_mutations"`
	RepairableCount  int                  `json:"repairable_count"`
	BlockedCount     int                  `json:"blocked_count"`
	Findings         []NULSyncDataFinding `json:"findings"`
}

type NULSyncDataRepairResult struct {
	Project                  string               `json:"project"`
	Applied                  bool                 `json:"applied"`
	SourceRows               int                  `json:"source_rows"`
	PendingMutations         int                  `json:"pending_mutations"`
	RepairableCount          int                  `json:"repairable_count"`
	BlockedCount             int                  `json:"blocked_count"`
	SessionsRepaired         int                  `json:"sessions_repaired"`
	ObservationsRepaired     int                  `json:"observations_repaired"`
	PromptsRepaired          int                  `json:"prompts_repaired"`
	RelationsRepaired        int                  `json:"relations_repaired"`
	PendingMutationsRepaired int                  `json:"pending_mutations_repaired"`
	BackupPath               string               `json:"backup_path,omitempty"`
	Findings                 []NULSyncDataFinding `json:"findings,omitempty"`
}

// ListDiagnosticSessions returns session evidence scoped by project when
// provided. The query is read-only and ordered for deterministic diagnostics.
func (s *Store) ListDiagnosticSessions(project string) ([]DiagnosticSessionEvidence, error) {
	project, _ = NormalizeProject(project)
	project = strings.TrimSpace(project)
	query := `SELECT id, project, ifnull(directory, ''), id FROM sessions`
	args := []any{}
	if project != "" {
		query += ` WHERE project = ?`
		args = append(args, project)
	}
	query += ` ORDER BY started_at DESC, id ASC`

	rows, err := s.queryItHook(s.db, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	sessions := make([]DiagnosticSessionEvidence, 0)
	for rows.Next() {
		var ev DiagnosticSessionEvidence
		if err := rows.Scan(&ev.ID, &ev.Project, &ev.Directory, &ev.Name); err != nil {
			return nil, err
		}
		sessions = append(sessions, ev)
	}
	return sessions, rows.Err()
}

// ListPendingProjectMutations returns pending cloud mutations for one project,
// or all projects when project is empty, without enrollment filtering. Doctor
// needs to diagnose blocked metadata even when a project is not enrolled.
func (s *Store) ListPendingProjectMutations(project string) ([]SyncMutation, error) {
	project, _ = NormalizeProject(project)
	project = strings.TrimSpace(project)
	return s.listPendingProjectMutationsTxLike(s.db, project)
}

func (s *Store) DiagnoseNULSyncData(project string) (NULSyncDataReport, error) {
	project, _ = NormalizeProject(project)
	project = strings.TrimSpace(project)
	return s.diagnoseNULSyncDataWith(context.Background(), s.db, project)
}

func (s *Store) RepairNULSyncData(project string, apply bool) (NULSyncDataRepairResult, error) {
	project, _ = NormalizeProject(project)
	project = strings.TrimSpace(project)
	if project == "" {
		return NULSyncDataRepairResult{}, fmt.Errorf("NUL sync data repair requires project")
	}
	if !apply {
		report, err := s.DiagnoseNULSyncData(project)
		if err != nil {
			return NULSyncDataRepairResult{}, err
		}
		return NULSyncDataRepairResult{Project: project, SourceRows: report.SourceRows, PendingMutations: report.PendingMutations, RepairableCount: report.RepairableCount, BlockedCount: report.BlockedCount, Findings: report.Findings}, nil
	}

	ctx := context.Background()
	for attempt := 0; attempt < 3; attempt++ {
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return NULSyncDataRepairResult{}, fmt.Errorf("acquire NUL repair connection: %w", err)
		}
		result, retry, err := s.repairNULSyncDataAttempt(ctx, conn, project)
		_ = conn.Close()
		if retry {
			continue
		}
		return result, err
	}
	return NULSyncDataRepairResult{}, fmt.Errorf("NUL sync data repair could not capture a stable pre-state after 3 attempts")
}

func (s *Store) repairNULSyncDataAttempt(ctx context.Context, conn *sql.Conn, project string) (NULSyncDataRepairResult, bool, error) {
	var beforeVersion int64
	if err := conn.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&beforeVersion); err != nil {
		return NULSyncDataRepairResult{}, false, fmt.Errorf("read pre-backup data version: %w", err)
	}
	backupPath, err := s.backupSQLiteConn(conn)
	if err != nil {
		return NULSyncDataRepairResult{}, false, err
	}
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		_ = os.Remove(backupPath)
		return NULSyncDataRepairResult{}, false, fmt.Errorf("begin NUL repair transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		}
	}()
	var lockedVersion int64
	if err := conn.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&lockedVersion); err != nil {
		_ = os.Remove(backupPath)
		return NULSyncDataRepairResult{}, false, fmt.Errorf("read locked data version: %w", err)
	}
	if beforeVersion != lockedVersion {
		_, _ = conn.ExecContext(ctx, `ROLLBACK`)
		committed = true
		_ = os.Remove(backupPath)
		return NULSyncDataRepairResult{}, true, nil
	}
	if err := verifySQLiteBackup(backupPath); err != nil {
		return NULSyncDataRepairResult{}, false, err
	}
	report, err := s.diagnoseNULSyncDataWith(ctx, conn, project)
	if err != nil {
		return NULSyncDataRepairResult{}, false, err
	}
	result := NULSyncDataRepairResult{Project: project, SourceRows: report.SourceRows, PendingMutations: report.PendingMutations, RepairableCount: report.RepairableCount, BlockedCount: report.BlockedCount, Findings: report.Findings, BackupPath: backupPath}
	if report.BlockedCount > 0 {
		_ = os.Remove(backupPath)
		result.BackupPath = ""
		return result, false, fmt.Errorf("NUL sync data repair blocked: %d finding(s) affect identifiers or structural fields; inspect `engram doctor --project %s --check sync_data_nul --json` and repair linked references explicitly", report.BlockedCount, project)
	}
	if report.RepairableCount == 0 {
		_ = os.Remove(backupPath)
		result.BackupPath = ""
		return result, false, nil
	}
	for _, finding := range report.Findings {
		if finding.Repairable {
			if err := s.applyNULFinding(ctx, conn, finding, &result); err != nil {
				return result, false, err
			}
		}
	}
	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return result, false, fmt.Errorf("commit NUL repair transaction: %w", err)
	}
	committed = true
	result.Applied = true
	remaining, err := s.diagnoseNULSyncDataWith(ctx, conn, project)
	if err != nil {
		return result, false, fmt.Errorf("verify NUL sync data repair: %w", err)
	}
	if len(remaining.Findings) != 0 {
		return result, false, fmt.Errorf("verify NUL sync data repair: %d finding(s) remain", len(remaining.Findings))
	}
	return result, false, nil
}

type diagnosticSQL interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Store) diagnoseNULSyncDataWith(ctx context.Context, db diagnosticSQL, project string) (NULSyncDataReport, error) {
	report := NULSyncDataReport{Project: project, Findings: []NULSyncDataFinding{}}
	sourceRows := map[string]struct{}{}
	mutationRows := map[int64]struct{}{}
	add := func(finding NULSyncDataFinding, sourceKey string) {
		if len(finding.Fields) == 0 {
			return
		}
		if finding.Repairable {
			report.RepairableCount++
		} else {
			report.BlockedCount++
		}
		if sourceKey != "" {
			sourceRows[sourceKey] = struct{}{}
		}
		if finding.Seq > 0 {
			mutationRows[finding.Seq] = struct{}{}
		}
		report.Findings = append(report.Findings, finding)
	}

	sessionQuery := `SELECT id, project, directory, started_at, ifnull(ended_at, ''), ifnull(summary, '') FROM sessions`
	sessionArgs := []any{}
	if project != "" {
		sessionQuery += ` WHERE project = ? OR id IN (
			SELECT session_id FROM observations WHERE ifnull(project, '') = ? OR (ifnull(project, '') = '' AND session_id IN (SELECT id FROM sessions WHERE project = ?))
			UNION SELECT session_id FROM user_prompts WHERE ifnull(project, '') = ? OR (ifnull(project, '') = '' AND session_id IN (SELECT id FROM sessions WHERE project = ?)))`
		sessionArgs = append(sessionArgs, project, project, project, project, project)
	}
	rows, err := db.QueryContext(ctx, sessionQuery, sessionArgs...)
	if err != nil {
		return report, err
	}
	for rows.Next() {
		var id, rowProject, directory, startedAt, endedAt, summary string
		if err := rows.Scan(&id, &rowProject, &directory, &startedAt, &endedAt, &summary); err != nil {
			rows.Close()
			return report, err
		}
		key := "session:" + id
		add(nulFinding(rowProject, "session_free_text", 0, id, nulFields(map[string]string{"directory": directory, "summary": summary}, "directory", "summary"), true, "Session directory or summary can be safely repaired."), key)
		add(nulFinding(rowProject, "session_structural", 0, id, nulFields(map[string]string{"id": id, "project": rowProject, "started_at": startedAt, "ended_at": endedAt}, "id", "project", "started_at", "ended_at"), false, "Session identifiers, project ownership, and timestamps require linked manual repair."), key)
	}
	if err := closeSQLRows(rows); err != nil {
		return report, err
	}

	obsQuery := `SELECT id, ifnull(sync_id, ''), session_id, type, title, content, ifnull(tool_name, ''), ifnull(project, ''), scope, ifnull(topic_key, ''), ifnull(last_seen_at, ''), ifnull(review_after, ''), created_at, updated_at, ifnull(deleted_at, '') FROM observations`
	obsArgs := []any{}
	if project != "" {
		obsQuery += ` WHERE ifnull(project, '') = ? OR (ifnull(project, '') = '' AND session_id IN (SELECT id FROM sessions WHERE project = ?))`
		obsArgs = append(obsArgs, project, project)
	}
	rows, err = db.QueryContext(ctx, obsQuery, obsArgs...)
	if err != nil {
		return report, err
	}
	for rows.Next() {
		var id int64
		var syncID, sessionID, typ, title, content, toolName, rowProject, scope, topicKey, lastSeenAt, reviewAfter, createdAt, updatedAt, deletedAt string
		if err := rows.Scan(&id, &syncID, &sessionID, &typ, &title, &content, &toolName, &rowProject, &scope, &topicKey, &lastSeenAt, &reviewAfter, &createdAt, &updatedAt, &deletedAt); err != nil {
			rows.Close()
			return report, err
		}
		key := fmt.Sprintf("observation:%d", id)
		add(nulFinding(rowProject, "observation_free_text", id, syncID, nulFields(map[string]string{"type": typ, "title": title, "content": content, "tool_name": toolName, "scope": scope, "topic_key": topicKey}, "type", "title", "content", "tool_name", "scope", "topic_key"), true, "Observation descriptive fields can be safely repaired."), key)
		add(nulFinding(rowProject, "observation_structural", id, syncID, nulFields(map[string]string{"sync_id": syncID, "session_id": sessionID, "project": rowProject, "last_seen_at": lastSeenAt, "review_after": reviewAfter, "created_at": createdAt, "updated_at": updatedAt, "deleted_at": deletedAt}, "sync_id", "session_id", "project", "last_seen_at", "review_after", "created_at", "updated_at", "deleted_at"), false, "Observation identifiers, project ownership, and timestamps require linked manual repair."), key)
	}
	if err := closeSQLRows(rows); err != nil {
		return report, err
	}

	promptQuery := `SELECT id, ifnull(sync_id, ''), session_id, content, ifnull(project, ''), created_at FROM user_prompts`
	promptArgs := []any{}
	if project != "" {
		promptQuery += ` WHERE ifnull(project, '') = ? OR (ifnull(project, '') = '' AND session_id IN (SELECT id FROM sessions WHERE project = ?))`
		promptArgs = append(promptArgs, project, project)
	}
	rows, err = db.QueryContext(ctx, promptQuery, promptArgs...)
	if err != nil {
		return report, err
	}
	for rows.Next() {
		var id int64
		var syncID, sessionID, content, rowProject, createdAt string
		if err := rows.Scan(&id, &syncID, &sessionID, &content, &rowProject, &createdAt); err != nil {
			rows.Close()
			return report, err
		}
		key := fmt.Sprintf("prompt:%d", id)
		add(nulFinding(rowProject, "prompt_free_text", id, syncID, nulFields(map[string]string{"content": content}, "content"), true, "Prompt content can be safely repaired."), key)
		add(nulFinding(rowProject, "prompt_structural", id, syncID, nulFields(map[string]string{"sync_id": syncID, "session_id": sessionID, "project": rowProject, "created_at": createdAt}, "sync_id", "session_id", "project", "created_at"), false, "Prompt identifiers, project ownership, and timestamps require linked manual repair."), key)
	}
	if err := closeSQLRows(rows); err != nil {
		return report, err
	}

	tombstoneQuery := `SELECT t.rowid, t.sync_id, ifnull(t.session_id, ''), ifnull(t.project, ''), t.deleted_at, ifnull(s.project, '') FROM prompt_tombstones t LEFT JOIN sessions s ON s.id = t.session_id`
	tombstoneArgs := []any{}
	if project != "" {
		tombstoneQuery += ` WHERE ifnull(t.project, '') = ? OR ((ifnull(t.project, '') = '' OR instr(ifnull(t.project, ''), char(0)) > 0) AND ifnull(s.project, '') = ?)`
		tombstoneArgs = append(tombstoneArgs, project, project)
	}
	rows, err = db.QueryContext(ctx, tombstoneQuery, tombstoneArgs...)
	if err != nil {
		return report, err
	}
	for rows.Next() {
		var rowID int64
		var syncID, sessionID, rowProject, deletedAt, sessionProject string
		if err := rows.Scan(&rowID, &syncID, &sessionID, &rowProject, &deletedAt, &sessionProject); err != nil {
			rows.Close()
			return report, err
		}
		findingProject := rowProject
		if strings.ContainsRune(findingProject, '\x00') || findingProject == "" {
			findingProject = sessionProject
		}
		if project != "" {
			findingProject = project
		}
		key := fmt.Sprintf("prompt_tombstone:%d", rowID)
		fields := nulFields(map[string]string{"sync_id": syncID, "session_id": sessionID, "project": rowProject, "deleted_at": deletedAt}, "sync_id", "session_id", "project", "deleted_at")
		add(nulFinding(findingProject, "prompt_tombstone_structural", rowID, syncID, fields, false, "Prompt tombstone identifiers, routing, references, and deletion timestamp require manual repair."), key)
	}
	if err := closeSQLRows(rows); err != nil {
		return report, err
	}

	relationProject := `coalesce(nullif(src.project, ''), src_s.project, nullif(tgt.project, ''), tgt_s.project, rel_s.project, '')`
	relationQuery := `SELECT r.id, r.sync_id, ifnull(r.source_id, ''), ifnull(r.target_id, ''), r.relation, ifnull(r.reason, ''), ifnull(r.evidence, ''), r.judgment_status, ifnull(r.marked_by_actor, ''), ifnull(r.marked_by_kind, ''), ifnull(r.marked_by_model, ''), ifnull(r.session_id, ''), r.created_at, r.updated_at, ` + relationProject + ` FROM memory_relations r LEFT JOIN observations src ON src.sync_id = r.source_id LEFT JOIN observations tgt ON tgt.sync_id = r.target_id LEFT JOIN sessions src_s ON src_s.id = src.session_id LEFT JOIN sessions tgt_s ON tgt_s.id = tgt.session_id LEFT JOIN sessions rel_s ON rel_s.id = r.session_id WHERE r.judgment_status != ?`
	relationArgs := []any{JudgmentStatusOrphaned}
	if project != "" {
		relationQuery += ` AND ` + relationProject + ` = ?`
		relationArgs = append(relationArgs, project)
	}
	rows, err = db.QueryContext(ctx, relationQuery, relationArgs...)
	if err != nil {
		return report, err
	}
	for rows.Next() {
		var id int64
		var syncID, sourceID, targetID, relation, reason, evidence, status, actor, kind, model, sessionID, createdAt, updatedAt, rowProject string
		if err := rows.Scan(&id, &syncID, &sourceID, &targetID, &relation, &reason, &evidence, &status, &actor, &kind, &model, &sessionID, &createdAt, &updatedAt, &rowProject); err != nil {
			rows.Close()
			return report, err
		}
		key := fmt.Sprintf("relation:%d", id)
		add(nulFinding(rowProject, "relation_free_text", id, syncID, nulFields(map[string]string{"reason": reason, "evidence": evidence}, "reason", "evidence"), true, "Relation reason and evidence can be safely repaired."), key)
		add(nulFinding(rowProject, "relation_structural", id, syncID, nulFields(map[string]string{"sync_id": syncID, "source_id": sourceID, "target_id": targetID, "relation": relation, "judgment_status": status, "marked_by_actor": actor, "marked_by_kind": kind, "marked_by_model": model, "session_id": sessionID, "created_at": createdAt, "updated_at": updatedAt, "project": rowProject}, "sync_id", "source_id", "target_id", "relation", "judgment_status", "marked_by_actor", "marked_by_kind", "marked_by_model", "session_id", "created_at", "updated_at", "project"), false, "Relation identifiers, provenance, status, project ownership, and timestamps require linked manual repair."), key)
	}
	if err := closeSQLRows(rows); err != nil {
		return report, err
	}

	mutationQuery := `SELECT seq, target_key, entity, entity_key, op, payload, source, project, occurred_at FROM sync_mutations WHERE target_key = ? AND acked_at IS NULL`
	mutationArgs := []any{DefaultSyncTargetKey}
	if project != "" {
		mutationQuery += ` AND project = ?`
		mutationArgs = append(mutationArgs, project)
	}
	rows, err = db.QueryContext(ctx, mutationQuery, mutationArgs...)
	if err != nil {
		return report, err
	}
	for rows.Next() {
		var mutation SyncMutation
		if err := rows.Scan(&mutation.Seq, &mutation.TargetKey, &mutation.Entity, &mutation.EntityKey, &mutation.Op, &mutation.Payload, &mutation.Source, &mutation.Project, &mutation.OccurredAt); err != nil {
			rows.Close()
			return report, err
		}
		metadata := nulFields(map[string]string{"target_key": mutation.TargetKey, "entity": mutation.Entity, "entity_key": mutation.EntityKey, "op": mutation.Op, "source": mutation.Source, "project": mutation.Project, "occurred_at": mutation.OccurredAt}, "target_key", "entity", "entity_key", "op", "source", "project", "occurred_at")
		add(NULSyncDataFinding{Project: mutation.Project, Kind: "pending_mutation_metadata", Seq: mutation.Seq, Entity: mutation.Entity, EntityKey: mutation.EntityKey, Fields: metadata, Repairable: false, Message: "Pending mutation metadata requires linked manual repair."}, "")
		payloadFields, payloadErr := syncdata.NULFieldsInMutationPayload([]byte(mutation.Payload))
		if payloadErr == nil && len(payloadFields) > 0 {
			safeFields, blockedFields := splitMutationPayloadNULFields(mutation.Entity, payloadFields)
			add(NULSyncDataFinding{Project: mutation.Project, Kind: "pending_mutation_payload", Seq: mutation.Seq, Entity: mutation.Entity, EntityKey: mutation.EntityKey, Fields: safeFields, Repairable: true, Message: "Pending mutation free-text payload fields can be safely repaired."}, "")
			add(NULSyncDataFinding{Project: mutation.Project, Kind: "pending_mutation_payload_structural", Seq: mutation.Seq, Entity: mutation.Entity, EntityKey: mutation.EntityKey, Fields: blockedFields, Repairable: false, Message: "Pending mutation identifier or structural payload fields require linked manual repair."}, "")
		}
	}
	if err := closeSQLRows(rows); err != nil {
		return report, err
	}
	report.SourceRows = len(sourceRows)
	report.PendingMutations = len(mutationRows)
	return report, nil
}

func splitMutationPayloadNULFields(entity string, fields []string) (safe, blocked []string) {
	safeByEntity := map[string]map[string]bool{
		SyncEntitySession:     {"directory": true, "summary": true},
		SyncEntityObservation: {"type": true, "title": true, "content": true, "tool_name": true, "scope": true, "topic_key": true},
		SyncEntityPrompt:      {"content": true},
		SyncEntityRelation:    {"reason": true, "evidence": true},
	}
	allowed := safeByEntity[strings.TrimSpace(entity)]
	for _, field := range fields {
		if allowed[field] {
			safe = append(safe, field)
		} else {
			blocked = append(blocked, field)
		}
	}
	return safe, blocked
}

func nulFinding(project, kind string, rowID int64, syncID string, fields []string, repairable bool, message string) NULSyncDataFinding {
	return NULSyncDataFinding{Project: project, Kind: kind, RowID: rowID, SyncID: syncID, Fields: fields, Repairable: repairable, Message: message}
}

func nulFields(values map[string]string, order ...string) []string {
	fields := make([]string, 0)
	for _, name := range order {
		if strings.ContainsRune(values[name], '\x00') {
			fields = append(fields, name)
		}
	}
	return fields
}

func closeSQLRows(rows *sql.Rows) error {
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	return rows.Close()
}

func (s *Store) applyNULFinding(ctx context.Context, conn *sql.Conn, finding NULSyncDataFinding, result *NULSyncDataRepairResult) error {
	switch finding.Kind {
	case "session_free_text":
		var directory, summary string
		if err := conn.QueryRowContext(ctx, `SELECT directory, ifnull(summary, '') FROM sessions WHERE id = ?`, finding.SyncID).Scan(&directory, &summary); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `UPDATE sessions SET directory = ?, summary = ? WHERE id = ?`, replaceNUL(directory), nullableString(replaceNUL(summary)), finding.SyncID); err != nil {
			return err
		}
		result.SessionsRepaired++
	case "observation_free_text":
		var typ, title, content, toolName, scope, topicKey string
		if err := conn.QueryRowContext(ctx, `SELECT type, title, content, ifnull(tool_name, ''), scope, ifnull(topic_key, '') FROM observations WHERE id = ?`, finding.RowID).Scan(&typ, &title, &content, &toolName, &scope, &topicKey); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `UPDATE observations SET type = ?, title = ?, content = ?, tool_name = ?, scope = ?, topic_key = ? WHERE id = ?`, replaceNUL(typ), replaceNUL(title), replaceNUL(content), nullableString(replaceNUL(toolName)), replaceNUL(scope), nullableString(replaceNUL(topicKey)), finding.RowID); err != nil {
			return err
		}
		result.ObservationsRepaired++
	case "prompt_free_text":
		var content string
		if err := conn.QueryRowContext(ctx, `SELECT content FROM user_prompts WHERE id = ?`, finding.RowID).Scan(&content); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `UPDATE user_prompts SET content = ? WHERE id = ?`, replaceNUL(content), finding.RowID); err != nil {
			return err
		}
		result.PromptsRepaired++
	case "relation_free_text":
		var reason, evidence string
		if err := conn.QueryRowContext(ctx, `SELECT ifnull(reason, ''), ifnull(evidence, '') FROM memory_relations WHERE id = ?`, finding.RowID).Scan(&reason, &evidence); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, `UPDATE memory_relations SET reason = ?, evidence = ? WHERE id = ?`, nullableString(replaceNUL(reason)), nullableString(replaceNUL(evidence)), finding.RowID); err != nil {
			return err
		}
		result.RelationsRepaired++
	case "pending_mutation_payload":
		var payload string
		if err := conn.QueryRowContext(ctx, `SELECT payload FROM sync_mutations WHERE seq = ? AND target_key = ? AND acked_at IS NULL`, finding.Seq, DefaultSyncTargetKey).Scan(&payload); err != nil {
			return err
		}
		repaired, count, err := syncdata.ReplaceNULInMutationPayload([]byte(payload))
		if err != nil {
			return err
		}
		if count > 0 {
			if _, err := conn.ExecContext(ctx, `UPDATE sync_mutations SET payload = ? WHERE seq = ? AND target_key = ? AND acked_at IS NULL`, string(repaired), finding.Seq, DefaultSyncTargetKey); err != nil {
				return err
			}
			result.PendingMutationsRepaired++
		}
	}
	return nil
}

func replaceNUL(value string) string {
	return strings.ReplaceAll(value, "\x00", "\uFFFD")
}

func verifySQLiteBackup(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("verify sqlite backup: %w", err)
	}
	if info.Size() == 0 {
		return fmt.Errorf("verify sqlite backup: backup is empty")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return fmt.Errorf("verify sqlite backup: %w", err)
	}
	defer db.Close()
	var result string
	if err := db.QueryRow(`PRAGMA quick_check`).Scan(&result); err != nil {
		return fmt.Errorf("verify sqlite backup: %w", err)
	}
	if result != "ok" {
		return fmt.Errorf("verify sqlite backup: quick_check returned %q", result)
	}
	return nil
}

type rowQuerier interface {
	Query(query string, args ...any) (*sql.Rows, error)
}

func (s *Store) listPendingProjectMutationsTxLike(q rowQuerier, project string) ([]SyncMutation, error) {
	query := `
		SELECT seq, target_key, entity, entity_key, op, payload, source, project, occurred_at, acked_at
		FROM sync_mutations
		WHERE target_key = ? AND acked_at IS NULL`
	args := []any{DefaultSyncTargetKey}
	if project != "" {
		query += ` AND project = ?`
		args = append(args, project)
	}
	query += ` ORDER BY seq ASC`
	rows, err := q.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	mutations := make([]SyncMutation, 0)
	for rows.Next() {
		var m SyncMutation
		if err := rows.Scan(&m.Seq, &m.TargetKey, &m.Entity, &m.EntityKey, &m.Op, &m.Payload, &m.Source, &m.Project, &m.OccurredAt, &m.AckedAt); err != nil {
			return nil, err
		}
		mutations = append(mutations, m)
	}
	return mutations, rows.Err()
}

// ValidateSyncMutationPayload performs pure required-field validation for sync
// payloads. It is intentionally conservative: malformed/empty/unsupported
// payloads are reported as manual blocks, while complete payloads return an
// empty validation.
func ValidateSyncMutationPayload(entity, op, payload, entityKey string) SyncMutationPayloadValidation {
	entity = strings.TrimSpace(entity)
	op = strings.TrimSpace(op)
	entityKey = strings.TrimSpace(entityKey)
	result := SyncMutationPayloadValidation{Entity: entity, Op: op, EntityKey: entityKey}
	trimmed := strings.TrimSpace(payload)
	if trimmed == "" {
		result.ReasonCode = UpgradeReasonBlockedLegacyMutationManual
		result.Message = "sync mutation payload is empty"
		return result
	}

	var body map[string]any
	if err := decodeSyncPayload([]byte(trimmed), &body); err != nil {
		result.ReasonCode = UpgradeReasonBlockedLegacyMutationManual
		result.Message = fmt.Sprintf("decode sync mutation payload: %v", err)
		return result
	}
	field := func(name string) string {
		v, ok := body[name]
		if !ok || v == nil {
			return ""
		}
		if s, ok := v.(string); ok {
			return strings.TrimSpace(s)
		}
		encoded, _ := json.Marshal(v)
		return strings.TrimSpace(string(encoded))
	}
	missing := make([]string, 0)
	require := func(name string) {
		if field(name) == "" {
			missing = append(missing, name)
		}
	}

	switch entity {
	case SyncEntitySession:
		if field("id") == "" && entityKey == "" {
			missing = append(missing, "id")
		}
		if op == SyncOpUpsert {
			require("directory")
		}
	case SyncEntityObservation:
		if field("sync_id") == "" && entityKey == "" {
			missing = append(missing, "sync_id")
		}
		if op == SyncOpUpsert {
			require("session_id")
			require("type")
			require("title")
			require("content")
			require("scope")
		}
	case SyncEntityPrompt:
		if field("sync_id") == "" && entityKey == "" {
			missing = append(missing, "sync_id")
		}
		if op == SyncOpUpsert {
			require("session_id")
			require("content")
		}
	case SyncEntityRelation:
		if op == SyncOpUpsert {
			require("sync_id")
			require("source_id")
			require("target_id")
			require("relation")
			require("judgment_status")
			require("marked_by_actor")
			require("marked_by_kind")
			require("project")
		}
	default:
		result.ReasonCode = UpgradeReasonBlockedLegacyMutationManual
		result.Message = fmt.Sprintf("unsupported sync mutation %q/%q", entity, op)
		return result
	}

	if len(missing) > 0 {
		result.MissingFields = missing
		result.ReasonCode = "sync_mutation_payload_missing_required_fields"
		result.Message = fmt.Sprintf("%s payload missing required fields: %s", entity, strings.Join(missing, ", "))
	}
	return result
}

// ReadSQLiteLockSnapshot returns SQLite lock-related PRAGMA values without
// starting an application write transaction.
func (s *Store) ReadSQLiteLockSnapshot(ctx context.Context) (SQLiteLockSnapshot, error) {
	var snapshot SQLiteLockSnapshot
	if err := s.db.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&snapshot.JournalMode); err != nil {
		return snapshot, err
	}
	if err := s.db.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&snapshot.BusyTimeoutMS); err != nil {
		return snapshot, err
	}
	if err := s.db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&snapshot.CheckpointBusy, &snapshot.CheckpointLog, &snapshot.CheckpointedFrames); err != nil {
		return snapshot, err
	}
	return snapshot, nil
}

func (s *Store) EstimateSessionProjectReclassification(actions []SessionProjectReclassification) (SessionProjectReclassificationCounts, error) {
	var counts SessionProjectReclassificationCounts
	for _, action := range normalizeSessionProjectReclassificationActions(actions) {
		var n int64
		if err := s.db.QueryRow(`SELECT count(*) FROM sessions WHERE id = ? AND project = ?`, action.SessionID, action.FromProject).Scan(&n); err != nil {
			return counts, fmt.Errorf("estimate sessions: %w", err)
		}
		counts.Sessions += n
		if err := s.db.QueryRow(`SELECT count(*) FROM observations WHERE session_id = ? AND project = ? AND deleted_at IS NULL`, action.SessionID, action.FromProject).Scan(&n); err != nil {
			return counts, fmt.Errorf("estimate observations: %w", err)
		}
		counts.Observations += n
		if err := s.db.QueryRow(`SELECT count(*) FROM user_prompts WHERE session_id = ? AND project = ?`, action.SessionID, action.FromProject).Scan(&n); err != nil {
			return counts, fmt.Errorf("estimate prompts: %w", err)
		}
		counts.Prompts += n
	}
	return counts, nil
}

func (s *Store) ApplySessionProjectReclassification(actions []SessionProjectReclassification) (SessionProjectReclassificationResult, error) {
	normalized := normalizeSessionProjectReclassificationActions(actions)
	backupPath, err := s.BackupSQLite()
	if err != nil {
		return SessionProjectReclassificationResult{}, err
	}
	var result SessionProjectReclassificationResult
	result.BackupPath = backupPath
	err = s.withTx(func(tx *sql.Tx) error {
		for _, action := range normalized {
			res, err := s.execHook(tx, `UPDATE sessions SET project = ? WHERE id = ? AND project = ?`, action.ToProject, action.SessionID, action.FromProject)
			if err != nil {
				return fmt.Errorf("reclassify session %q: %w", action.SessionID, err)
			}
			n, _ := res.RowsAffected()
			result.Counts.Sessions += n

			res, err = s.execHook(tx, `UPDATE observations SET project = ? WHERE session_id = ? AND project = ?`, action.ToProject, action.SessionID, action.FromProject)
			if err != nil {
				return fmt.Errorf("reclassify observations for session %q: %w", action.SessionID, err)
			}
			n, _ = res.RowsAffected()
			result.Counts.Observations += n

			res, err = s.execHook(tx, `UPDATE user_prompts SET project = ? WHERE session_id = ? AND project = ?`, action.ToProject, action.SessionID, action.FromProject)
			if err != nil {
				return fmt.Errorf("reclassify prompts for session %q: %w", action.SessionID, err)
			}
			n, _ = res.RowsAffected()
			result.Counts.Prompts += n
		}
		return nil
	})
	if err != nil {
		return SessionProjectReclassificationResult{}, err
	}
	return result, nil
}

func (s *Store) BackupSQLite() (string, error) {
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		return "", fmt.Errorf("acquire sqlite backup connection: %w", err)
	}
	defer conn.Close()
	return s.backupSQLiteConn(conn)
}

type sqliteOnlineBackuper interface {
	NewBackup(string) (*sqlite.Backup, error)
}

func (s *Store) backupSQLiteConn(conn *sql.Conn) (string, error) {
	backupDir := filepath.Join(s.cfg.DataDir, "backups")
	if err := os.MkdirAll(backupDir, 0700); err != nil {
		return "", fmt.Errorf("create sqlite backup dir: %w", err)
	}
	if err := os.Chmod(backupDir, 0700); err != nil {
		return "", fmt.Errorf("secure sqlite backup dir: %w", err)
	}
	path := filepath.Join(backupDir, "engram-repair-"+time.Now().UTC().Format("20060102T150405.000000000Z")+".db")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", fmt.Errorf("create private sqlite backup: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("close private sqlite backup: %w", err)
	}
	err = conn.Raw(func(driverConn any) error {
		backuper, ok := driverConn.(sqliteOnlineBackuper)
		if !ok {
			return fmt.Errorf("sqlite driver does not support online backup")
		}
		backup, err := backuper.NewBackup(path)
		if err != nil {
			return err
		}
		for more := true; more; {
			more, err = backup.Step(-1)
			if err != nil {
				_ = backup.Finish()
				return err
			}
		}
		return backup.Finish()
	})
	if err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("backup sqlite database: %w", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("secure sqlite backup: %w", err)
	}
	return path, nil
}

func normalizeSessionProjectReclassificationActions(actions []SessionProjectReclassification) []SessionProjectReclassification {
	seen := make(map[string]struct{})
	out := make([]SessionProjectReclassification, 0, len(actions))
	for _, action := range actions {
		action.SessionID = strings.TrimSpace(action.SessionID)
		action.FromProject, _ = NormalizeProject(action.FromProject)
		action.ToProject, _ = NormalizeProject(action.ToProject)
		if action.SessionID == "" || action.FromProject == "" || action.ToProject == "" || action.FromProject == action.ToProject {
			continue
		}
		key := action.SessionID + "\x00" + action.FromProject + "\x00" + action.ToProject
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, action)
	}
	return out
}
