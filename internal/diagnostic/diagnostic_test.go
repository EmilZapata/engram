package diagnostic

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Gentleman-Programming/engram/internal/store"
)

func newDiagnosticTestStore(t *testing.T) *store.Store {
	t.Helper()
	cfg, err := store.DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig: %v", err)
	}
	cfg.DataDir = t.TempDir()
	s, err := store.New(cfg)
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSQLiteLockContentionBranches(t *testing.T) {
	s := newDiagnosticTestStore(t)
	tests := []struct {
		name       string
		snapshot   store.SQLiteLockSnapshot
		probeErr   error
		wantStatus string
		wantReason string
	}{
		{
			name:       "healthy snapshot is ok",
			snapshot:   store.SQLiteLockSnapshot{JournalMode: "wal", BusyTimeoutMS: 5000, CheckpointBusy: 0, CheckpointLog: 2, CheckpointedFrames: 2},
			wantStatus: StatusOK,
			wantReason: CheckSQLiteLockContention + "_ok",
		},
		{
			name:       "checkpoint busy is warning",
			snapshot:   store.SQLiteLockSnapshot{JournalMode: "wal", BusyTimeoutMS: 5000, CheckpointBusy: 3, CheckpointLog: 7, CheckpointedFrames: 4},
			wantStatus: StatusWarning,
			wantReason: "sqlite_lock_contention_detected",
		},
		{
			name:       "probe failure is error",
			probeErr:   errors.New("probe unavailable"),
			wantStatus: StatusError,
			wantReason: "sqlite_lock_probe_failed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			report, err := NewRunner().RunOne(context.Background(), Scope{
				Store:   s,
				Project: "engram",
				ReadSQLiteLockSnapshot: func(context.Context) (store.SQLiteLockSnapshot, error) {
					return tc.snapshot, tc.probeErr
				},
			}, CheckSQLiteLockContention)
			if err != nil {
				t.Fatalf("RunOne: %v", err)
			}
			if report.Status != tc.wantStatus || report.Checks[0].ReasonCode != tc.wantReason {
				t.Fatalf("status=%s reason=%s report=%+v", report.Status, report.Checks[0].ReasonCode, report)
			}
		})
	}
}

func TestRegistryLookupAndOrdering(t *testing.T) {
	codes := RegisteredCodes()
	want := []string{CheckManualSessionNameProjectMismatch, CheckSessionProjectDirectoryMismatch, CheckSQLiteLockContention, CheckSyncDataNUL, CheckSyncMutationRequiredFields}
	if strings.Join(codes, ",") != strings.Join(want, ",") {
		t.Fatalf("RegisteredCodes = %v, want %v", codes, want)
	}
	if _, err := DefaultRegistry().Lookup("not_real"); err == nil {
		t.Fatal("expected invalid check error")
	}
}

func TestRunnerRollsUpBlockedFindings(t *testing.T) {
	s := newDiagnosticTestStore(t)
	runner := NewRunnerWithRegistry(NewRegistry(fakeBlockedCheck{}))
	report, err := runner.RunOne(context.Background(), Scope{Store: s, Project: "engram", Now: time.Now()}, "fake_blocked")
	if err != nil {
		t.Fatalf("RunOne: %v", err)
	}
	if report.Status != StatusBlocked || report.Summary.Blocked != 1 {
		t.Fatalf("status=%s summary=%+v", report.Status, report.Summary)
	}
	if got := report.Checks[0].Findings[0].ReasonCode; got != "fake_blocked_reason" {
		t.Fatalf("reason_code=%q", got)
	}
}

type fakeBlockedCheck struct{}

func (fakeBlockedCheck) Code() string { return "fake_blocked" }
func (fakeBlockedCheck) Run(context.Context, Scope) (CheckResult, error) {
	return resultFromFindings("fake_blocked", map[string]any{"evaluated": true}, []Finding{{CheckID: "fake_blocked", Severity: SeverityBlocking, ReasonCode: "fake_blocked_reason", Message: "blocked", Why: "test", Evidence: mustJSON(map[string]any{"ok": false}), SafeNextStep: "none"}}), nil
}

func TestSessionProjectDirectoryMismatchFinding(t *testing.T) {
	s := newDiagnosticTestStore(t)
	if err := s.CreateSession("s1", "api", "/work/web"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	report, err := NewRunner().RunOne(context.Background(), Scope{
		Store:   s,
		Project: "api",
		DetectProject: func(dir string) (DetectedProject, bool) {
			if dir == "/work/web" {
				return DetectedProject{Project: "web", Source: "test", Path: dir}, true
			}
			return DetectedProject{}, false
		},
	}, CheckSessionProjectDirectoryMismatch)
	if err != nil {
		t.Fatalf("RunOne: %v", err)
	}
	if report.Status != StatusWarning || len(report.Checks[0].Findings) != 1 {
		t.Fatalf("report=%+v", report)
	}
}

func TestRunnerRunAllHealthyEvaluatesEveryMVPCheck(t *testing.T) {
	s := newDiagnosticTestStore(t)
	if err := s.CreateSession("manual-save-engram", "engram", "/work/engram"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	report, err := NewRunner().RunAll(context.Background(), Scope{
		Store:   s,
		Project: "engram",
		ReadSQLiteLockSnapshot: func(context.Context) (store.SQLiteLockSnapshot, error) {
			return store.SQLiteLockSnapshot{JournalMode: "wal", BusyTimeoutMS: 5000, CheckpointBusy: 0}, nil
		},
	})
	if err != nil {
		t.Fatalf("RunAll: %v", err)
	}
	if report.Status != StatusOK || report.Summary.OK != 5 || len(report.Checks) != 5 {
		t.Fatalf("report=%+v", report)
	}
	for _, check := range report.Checks {
		if check.Result != StatusOK || len(check.Evidence) == 0 {
			t.Fatalf("expected ok check with evidence, got %+v", check)
		}
	}
}

func TestSyncDataNULCheckDetectsSourceAndPendingPayload(t *testing.T) {
	s := newDiagnosticTestStore(t)
	if err := s.CreateSession("nul-check-session", "nul-check-project", "/work/nul-check-project"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	id, err := s.AddObservation(store.AddObservationParams{SessionID: "nul-check-session", Type: "note", Title: "safe", Content: "safe", Project: "nul-check-project", Scope: "project"})
	if err != nil {
		t.Fatalf("AddObservation: %v", err)
	}
	if _, err := s.DB().Exec(`UPDATE observations SET content = ? WHERE id = ?`, "bad\x00source", id); err != nil {
		t.Fatalf("poison source: %v", err)
	}
	if _, err := s.DB().Exec(`UPDATE sync_mutations SET payload = ? WHERE project = ? AND entity = ?`, `{"sync_id":"obs-1","content":"bad\u0000payload"}`, "nul-check-project", store.SyncEntityObservation); err != nil {
		t.Fatalf("poison mutation: %v", err)
	}
	report, err := NewRunner().RunOne(context.Background(), Scope{Store: s, Project: "nul-check-project"}, CheckSyncDataNUL)
	if err != nil {
		t.Fatalf("RunOne: %v", err)
	}
	if report.Status != StatusBlocked || len(report.Checks[0].Findings) != 2 {
		t.Fatalf("unexpected report: %+v", report)
	}
	evidence := string(report.Checks[0].Findings[0].Evidence) + string(report.Checks[0].Findings[1].Evidence)
	if !strings.Contains(evidence, `"kind":"observation_free_text"`) || !strings.Contains(evidence, `"kind":"pending_mutation_payload"`) {
		t.Fatalf("expected source and mutation evidence, got %s", evidence)
	}
}

func TestSyncDataNULCheckDetectsPreEnrollmentRelationAndLegacySession(t *testing.T) {
	s := newDiagnosticTestStore(t)
	if err := s.CreateSession("legacy-doctor-session", "legacy-doctor-project", "/work/legacy"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sourceID, err := s.AddObservation(store.AddObservationParams{SessionID: "legacy-doctor-session", Type: "note", Title: "source", Content: "source", Project: "legacy-doctor-project", Scope: "project"})
	if err != nil {
		t.Fatalf("AddObservation source: %v", err)
	}
	targetID, err := s.AddObservation(store.AddObservationParams{SessionID: "legacy-doctor-session", Type: "note", Title: "target", Content: "target", Project: "legacy-doctor-project", Scope: "project"})
	if err != nil {
		t.Fatalf("AddObservation target: %v", err)
	}
	var sourceSyncID, targetSyncID string
	if err := s.DB().QueryRow(`SELECT sync_id FROM observations WHERE id = ?`, sourceID).Scan(&sourceSyncID); err != nil {
		t.Fatalf("source sync id: %v", err)
	}
	if err := s.DB().QueryRow(`SELECT sync_id FROM observations WHERE id = ?`, targetID).Scan(&targetSyncID); err != nil {
		t.Fatalf("target sync id: %v", err)
	}
	relation, err := s.SaveRelation(store.SaveRelationParams{SyncID: "rel-legacy-doctor", SourceID: sourceSyncID, TargetID: targetSyncID})
	if err != nil {
		t.Fatalf("SaveRelation: %v", err)
	}
	if _, err := s.DB().Exec(`UPDATE sessions SET summary = ? WHERE id = ?`, "bad\x00summary", "legacy-doctor-session"); err != nil {
		t.Fatalf("poison session: %v", err)
	}
	if _, err := s.DB().Exec(`UPDATE memory_relations SET reason = ? WHERE sync_id = ?`, "bad\x00reason", relation.SyncID); err != nil {
		t.Fatalf("poison relation: %v", err)
	}
	report, err := NewRunner().RunOne(context.Background(), Scope{Store: s, Project: "legacy-doctor-project"}, CheckSyncDataNUL)
	if err != nil {
		t.Fatalf("RunOne: %v", err)
	}
	if report.Status != StatusBlocked || len(report.Checks[0].Findings) != 2 {
		t.Fatalf("doctor reported healthy or missed exportable rows: %+v", report)
	}
	evidence := string(report.Checks[0].Findings[0].Evidence) + string(report.Checks[0].Findings[1].Evidence)
	if !strings.Contains(evidence, `"kind":"session_free_text"`) || !strings.Contains(evidence, `"kind":"relation_free_text"`) {
		t.Fatalf("expected session and relation findings, got %s", evidence)
	}
}

func TestSyncDataNULCheckBlocksTombstoneBeforeEnrollmentBackfill(t *testing.T) {
	s := newDiagnosticTestStore(t)
	if err := s.CreateSession("tombstone-doctor-session", "tombstone-doctor-project", "/work/tombstone"); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := s.DB().Exec(`INSERT INTO prompt_tombstones (sync_id, session_id, project, deleted_at) VALUES (?, ?, ?, ?)`, "prompt-tombstone", "tombstone-doctor-session", "tombstone-doctor-project", "2026-08-19\x0010:00:00"); err != nil {
		t.Fatalf("insert legacy tombstone: %v", err)
	}
	report, err := NewRunner().RunOne(context.Background(), Scope{Store: s, Project: "tombstone-doctor-project"}, CheckSyncDataNUL)
	if err != nil {
		t.Fatalf("RunOne: %v", err)
	}
	if report.Status != StatusBlocked || len(report.Checks) != 1 || len(report.Checks[0].Findings) != 1 || report.Checks[0].Findings[0].ReasonCode != "sync_data_nul_manual_repair_required" {
		t.Fatalf("doctor reported healthy or repairable: %+v", report)
	}
	plan, err := BuildRepairPlan(context.Background(), Scope{Store: s, Project: "tombstone-doctor-project"}, report, CheckSyncDataNUL, RepairModeDryRun)
	if err != nil {
		t.Fatalf("BuildRepairPlan: %v", err)
	}
	if plan.Status == "noop" || len(plan.NULReplacements) != 1 || plan.NULReplacements[0].Repairable {
		t.Fatalf("doctor repair plan hid or marked tombstone repairable: %+v", plan)
	}
	var mutationsBefore int
	if err := s.DB().QueryRow(`SELECT count(*) FROM sync_mutations`).Scan(&mutationsBefore); err != nil {
		t.Fatalf("count mutations before enrollment: %v", err)
	}
	if err := s.EnrollProject("tombstone-doctor-project"); err == nil || !strings.Contains(err.Error(), "sync data preflight") {
		t.Fatalf("expected enrollment preflight rejection, got %v", err)
	}
	if enrolled, err := s.IsProjectEnrolled("tombstone-doctor-project"); err != nil || enrolled {
		t.Fatalf("project enrollment changed: enrolled=%v err=%v", enrolled, err)
	}
	var mutations int
	if err := s.DB().QueryRow(`SELECT count(*) FROM sync_mutations`).Scan(&mutations); err != nil {
		t.Fatalf("count mutations: %v", err)
	}
	if mutations != mutationsBefore {
		t.Fatalf("backfill started before preflight: before=%d after=%d", mutationsBefore, mutations)
	}
}
