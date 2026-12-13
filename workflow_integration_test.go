package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/CL0UD6LOCK/kiln"
	"github.com/go-sql-driver/mysql"
)

func TestStartWorkflowEnqueuesFirstStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := openIsolatedWorkflowTestDB(t, ctx)

	queue := kiln.NewMySQL(db, nil, 1, 100*time.Millisecond)
	runID, taskID, err := startWorkflow(ctx, db, queue)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("run ID: %d, task ID: %d", runID, taskID)

	var completedStep int
	err = db.QueryRowContext(ctx, "SELECT completed_step FROM workflow_runs WHERE id = ?", runID).Scan(&completedStep)
	if err != nil {
		t.Fatal(err)
	}
	if completedStep != 0 {
		t.Fatalf("completed_step = %d, want 0", completedStep)
	}

	var status string
	var payload []byte
	err = db.QueryRowContext(ctx, "SELECT status, payload FROM tasks WHERE id = ?", taskID).Scan(&status, &payload)
	if err != nil {
		t.Fatal(err)
	}

	var fields map[string]int64
	if err := json.Unmarshal(payload, &fields); err != nil {
		t.Fatal(err)
	}
	if status != "pending" {
		t.Fatalf("task status = %q, want pending", status)
	}
	if fields["run_id"] != runID {
		t.Fatalf("payload run_id = %d, want %d", fields["run_id"], runID)
	}
	if fields["step"] != 1 {
		t.Fatalf("payload step = %d, want 1", fields["step"])
	}
}

func TestWorkerCompletesFirstStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := openIsolatedWorkflowTestDB(t, ctx)

	queue := kiln.NewMySQL(db, newWorkflowStepHandler(db, fakeRunExperiment), 1, 100*time.Millisecond)
	runID, taskID, err := startWorkflow(ctx, db, queue)
	if err != nil {
		t.Fatal(err)
	}
	queue.Start()
	t.Cleanup(queue.Shutdown)
	if err := waitForTask(ctx, db, taskID); err != nil {
		t.Fatal(err)
	}

	var completedStep int
	err = db.QueryRowContext(ctx, "SELECT completed_step FROM workflow_runs WHERE id = ?", runID).Scan(&completedStep)
	if err != nil {
		t.Fatal(err)
	}
	if completedStep < 1 {
		t.Fatalf("run %d completed_step = %d, want at least 1 after task %d succeeded", runID, completedStep, taskID)
	}
	var revision string
	var exitCode int
	var output []byte
	err = db.QueryRowContext(ctx, "SELECT revision,exit_code,output FROM workflow_experiments WHERE run_id = ? AND step = ?", runID, 1).Scan(&revision, &exitCode, &output)
	if err != nil {
		t.Fatal(err)
	}
	if revision != "e08319a" {
		t.Errorf("run %d step 1 revision = %q, want e08319a", runID, revision)
	}
	if exitCode != 1 {
		t.Errorf("run %d step 1 exit_code = %d, want 1", runID, exitCode)
	}
	if string(output) != "no task available" {
		t.Errorf("run %d step 1 output = %q, want %q", runID, output, "no task available")
	}
}

func openIsolatedWorkflowTestDB(t *testing.T, ctx context.Context) *sql.DB {
	t.Helper()
	dsn := os.Getenv("KILNFIX_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("KILNFIX_TEST_MYSQL_DSN is not set")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("parse test DSN: %v", err)
	}
	config.DBName = ""
	admin, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })

	name := "kilnfix_test_" + rand.Text()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE `"+name+"`"); err != nil {
		t.Fatalf("create isolated test database: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(cleanupCtx, "DROP DATABASE `"+name+"`"); err != nil {
			t.Errorf("drop isolated test database %s: %v", name, err)
		}
	})

	config.DBName = name
	db, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, path := range []string{
		"migrations/000_create_kiln_tasks.sql",
		"migrations/001_create_workflow_runs.sql",
		"migrations/002_create_workflow_experiments.sql",
	} {
		migration, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, string(migration)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
	}
	return db
}

func TestWorkerEnqueueSecondStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := openIsolatedWorkflowTestDB(t, ctx)

	queue := kiln.NewMySQL(db, newWorkflowStepHandler(db, fakeRunExperiment), 1, 100*time.Millisecond)
	runID, taskID, err := startWorkflow(ctx, db, queue)
	if err != nil {
		t.Fatal(err)
	}
	queue.Start()
	t.Cleanup(queue.Shutdown)
	if err := waitForTask(ctx, db, taskID); err != nil {
		t.Fatal(err)
	}
	var count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tasks WHERE JSON_EXTRACT(payload, '$.run_id') = ? AND JSON_EXTRACT(payload, '$.step') = 2", runID).Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("count: %d, want 1", count)
	}
}

func TestWorkerResumesSecondStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db := openIsolatedWorkflowTestDB(t, ctx)

	handler := newWorkflowStepHandler(db, fakeRunExperiment)
	queue := kiln.NewMySQL(db, handler, 1, 100*time.Millisecond)
	runID, firstID, err := startWorkflow(ctx, db, queue)
	if err != nil {
		t.Fatal(err)
	}

	const token = "test-first-lease"
	_, err = db.ExecContext(ctx, `UPDATE tasks SET status = 'running', lease_token = ?, lease_until = UTC_TIMESTAMP(3) + INTERVAL 30 SECOND WHERE id = ?`, token, firstID)
	if err != nil {
		t.Fatal(err)
	}

	first := kiln.TaskMessage{ID: firstID, LeaseToken: token}
	if err := db.QueryRowContext(ctx, "SELECT type, payload FROM tasks WHERE id = ?", firstID).Scan(&first.Type, &first.Payload); err != nil {
		t.Fatal(err)
	}
	if err := handler(ctx, &first); err != nil {
		t.Fatal(err)
	}

	var secondID int64
	var status string
	err = db.QueryRowContext(ctx, `SELECT id, status FROM tasks WHERE JSON_EXTRACT(payload, '$.run_id') = ? AND JSON_EXTRACT(payload, '$.step') = 2`, runID).Scan(&secondID, &status)
	if err != nil {
		t.Fatal(err)
	}
	if status != "pending" {
		t.Fatalf("step 2 status = %q, want pending", status)
	}

	queue.Start()
	t.Cleanup(queue.Shutdown)
	if err := waitForTask(ctx, db, secondID); err != nil {
		t.Fatal(err)
	}

	var completedStep int
	err = db.QueryRowContext(ctx, "SELECT completed_step FROM workflow_runs WHERE id = ?", runID).Scan(&completedStep)
	if err != nil {
		t.Fatal(err)
	}
	if completedStep != 2 {
		t.Fatalf("completed_step = %d, want 2", completedStep)
	}
}

func fakeRunExperiment(_ context.Context, _ string) ([]byte, int, error) {
	return []byte("no task available"), 1, nil
}
