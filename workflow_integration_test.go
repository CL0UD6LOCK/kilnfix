package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/CL0UD6LOCK/kiln"
)

func TestStartWorkflowEnqueuesFirstStep(t *testing.T) {
	dsn := os.Getenv("KILNFIX_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("KILNFIX_TEST_MYSQL_DSN is not set")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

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
