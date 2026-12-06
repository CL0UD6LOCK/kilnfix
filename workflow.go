package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/CL0UD6LOCK/kiln"
)

func startWorkflow(ctx context.Context, db *sql.DB, queue *kiln.Queue) (int64, int64, error) {
	result, err := db.ExecContext(ctx, "INSERT INTO workflow_runs (completed_step) VALUES (DEFAULT)")
	if err != nil {
		return 0, 0, fmt.Errorf("create workflow run: %w", err)
	}
	runID, err := result.LastInsertId()
	if err != nil {
		return 0, 0, fmt.Errorf("get workflow run: %w", err)
	}

	payload, err := json.Marshal(map[string]int64{"run_id": runID, "step": 1})
	if err != nil {
		return 0, 0, fmt.Errorf("encode workflow payload: %w", err)
	}

	msg := &kiln.TaskMessage{
		Type:    "smoke",
		Payload: payload,
	}
	err = queue.Enqueue(ctx, msg)
	if err != nil {
		return 0, 0, fmt.Errorf("create workflow run: %w", err)
	}
	return runID, msg.ID, nil
}

func newWorkflowStepHandler(db *sql.DB) kiln.Handler {
	return func(ctx context.Context, msg *kiln.TaskMessage) error {
		var fields map[string]int64
		if err := json.Unmarshal(msg.Payload, &fields); err != nil {
			return fmt.Errorf("decode workflow payload: %w", err)
		}

		runID, step := fields["run_id"], fields["step"]
		if runID <= 0 || step != 1 {
			return fmt.Errorf("invalid first step: run_id=%d, step=%d", runID, step)
		}

		result, err := db.ExecContext(ctx,
			"UPDATE workflow_runs SET completed_step = 1 WHERE id = ? AND completed_step = 0",
			runID,
		)
		if err != nil {
			return fmt.Errorf("complete step 1 for run %d: %w", runID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("check step 1 update for run %d: %w", runID, err)
		}
		if rows == 1 {
			return nil
		}

		var completedStep int
		err = db.QueryRowContext(ctx,
			"SELECT completed_step FROM workflow_runs WHERE id = ?", runID,
		).Scan(&completedStep)
		if err != nil {
			return fmt.Errorf("read progress for run %d: %w", runID, err)
		}
		if completedStep < 1 {
			return fmt.Errorf("step 1 did not advance run %d", runID)
		}
		return nil
	}
}

func waitForTask(ctx context.Context, db *sql.DB, taskID int64) error {
	for {
		var status string
		err := db.QueryRowContext(ctx, "SELECT status FROM tasks WHERE id = ?", taskID).Scan(&status)
		if err != nil {
			return fmt.Errorf("query task %d status: %w", taskID, err)
		}
		switch status {
		case "succeeded":
			return nil
		case "failed":
			return fmt.Errorf("task %d failed", taskID)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for task %d: %w", taskID, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
