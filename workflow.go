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

func handleWorkflowStep(_ context.Context, msg *kiln.TaskMessage) error {
	fmt.Println("task ID: ", msg.ID)
	return nil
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
