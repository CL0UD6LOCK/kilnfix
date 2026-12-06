package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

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
