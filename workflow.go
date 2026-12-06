package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"time"

	"github.com/CL0UD6LOCK/kiln"
)

func startWorkflow(ctx context.Context, db *sql.DB, queue *kiln.Queue) (int64, int64, error) {
	result, err := db.ExecContext(ctx, "INSERT INTO workflow_runs (completed_step) VALUES (DEFAULT)")
	if err != nil {
		log.Fatalf("create workflow run: %v", err)
	}
	runID, err := result.LastInsertId()
	if err != nil {
		log.Fatalf("get workflow run ID: %v", err)
	}

	payload, err := json.Marshal(map[string]int64{"run_id": runID, "step": 1})
	if err != nil {
		log.Fatalf("encode workflow payload: %v", err)
	}

	msg := &kiln.TaskMessage{
		Type:    "smoke",
		Payload: payload,
	}
	enqueueCtx, cancelEnqueue := context.WithTimeout(context.Background(), 5*time.Second)
	err = queue.Enqueue(enqueueCtx, msg)
	cancelEnqueue()
	return runID, msg.ID, err
}
