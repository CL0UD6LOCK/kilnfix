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

func newWorkflowStepHandler(db *sql.DB, run func(context.Context, string) ([]byte, int, error)) kiln.Handler {
	return func(ctx context.Context, msg *kiln.TaskMessage) error {
		var fields map[string]int64
		if err := json.Unmarshal(msg.Payload, &fields); err != nil {
			return fmt.Errorf("decode workflow payload: %w", err)
		}

		runID, step := fields["run_id"], fields["step"]
		if runID <= 0 || (step != 1 && step != 2) {
			return fmt.Errorf("invalid workflow step: run_id=%d, step=%d", runID, step)
		}

		const revision = "e08319a"
		var output []byte
		var exitCode int

		if step == 1 {
			var runErr error
			output, exitCode, runErr = run(ctx, revision)
			if runErr != nil {
				return fmt.Errorf("run experiment for run %d: %w", runID, runErr)
			}
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin step %d transaction for run %d: %w", step, runID, err)
		}
		defer tx.Rollback()

		var status string
		var leaseToken sql.NullString
		var leaseUntil sql.NullTime

		err = tx.QueryRowContext(ctx, "SELECT status,lease_token,lease_until FROM tasks WHERE id = ? FOR UPDATE", msg.ID).Scan(&status, &leaseToken, &leaseUntil)
		if err != nil {
			return fmt.Errorf("lock task %d: %w", msg.ID, err)
		}
		if status != "running" || !leaseToken.Valid || leaseToken.String != msg.LeaseToken || !leaseUntil.Valid || !leaseUntil.Time.After(time.Now().UTC()) {
			return fmt.Errorf("task %d has no valid lease", msg.ID)
		}

		result, err := tx.ExecContext(ctx,
			"UPDATE workflow_runs SET completed_step = ? WHERE id = ? AND completed_step = ?",
			step, runID, step-1,
		)
		if err != nil {
			return fmt.Errorf("complete step %d for run %d: %w", step, runID, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("check step %d update for run %d: %w", step, runID, err)
		}
		if rows == 0 {
			var completedStep int64
			err = tx.QueryRowContext(ctx, "SELECT completed_step FROM workflow_runs WHERE id = ?", runID).Scan(&completedStep)
			if err != nil {
				return fmt.Errorf("read progress for run %d: %w", runID, err)
			}
			if completedStep < step {
				return fmt.Errorf("step %d did not advance run %d", step, runID)
			}
			return nil
		}
		if step == 1 {
			_, err := tx.ExecContext(ctx,
				"INSERT INTO workflow_experiments (run_id, step, revision, exit_code, output) VALUES (?, ?, ?, ?, ?)",
				runID, step, revision, exitCode, output,
			)
			if err != nil {
				return fmt.Errorf("save experiment for run %d: %w", runID, err)
			}
			payload, err := json.Marshal(map[string]int64{"run_id": runID, "step": 2})
			if err != nil {
				return fmt.Errorf("encode step 2 payload for run %d: %w", runID, err)
			}
			_, err = tx.ExecContext(ctx, "INSERT INTO tasks (type, payload, run_at) VALUES (?,?,UTC_TIMESTAMP(3))", msg.Type, string(payload))
			if err != nil {
				return fmt.Errorf("enqueue step 2 for run %d: %w", runID, err)
			}
		}
		if !leaseUntil.Time.After(time.Now().UTC()) {
			return fmt.Errorf("task %d lease expired before commit", msg.ID)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit step %d for run %d: %w", step, runID, err)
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

type Outcome string

const (
	Reproduced    Outcome = "reproduced"
	NotReproduced Outcome = "not_reproduced"
	Inconclusive  Outcome = "inconclusive"
)

type Action string

const (
	DiagnoseBug           Action = "diagnose_bug"
	RepeatExperiment      Action = "repeat_experiment"
	PlanNewExperiment     Action = "plan_new_experiment"
	HandleExperimentError Action = "handle_experiment_error"
)

func nextAction(result Outcome, misses, limit int) Action {
	if result == Reproduced {
		return DiagnoseBug
	} else if result == NotReproduced {
		if misses < limit {
			return RepeatExperiment
		} else {
			return PlanNewExperiment
		}
	} else {
		return HandleExperimentError
	}
}
