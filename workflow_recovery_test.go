package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CL0UD6LOCK/kiln"
)

func TestReclaimAfterExperimentCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db := openIsolatedWorkflowTestDB(t, ctx)

	var calls atomic.Int32
	handle := newWorkflowStepHandler(db, func(context.Context, string) ([]byte, int, error) {
		if calls.Add(1) == 1 {
			return []byte("original failure"), 1, nil
		}
		return []byte("different result on replay"), 0, nil
	})

	// Stop A after the workflow transaction commits but before Kiln can acknowledge it.
	committed := make(chan error, 1)
	a := kiln.NewMySQL(db, func(taskCtx context.Context, msg *kiln.TaskMessage) error {
		err := handle(taskCtx, msg)
		committed <- err
		<-taskCtx.Done()
		return err
	}, 1, 50*time.Millisecond)
	runID, firstID, err := startWorkflow(ctx, db, a)
	if err != nil {
		t.Fatal(err)
	}
	a.Start()
	select {
	case err = <-committed:
	case <-ctx.Done():
		err = ctx.Err()
	}
	a.Shutdown()
	if err != nil {
		t.Fatal(err)
	}

	// Accelerate lease expiry. B still has to claim the task through Kiln.
	res, err := db.ExecContext(ctx, `UPDATE tasks SET lease_until = UTC_TIMESTAMP(3) - INTERVAL 1 SECOND
		WHERE id = ? AND status = 'running'`, firstID)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("expire unacknowledged task: affected %d rows, want 1, err=%v", n, err)
	}
	b := kiln.NewMySQL(db, handle, 1, 50*time.Millisecond)
	b.Start()
	t.Cleanup(b.Shutdown)
	if err := waitForTask(ctx, db, firstID); err != nil {
		t.Fatal(err)
	}

	var experiments, nextTasks int
	var output string
	err = db.QueryRowContext(ctx, `SELECT COUNT(*), MAX(output) FROM workflow_experiments
		WHERE run_id = ? AND step = 1`, runID).Scan(&experiments, &output)
	if err != nil {
		t.Fatal(err)
	}
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks
		WHERE JSON_EXTRACT(payload, '$.run_id') = ? AND JSON_EXTRACT(payload, '$.step') = 2`, runID).Scan(&nextTasks)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("experiment calls=%d, saved experiments=%d, step 2 tasks=%d, output=%q", calls.Load(), experiments, nextTasks, output)
	if experiments != 1 || output != "original failure" || nextTasks != 1 {
		t.Fatal("reclaim must preserve the original experiment and enqueue step 2 only once")
	}
}
