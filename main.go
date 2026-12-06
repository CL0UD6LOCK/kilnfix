package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/CL0UD6LOCK/kiln"

	_ "github.com/go-sql-driver/mysql"
)

func main() {
	fmt.Println("kiln-agent")
	dsn := os.Getenv("KILN_AGENT_MYSQL_DSN")
	if dsn == "" {
		log.Fatalf("KILN_AGENT_MYSQL_DSN is required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Fatal("KILN_AGENT_MYSQL open failed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = db.PingContext(ctx)
	cancel() //释放withtimeout的超时计时器

	if err != nil {
		log.Fatalf("ping MySQL: %v", err)
	}
	handler := func(_ context.Context, msg *kiln.TaskMessage) error {
		fmt.Println("task ID: ", msg.ID)
		return nil
	}

	queue := kiln.NewMySQL(db, handler, 1, 100*time.Millisecond)
	queue.Start()
	defer queue.Shutdown()

	createCtx, cancelCreate := context.WithTimeout(context.Background(), 5*time.Second)
	result, err := db.ExecContext(createCtx, "INSERT INTO workflow_runs (completed_step) VALUES (DEFAULT)")
	cancelCreate()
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
	if err != nil {
		log.Fatalf("enqueue error: %v", err)
	}
	fmt.Printf("ID: %d\n", msg.ID)

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	for {
		var status string
		err := db.QueryRowContext(waitCtx, "SELECT status FROM tasks WHERE id = ?", msg.ID).Scan(&status)
		if err != nil {
			log.Fatalf("queryrowcontext error: %v", err)
		}
		if status == "succeeded" {
			cancelWait()
			break
		}
		if status == "failed" {
			log.Fatalf("id %d failed", msg.ID)
		}
		select {
		case <-waitCtx.Done():
			log.Fatalf("wait for task %d: %v", msg.ID, waitCtx.Err())
		case <-time.After(100 * time.Millisecond):

		}
	}

}
