package main

import (
	"context"
	"database/sql"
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

	startCtx, cancelStart := context.WithTimeout(context.Background(), 5*time.Second)
	runID, taskID, err := startWorkflow(startCtx, db, queue)
	cancelStart()
	if err != nil {
		log.Fatalf(err.Error())
	}
	fmt.Printf("run ID: %d, task ID: %d\n", runID, taskID)

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	for {
		var status string
		err := db.QueryRowContext(waitCtx, "SELECT status FROM tasks WHERE id = ?", taskID).Scan(&status)
		if err != nil {
			log.Fatalf("queryrowcontext error: %v", err)
		}
		if status == "succeeded" {
			cancelWait()
			break
		}
		if status == "failed" {
			log.Fatalf("id %d failed", taskID)
		}
		select {
		case <-waitCtx.Done():
			log.Fatalf("wait for task %d: %v", taskID, waitCtx.Err())
		case <-time.After(100 * time.Millisecond):

		}
	}

}
