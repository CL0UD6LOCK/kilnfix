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
	queue := kiln.NewMySQL(db, newWorkflowStepHandler(db, runExperiment(ctx, "e08319a")), 1, 100*time.Millisecond)
	queue.Start()
	defer queue.Shutdown()

	startCtx, cancelStart := context.WithTimeout(context.Background(), 5*time.Second)
	runID, taskID, err := startWorkflow(startCtx, db, queue)
	cancelStart()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("run ID: %d, task ID: %d\n", runID, taskID)

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	err = waitForTask(waitCtx, db, taskID)
	cancelWait()
	if err != nil {
		log.Fatal(err)
	}
}
