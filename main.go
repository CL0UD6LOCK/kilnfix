package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"time"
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
	cancel()

	if err != nil {
		log.Fatal("ping MySQL: %v", err)
	}
}
