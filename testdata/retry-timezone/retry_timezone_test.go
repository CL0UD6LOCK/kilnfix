package mysql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/CL0UD6LOCK/kiln/internal/base"
	mysqldriver "github.com/go-sql-driver/mysql"
)

func TestRetryUsesUTC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db := openRetryTestDB(t, ctx)
	store := NewStore(db)

	msg := &base.TaskMessage{Type: "retry-timezone", Payload: []byte(`{}`)}
	if err := store.Enqueue(ctx, msg); err != nil {
		t.Fatal(err)
	}
	first, err := store.Claim(ctx)
	if err != nil {
		t.Fatalf("claim original task: %v", err)
	}
	if first.ID != msg.ID {
		t.Fatalf("claimed task %d, want %d", first.ID, msg.ID)
	}

	beforeFailure := time.Now().UTC()
	if err := store.MarkFailed(ctx, msg.ID, "simulate first attempt failure"); err != nil {
		t.Fatalf("mark attempt failed: %v", err)
	}
	afterFailure := time.Now().UTC()

	var status, sessionZone string
	var attempts int
	var runAt time.Time
	err = db.QueryRowContext(ctx, `SELECT status, attempts, run_at, @@session.time_zone FROM tasks WHERE id = ?`, msg.ID).
		Scan(&status, &attempts, &runAt, &sessionZone)
	if err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 1 || sessionZone != "+08:00" {
		t.Fatalf("unexpected retry setup: status=%s attempts=%d time_zone=%s", status, attempts, sessionZone)
	}
	t.Logf("pending retry: time_zone=%s attempts=%d go_utc=%s run_at=%s delay=%s",
		sessionZone, attempts, afterFailure.Format(time.RFC3339Nano), runAt.Format(time.RFC3339Nano), runAt.Sub(afterFailure).Round(time.Millisecond))

	const retryDelay = 2 * time.Second // Kiln schedules the first retry with 2^attempts.
	timer := time.NewTimer(time.Until(afterFailure.Add(retryDelay + 100*time.Millisecond)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-timer.C:
	}
	second, err := store.Claim(ctx)
	if err != nil {
		t.Fatalf("claim retry after the expected %s backoff: %v", retryDelay, err)
	}
	if second.ID != msg.ID {
		t.Fatalf("claimed retry task %d, want %d", second.ID, msg.ID)
	}
	if runAt.Before(beforeFailure.Add(retryDelay-time.Millisecond)) || runAt.After(afterFailure.Add(retryDelay+time.Millisecond)) {
		t.Fatalf("run_at %s is outside the expected UTC backoff window", runAt)
	}
}

func openRetryTestDB(t *testing.T, ctx context.Context) *sql.DB {
	t.Helper()
	dsn := os.Getenv("KILNFIX_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Fatal("KILNFIX_TEST_MYSQL_DSN is required")
	}
	config, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("invalid test DSN: %v", err)
	}
	config.DBName = ""
	config.ParseTime = true
	config.Loc = time.UTC
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	config.Params["time_zone"] = "'+08:00'"

	admin, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	name := "kiln_retry_tz_" + rand.Text()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE `"+name+"`"); err != nil {
		t.Fatalf("create isolated test database: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(cleanupCtx, "DROP DATABASE `"+name+"`"); err != nil {
			t.Errorf("drop isolated test database: %v", err)
		}
	})

	config.DBName = name
	db, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	migration, err := os.ReadFile("../../migrations/001_create_tasks.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(migration)); err != nil {
		t.Fatalf("apply Kiln schema: %v", err)
	}
	return db
}
