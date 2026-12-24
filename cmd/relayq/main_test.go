package main

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/jayyyyqwq/relayq"
	"github.com/jayyyyqwq/relayq/internal/testdb"
)

func cli(t *testing.T, url string, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := run(context.Background(), args, url, &out, &errOut)
	return out.String(), err
}

func TestUsageErrorsNeedNoDatabase(t *testing.T) {
	if _, err := cli(t, ""); err == nil {
		t.Error("no command should fail")
	}
	if _, err := cli(t, "", "bogus"); err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Errorf("unknown command: %v", err)
	}
	if _, err := cli(t, "", "stats"); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("missing database url: %v", err)
	}
}

func TestEnqueueStatsRetryPurge(t *testing.T) {
	_, url := testdb.NewWithURL(t)

	out, err := cli(t, url, "enqueue", "echo", `{"hello":"world"}`, "-priority", "5", "-max-attempts=1")
	if err != nil || !strings.Contains(out, "enqueued job") {
		t.Fatalf("enqueue: %q %v", out, err)
	}
	if _, err := cli(t, url, "enqueue", "echo", "not json"); err == nil {
		t.Error("an invalid payload should be rejected")
	}
	if _, err := cli(t, url, "enqueue", "later", "-delay", "1h", "-queue", "slow"); err != nil {
		t.Fatalf("delayed enqueue: %v", err)
	}

	out, err = cli(t, url, "stats")
	if err != nil || !strings.Contains(out, "default") || !strings.Contains(out, "slow") {
		t.Fatalf("stats: %q %v", out, err)
	}

	// Kill the first job so retry and purge have something to act on.
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	q := relayq.New(pool)
	jobs, err := q.Lease(context.Background(), "default", "w", 1, time.Minute)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("lease: %v", err)
	}
	if _, err := q.Fail(context.Background(), jobs[0].ID, jobs[0].LeaseToken, nil, true); err != nil {
		t.Fatal(err)
	}

	id := strconv.FormatInt(jobs[0].ID, 10)
	if out, err := cli(t, url, "retry", id); err != nil || !strings.Contains(out, "queued again") {
		t.Fatalf("retry: %q %v", out, err)
	}
	if _, err := cli(t, url, "retry", id); err == nil {
		t.Error("retrying a job that is not dead should fail")
	}
	if _, err := cli(t, url, "retry", "abc"); err == nil {
		t.Error("a non-numeric id should fail")
	}
	if out, err := cli(t, url, "purge", "1h"); err != nil || !strings.Contains(out, "deleted 0") {
		t.Fatalf("purge: %q %v", out, err)
	}
	if _, err := cli(t, url, "purge", "soon"); err == nil {
		t.Error("a bad duration should fail")
	}
}

func TestPayloadsThatStartWithADashSurvive(t *testing.T) {
	_, url := testdb.NewWithURL(t)
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	for _, args := range [][]string{
		{"enqueue", "k", "--", "-5"},
		{"enqueue", "k", "-5"},
		{"enqueue", "k", "-priority", "2", "--", "-7"},
	} {
		if _, err := cli(t, url, args...); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}
	rows, err := pool.Query(context.Background(), `SELECT payload::text FROM relayq_jobs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		got = append(got, p)
	}
	if len(got) != 3 || got[0] != "-5" || got[1] != "-5" || got[2] != "-7" {
		t.Fatalf("payloads were lost or changed: %v", got)
	}
}

func TestStatsDoesNotCreateTables(t *testing.T) {
	base := testdb.URL(t)
	admin, err := pgxpool.New(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := fmt.Sprintf("cli_empty_%d", time.Now().UnixNano()) // unique, so a leftover cannot collide
	if _, err := admin.Exec(context.Background(), `CREATE SCHEMA `+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`) })
	empty := base + "&search_path=" + schema
	if !strings.Contains(base, "?") {
		empty = base + "?search_path=" + schema
	}

	for _, cmd := range [][]string{{"stats"}, {"retry", "1"}, {"purge", "1h"}} {
		_, err := cli(t, empty, cmd...)
		if err == nil || !strings.Contains(err.Error(), "relayq migrate") {
			t.Errorf("%v on an empty database: want a hint to run migrate, got %v", cmd, err)
		}
	}
	var table *string
	if err := admin.QueryRow(context.Background(), `SELECT to_regclass('`+schema+`.relayq_jobs')::text`).Scan(&table); err != nil {
		t.Fatal(err)
	}
	if table != nil {
		t.Fatal("a read-only command created the relayq tables")
	}
}

func TestSplitArgsAllowsFlagsAfterPositionals(t *testing.T) {
	pos, flags := splitArgs([]string{"kind", `{"a":1}`, "-priority", "3", "-queue=x", "-dead"})
	if len(pos) != 2 || pos[0] != "kind" {
		t.Fatalf("positional: %v", pos)
	}
	if len(flags) != 4 || flags[0] != "-priority" || flags[1] != "3" || flags[2] != "-queue=x" || flags[3] != "-dead" {
		t.Fatalf("flags: %v", flags)
	}
}
