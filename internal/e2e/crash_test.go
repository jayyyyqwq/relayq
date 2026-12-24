// Package e2e runs real worker processes and kills them on purpose.
package e2e

import (
	"context"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jayyyyqwq/relayq"
	"github.com/jayyyyqwq/relayq/internal/testdb"
)

const (
	jobs     = 900
	workers  = 4
	minKills = 10
)

func buildWorker(t *testing.T) string {
	t.Helper()
	name := "testworker"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	bin := filepath.Join(t.TempDir(), name)
	if out, err := exec.Command("go", "build", "-o", bin, "./testworker").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func spawn(bin, url string) (*exec.Cmd, error) {
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), "DATABASE_URL="+url)
	return cmd, cmd.Start()
}

// TestKillingWorkersNeverLosesAJob hard-kills worker processes at random while
// they run jobs and starts replacements. Every job must still end up
// succeeded, and the test counts how many were run more than once, which is
// what at-least-once delivery costs.
func TestKillingWorkersNeverLosesAJob(t *testing.T) {
	if testing.Short() {
		t.Skip("crash test is slow")
	}
	pool, url := testdb.NewWithURL(t)
	q := relayq.New(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	if _, err := pool.Exec(ctx, `CREATE TABLE e2e_runs (
		job_id bigint NOT NULL, attempt int NOT NULL, worker text NOT NULL, started_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < jobs; i++ {
		// Kills use up attempts, so allow plenty: this test is about loss, not about giving up.
		if _, err := q.Enqueue(ctx, "record", map[string]int{"n": i}, relayq.WithMaxAttempts(100)); err != nil {
			t.Fatal(err)
		}
	}

	bin := buildWorker(t)
	var mu sync.Mutex
	procs := make([]*exec.Cmd, workers)
	for i := range procs {
		cmd, err := spawn(bin, url)
		if err != nil {
			t.Fatal(err)
		}
		procs[i] = cmd
	}
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, p := range procs {
			if p != nil {
				_ = p.Process.Kill()
				_, _ = p.Process.Wait()
			}
		}
	})

	rng := rand.New(rand.NewPCG(7, 11))
	kills := 0
	succeeded := func() int {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM relayq_jobs WHERE state = 'succeeded'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	for succeeded() < jobs {
		if ctx.Err() != nil {
			t.Fatalf("timed out with %d of %d jobs succeeded after %d kills", succeeded(), jobs, kills)
		}
		time.Sleep(time.Duration(80+rng.IntN(170)) * time.Millisecond)

		i := rng.IntN(workers)
		mu.Lock()
		_ = procs[i].Process.Kill()
		_, _ = procs[i].Process.Wait()
		kills++
		cmd, err := spawn(bin, url)
		if err != nil {
			mu.Unlock()
			t.Fatalf("could not restart a worker: %v", err)
		}
		procs[i] = cmd
		mu.Unlock()
	}

	var queued, running, dead int
	if err := pool.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE state = 'queued'),
		count(*) FILTER (WHERE state = 'running'),
		count(*) FILTER (WHERE state = 'dead') FROM relayq_jobs`).Scan(&queued, &running, &dead); err != nil {
		t.Fatal(err)
	}
	if queued != 0 || running != 0 || dead != 0 {
		t.Fatalf("after %d jobs succeeded: %d queued, %d running, %d dead", jobs, queued, running, dead)
	}

	var runs, distinct int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT job_id) FROM e2e_runs`).Scan(&runs, &distinct); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d jobs, %d worker kills, %d executions (%d jobs ran more than once)", jobs, kills, runs, runs-distinct)

	if distinct != jobs {
		t.Fatalf("%d jobs were never executed although they are marked succeeded", jobs-distinct)
	}
	if kills < minKills {
		t.Fatalf("only %d kills: the workload finished too fast to prove anything", kills)
	}
	if runs == distinct {
		// A kill lands on a job in flight with overwhelming probability. If none
		// was ever re-run, the recovery path was never exercised.
		t.Fatal("no job was run twice, so lease expiry and reclaiming were never exercised")
	}

	// Every attempt recorded by a handler start must match an attempt the queue counted.
	var overcount int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM (SELECT r.job_id FROM e2e_runs r JOIN relayq_jobs j ON j.id = r.job_id
		   GROUP BY r.job_id, j.attempt HAVING count(*) > j.attempt) x`).Scan(&overcount); err != nil {
		t.Fatal(err)
	}
	if overcount != 0 {
		t.Fatalf("%d jobs were executed more times than the queue counted attempts", overcount)
	}
}
