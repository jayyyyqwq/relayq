package relayq_test

import (
	"errors"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/jayyyyqwq/relayq"
)

// modelJob is what the test believes about a job.
type modelJob struct {
	state    relayq.State
	attempt  int
	max      int
	token    string // set while running
	staleTok []string
}

// TestQueueMatchesAModelUnderRandomOperations runs random sequences of queue
// operations against a plain in-memory model of what each job's state should
// be, and compares the two after every step.
func TestQueueMatchesAModelUnderRandomOperations(t *testing.T) {
	q, pool := setup(t)

	rapid.Check(t, func(rt *rapid.T) {
		if _, err := pool.Exec(ctx, `TRUNCATE relayq_jobs`); err != nil {
			rt.Fatalf("reset: %v", err)
		}
		model := map[int64]*modelJob{}

		inState := func(s relayq.State) []int64 {
			var out []int64
			for id, j := range model {
				if j.state == s {
					out = append(out, id)
				}
			}
			sort.Slice(out, func(a, b int) bool { return out[a] < out[b] })
			return out
		}
		pick := func(rt *rapid.T, s relayq.State, label string) (int64, bool) {
			ids := inState(s)
			if len(ids) == 0 {
				return 0, false
			}
			return rapid.SampledFrom(ids).Draw(rt, label), true
		}
		// Retry delays are real time; this makes every queued job ready now so
		// the model does not have to guess at clocks.
		expedite := func() {
			if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET run_at = now() WHERE state = 'queued'`); err != nil {
				rt.Fatalf("expedite: %v", err)
			}
		}
		check := func() {
			rows, err := pool.Query(ctx, `SELECT id, state, attempt FROM relayq_jobs`)
			if err != nil {
				rt.Fatalf("read: %v", err)
			}
			defer rows.Close()
			seen := 0
			for rows.Next() {
				var id int64
				var state string
				var attempt int
				if err := rows.Scan(&id, &state, &attempt); err != nil {
					rt.Fatalf("scan: %v", err)
				}
				m, ok := model[id]
				if !ok {
					rt.Fatalf("job %d exists in the database but not in the model", id)
				}
				if string(m.state) != state || m.attempt != attempt {
					rt.Fatalf("job %d: database has %s/%d, model has %s/%d", id, state, attempt, m.state, m.attempt)
				}
				seen++
			}
			if seen != len(model) {
				rt.Fatalf("database has %d jobs, model has %d", seen, len(model))
			}
		}

		rt.Repeat(map[string]func(*rapid.T){
			"enqueue": func(rt *rapid.T) {
				max := rapid.IntRange(1, 3).Draw(rt, "max")
				j, err := q.Enqueue(ctx, "k", nil, relayq.WithMaxAttempts(max))
				if err != nil {
					rt.Fatalf("enqueue: %v", err)
				}
				model[j.ID] = &modelJob{state: relayq.StateQueued, max: max}
				expedite()
			},
			"lease": func(rt *rapid.T) {
				n := rapid.IntRange(1, 4).Draw(rt, "n")
				queued := inState(relayq.StateQueued)
				want := min(n, len(queued))
				jobs, err := q.Lease(ctx, "default", "w", n, time.Minute)
				if err != nil {
					rt.Fatalf("lease: %v", err)
				}
				if len(jobs) != want {
					rt.Fatalf("leased %d jobs, model says %d were available (asked for %d)", len(jobs), want, n)
				}
				for _, j := range jobs {
					m, ok := model[j.ID]
					if !ok || m.state != relayq.StateQueued {
						rt.Fatalf("leased job %d which the model has in state %v", j.ID, m)
					}
					m.state, m.attempt, m.token = relayq.StateRunning, m.attempt+1, j.LeaseToken
				}
			},
			"complete": func(rt *rapid.T) {
				id, ok := pick(rt, relayq.StateRunning, "running job")
				if !ok {
					return
				}
				m := model[id]
				if err := q.Complete(ctx, id, m.token); err != nil {
					rt.Fatalf("complete: %v", err)
				}
				m.state, m.token = relayq.StateSucceeded, ""
			},
			"fail": func(rt *rapid.T) {
				id, ok := pick(rt, relayq.StateRunning, "running job")
				if !ok {
					return
				}
				permanent := rapid.Bool().Draw(rt, "permanent")
				m := model[id]
				got, err := q.Fail(ctx, id, m.token, errors.New("x"), permanent)
				if err != nil {
					rt.Fatalf("fail: %v", err)
				}
				want := relayq.StateQueued
				if permanent || m.attempt >= m.max {
					want = relayq.StateDead
				}
				if got != want {
					rt.Fatalf("fail returned %v, model says %v", got, want)
				}
				m.state, m.token = want, ""
				expedite()
			},
			"expire and reap": func(rt *rapid.T) {
				running := inState(relayq.StateRunning)
				if _, err := pool.Exec(ctx, `UPDATE relayq_jobs SET lease_expires_at = now() - interval '1 second' WHERE state = 'running'`); err != nil {
					rt.Fatalf("expire: %v", err)
				}
				wantRequeued, wantDead := 0, 0
				for _, id := range running {
					m := model[id]
					m.staleTok = append(m.staleTok, m.token)
					m.token = ""
					if m.attempt >= m.max {
						m.state = relayq.StateDead
						wantDead++
					} else {
						m.state = relayq.StateQueued
						wantRequeued++
					}
				}
				requeued, dead, err := q.Reap(ctx, "")
				if err != nil {
					rt.Fatalf("reap: %v", err)
				}
				if requeued != wantRequeued || dead != wantDead {
					rt.Fatalf("reap moved %d requeued %d dead, model says %d and %d", requeued, dead, wantRequeued, wantDead)
				}
				expedite()
			},
			"stale worker tries to finish": func(rt *rapid.T) {
				var stale []struct {
					id  int64
					tok string
				}
				for id, m := range model {
					for _, tok := range m.staleTok {
						stale = append(stale, struct {
							id  int64
							tok string
						}{id, tok})
					}
				}
				if len(stale) == 0 {
					return
				}
				sort.Slice(stale, func(a, b int) bool { return stale[a].tok < stale[b].tok })
				s := rapid.SampledFrom(stale).Draw(rt, "stale")
				if err := q.Complete(ctx, s.id, s.tok); !errors.Is(err, relayq.ErrLeaseLost) {
					rt.Fatalf("a stale token was accepted or failed oddly: %v", err)
				}
			},
			"retry a dead job": func(rt *rapid.T) {
				id, ok := pick(rt, relayq.StateDead, "dead job")
				if !ok {
					return
				}
				if err := q.Retry(ctx, id); err != nil {
					rt.Fatalf("retry: %v", err)
				}
				m := model[id]
				m.state, m.attempt = relayq.StateQueued, 0
				expedite()
			},
			"": func(rt *rapid.T) { check() },
		})
	})
}
