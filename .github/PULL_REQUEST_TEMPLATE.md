## What changed and why

## Checks

- [ ] `gofmt -l .` prints nothing
- [ ] `go vet ./...` is clean
- [ ] `go test -race ./...` passes against a real Postgres
- [ ] New behaviour has a test, and a new rule has a test that bypasses the Go code
