# Contributing

1. `./scripts/setup.sh`
2. Start Postgres: `docker compose up -d --wait postgres`
3. Make the change and add a test next to it.
4. `./scripts/run.sh` runs vet and the tests, then starts a demo worker.
5. Open a pull request. Commit messages use `feat:`, `fix:`, `docs:`,
   `test:`, `refactor:` or `chore:`.

Rules that keep the queue honest:

- A rule about what a job may be or how it may change goes in the schema, with
  a test that writes SQL directly and proves the database refuses the violation.
- Schema changes are new files in `migrations/`, never edits to an applied one.
- A change to behaviour the README claims needs a test or a benchmark in the
  same pull request.
- Architecture decisions go in `docs/adr/`.
