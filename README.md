# Distributed Job Scheduler

A reliable distributed job scheduler with durable execution, retries, worker leases, idempotency, and leader election.

## Local Development

### Required Environment Variables

For the PostgreSQL container:

- `POSTGRES_USER`
- `POSTGRES_PASSWORD`
- `POSTGRES_DB`

For the migration container:

- `DATABASE_MIGRATION_URL`

For the Go application:

- `DATABASE_URL`

### Startup steps:

From the root:
- `cp .env.example .env`
- `docker compose up -d db`
- `docker compose run --rm migrate`
- `set -a`
- `source .env`
- `set +a`

To start the HTTP server:

- `go run ./cmd/api`

To start a worker:

- `go run ./cmd/worker`

Multiple workers can be started by running the same worker command in separate terminals.

## Database development
- Requires sqlc `v1.31.1`
- queries live inside `db/queries`
- migrations live inside `db/migrations`
- `sqlc.yaml` contains generation configuration
- Run `go tool sqlc generate` from root to generate Go methods
