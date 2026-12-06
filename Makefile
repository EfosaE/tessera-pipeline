# Targets assume `make` is available (you already use one in credora-backend).
# Migrations use golang-migrate: https://github.com/golang-migrate/migrate
DB_URL ?= postgresql://tessera:tessera@localhost:5432/tessera?sslmode=disable

.PHONY: up down run-api run-worker test vet tidy sqlc migrate-up migrate-down todos sample

up:            ## start Postgres
	docker compose up -d postgres

down:
	docker compose down

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

test:
	go test ./... -race -count=1

vet:
	go vet ./...

tidy:
	go mod tidy

sqlc:          ## generate internal/db/sqlc from internal/db/queries
	sqlc generate

migrate-up:
	migrate -path internal/db/migrations -database "$(DB_URL)" up

migrate-down:
	migrate -path internal/db/migrations -database "$(DB_URL)" down 1

todos:         ## list every unfinished piece, grouped by milestone
	@grep -rn "TODO(M" --include=*.go --include=*.sql --include=*.yml . | sort -t'(' -k2

sample:        ## submit the sample dataset (needs the API running + M1 done)
	curl -s -F "file=@testdata/reviews.jsonl" http://localhost:8080/api/v1/datasets

migrate-create:
	@echo "Enter migration name (e.g., add_users_table, update_posts_index):"
	@read -p "> " name; \
	if [ -z "$$name" ]; then \
		echo "Error: Migration name cannot be empty"; \
		exit 1; \
	fi; \
	migrate create -ext sql -dir internal/db/migrations -seq $$name; \
	echo "Migration created successfully!"
