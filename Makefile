# URL shortener + distributed rate limiter -- common tasks.
#
# The benchmark targets wrap the clean-state protocol from docs/BENCHMARKS.md:
#   docker compose down -v  ->  up -d --build  ->  wait for /readyz  ->  k6 run
# They need Docker and k6 on the host. `make test` and `make lint` need Go.

COMPOSE ?= docker compose
K6 ?= k6
BASE_URL ?= http://localhost:8080

.PHONY: env up down ps logs test test-live-redis test-race lint smoke wait benchmark-stable benchmark-stress

## env: create .env from .env.example if it does not exist yet
env:
	@if [ ! -f .env ]; then cp .env.example .env; echo "created .env from .env.example -- edit the change-me values before exposing this stack"; fi

## up: build and start the full stack (NGINX :8080, 3 API replicas, Redis, 3 Postgres shards)
up: env
	$(COMPOSE) up -d --build

## down: stop the stack and delete volumes (clean state)
down:
	$(COMPOSE) down -v --remove-orphans

## ps: show container state and health
ps:
	$(COMPOSE) ps

## logs: follow logs for all services (JSON logs from the API)
logs:
	$(COMPOSE) logs -f --tail=100

## test: hermetic unit/concurrency tests; live Redis/Postgres tests skip unless env vars are set
test:
	go test -count=1 ./...

## test-race: race detector (requires a C toolchain / cgo)
test-race:
	go test -race -count=1 ./...

## test-live-redis: real Lua scripts against Redis 7 (REDIS_TEST_ADDR=host:port)
test-live-redis:
	REDIS_TEST_ADDR=$${REDIS_TEST_ADDR:-127.0.0.1:6379} go test -race -count=1 -v -run TestLive ./internal/limiter/

## lint: go vet + golangci-lint (install golangci-lint separately)
lint:
	go vet ./...
	golangci-lint run ./...

## wait: block until GET /readyz returns 200
wait:
	bash scripts/wait-for-stack.sh

## smoke: 500 rps x 20s redirect smoke gate against a running stack
smoke:
	BASE_URL=$(BASE_URL) $(K6) run loadtest/smoke.js

## benchmark-stable: clean state + 3,000 rps x 60s stable gate (record results in docs/BENCHMARKS.md)
benchmark-stable:
	$(COMPOSE) down -v --remove-orphans
	$(COMPOSE) up -d --build
	BASE_URL=$(BASE_URL) bash scripts/wait-for-stack.sh
	BASE_URL=$(BASE_URL) $(K6) run loadtest/stable.js

## benchmark-stress: clean state + stepped 5k / 7.5k / 10k rps stress run
benchmark-stress:
	$(COMPOSE) down -v --remove-orphans
	$(COMPOSE) up -d --build
	BASE_URL=$(BASE_URL) bash scripts/wait-for-stack.sh
	BASE_URL=$(BASE_URL) $(K6) run loadtest/stress.js
