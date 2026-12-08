# One-word entry points. Docker targets need only Docker; the others need
# Python 3.12+ (pip install -r requirements-dev.txt) and, for integration
# tests, a Postgres reachable at TEST_ADMIN_DSN.
.PHONY: up down seed demo dod dod-chaos test test-docker test-unit lint audit bench

up:          ## start postgres + payment mock + app1 (:8001) + app2 (:8002)
	docker compose up -d --build --wait

down:        ## stop everything and delete the database volume
	docker compose down -v

seed:        ## load the flash-sale dataset (5 warehouses, 200 stores, 50 SKUs, ~1,200 units)
	docker compose --profile harness run --rm harness python -m harness.generate_data --load

demo: seed   ## one reservation + its allocation explanation
	@curl -s -X POST localhost:8001/reservations -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
	  -d '{"lines":[{"sku":"FS-001","qty":1},{"sku":"FS-002","qty":2}],"ship_to":{"lat":19.07,"lon":72.88}}'; echo

dod:         ## full acceptance run without chaos (~6 min)
	docker compose --profile harness run --rm harness python -m harness.run_dod

dod-chaos:   ## full acceptance run with kill -9 of app1 mid-run (~6–7 min)
	scripts/dod_docker.sh

test:        ## all tests (unit + integration with two real replicas)
	pytest -q

test-docker: up  ## all 63 tests inside the harness container (needs only Docker)
	docker compose --profile harness run --rm harness pytest -q -p no:cacheprovider

test-unit:   ## fast tests, no database needed
	pytest -q -m "not integration"

lint:
	ruff check app harness tests

audit:       ## known-vulnerability scan of runtime dependencies
	pip-audit -r requirements.txt

bench:       ## allocation vs greedy, and hot-SKU sharding throughput
	python -m harness.alloc_bench
	python -m harness.hot_sku_bench
