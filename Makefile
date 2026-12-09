up:
	docker compose up --build

# the 02:00 closer would race tests that use fixed past dates, so tests run with it off
test:
	docker compose down -v
	AUTO_CLOSE=0 docker compose up -d --build
	docker compose --profile test run --rm --build tests

# snapshot benchmark in a throwaway database: make bench ARGS="--n 1000000 --tail 50000"
bench:
	docker compose --profile test run --rm --build --entrypoint python tests -m harness.bench $(ARGS)

# everything hostile at once, then PASS/FAIL per check: make chaos ARGS="--n 20000 --stores 60"
chaos:
	docker compose down -v
	AUTO_CLOSE=0 docker compose up -d --build
	docker compose --profile harness run --rm --build chaos $(ARGS)

# traffic to watch on http://localhost:8080/live (stack must be up): make demo ARGS="--rate 6"
demo:
	docker compose --profile harness run --rm --entrypoint python chaos -m harness.demo $(ARGS)

down:
	docker compose down -v
