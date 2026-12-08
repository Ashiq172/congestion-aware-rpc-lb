SHELL := /bin/bash
POLICY ?= ewma-p2c
SCENARIO ?= overload
OUT ?= results/run-$(shell date +%Y%m%d-%H%M%S)
.PHONY: help proto build lint run-local stop-local test-offline smoke-test benchmark experiment analyze clean
help: ## list targets
	@grep -E '^[a-zA-Z_-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'
proto: ## regenerate gen/proto from api/proto/backend.proto
	@PATH="$$PATH:$$(go env GOPATH)/bin" protoc -I api/proto --go_out=gen/proto/backend --go_opt=paths=source_relative --go-grpc_out=gen/proto/backend --go-grpc_opt=paths=source_relative api/proto/backend.proto
build: ## build bin/rpclb and proxy/backend/loadgen symlinks
	@mkdir -p bin && go build -trimpath -o bin/rpclb ./cmd/rpclb && ln -sf rpclb bin/proxy && ln -sf rpclb bin/backend && ln -sf rpclb bin/loadgen
run-local: build ## start 3 backends + proxy in background (POLICY=...)
	@set -euo pipefail; $(MAKE) stop-local >/dev/null 2>&1 || true; mkdir -p .run logs; \
	for i in 1 2 3; do bin/rpclb backend --id "b$$i" --listen "127.0.0.1:900$$i" --metrics-listen "127.0.0.1:920$$i" --log-level warn >"logs/backend-b$$i.log" 2>&1 & echo $$! >".run/backend-b$$i.pid"; done; \
	bin/rpclb proxy --config configs/proxy.yaml --policy "$(POLICY)" >logs/proxy.log 2>&1 & echo $$! >.run/proxy.pid; \
	for _ in $$(seq 50); do curl -sf http://127.0.0.1:9100/healthz >/dev/null 2>&1 && break; sleep 0.1; done; \
	curl -sf http://127.0.0.1:9100/healthz >/dev/null || { echo "proxy failed; see logs/proxy.log"; $(MAKE) stop-local; exit 1; }; \
	echo "running proxy 127.0.0.1:9000 (policy=$(POLICY)), metrics :9100/metrics, stop: make stop-local"
stop-local: ## stop background local stack
	@for f in .run/*.pid; do [[ -f "$$f" ]] || continue; kill "$$(cat "$$f")" 2>/dev/null || true; rm -f "$$f"; done; echo "stopped local stack"
benchmark: build ## run one scenario (SCENARIO=overload POLICY=ewma-p2c)
	python3 bench.py run --scenario $(SCENARIO) --policy $(POLICY) --out results/bench
experiment: build ## run core matrix (3 policies x 3 scenarios x 3 reps) -> OUT=...
	python3 bench.py matrix --group core --out $(OUT)
analyze: ## tabulate, compare, and plot results dir -> OUT=...
	python3 bench.py analyze $(OUT)
test-offline: ## run offline Go unit + integration tests
	bash _extras/run_offline_tests.sh
smoke-test: build ## run end-to-end smoke test across all 3 policies
	bash _extras/tests/smoke_test.sh
lint: ## gofmt, go vet, py_compile
	@bad=$$(gofmt -l cmd internal 2>/dev/null || true); [[ -z "$$bad" ]] || { echo "$$bad"; exit 1; }; go vet ./...; python3 -m py_compile bench.py
clean: ## remove bin/, logs/, .run/
	@$(MAKE) stop-local >/dev/null 2>&1 || true; rm -rf bin logs .run; echo cleaned
