.DEFAULT_GOAL := help
BINARY := bin/meliora-signals
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.Version=$(VERSION)

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

.PHONY: run
run: ## Run with the log sink and a development token
	SIGNALS_SINK=log SIGNALS_INGEST_TOKENS=dev-token \
		go run -ldflags "$(LDFLAGS)" .

.PHONY: serve
serve: ## Run with .env loaded (Worker sink)
	@test -f .env || { echo "copy .env.example to .env first"; exit 1; }
	set -a; . ./.env; set +a; go run -ldflags "$(LDFLAGS)" .

.PHONY: build
build: ## Build the binary into bin/
	go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) .

.PHONY: test
test: ## Run the Go test suite
	go test ./...

.PHONY: worker-test
worker-test: ## Run the Worker test suite (no install needed)
	cd worker && node --test test/*.test.js

.PHONY: vet
vet: ## Run go vet
	go vet ./...

.PHONY: fmt
fmt: ## Format the tree
	gofmt -w .

.PHONY: check
check: fmt vet test worker-test ## Format, vet and run both suites

.PHONY: worker-dev
worker-dev: ## Run the Worker locally (needs npm install in worker/)
	cd worker && npx wrangler dev

.PHONY: worker-deploy
worker-deploy: ## Deploy the Worker (asks wrangler for confirmation)
	cd worker && npx wrangler deploy

.PHONY: docker
docker: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t meliora-signals:$(VERSION) .

.PHONY: clean
clean: ## Remove build output
	rm -rf bin
