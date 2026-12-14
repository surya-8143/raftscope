# Makefile for Linux / CI. On Windows use the scripts in scripts/*.ps1.

GO        ?= go
VERSION   ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
SEEDS     ?= 200
UI_DIST   := internal/gateway/ui/dist

.PHONY: all build web embed-ui gen vet test sim lin lin-long web-check bench docker clean

all: build

gen:
	buf lint
	buf generate

web:
	npm --prefix web ci
	npm --prefix web run build

embed-ui: web
	find $(UI_DIST) -mindepth 1 ! -name .gitkeep -exec rm -rf {} +
	cp -r web/dist/. $(UI_DIST)/

build: embed-ui
	mkdir -p bin
	$(GO) build -ldflags "-X main.version=$(VERSION)" -o bin/raftscope ./cmd/raftscope

vet:
	$(GO) vet ./...

test:
	$(GO) test -race ./...

sim:
	$(GO) test -race ./internal/sim -run TestRandomizedSim -count=1 -timeout 60m -seeds=$(SEEDS)

lin:
	$(GO) test -race ./test/linearizability -count=1 -timeout 30m

lin-long:
	$(GO) test -race ./test/linearizability -count=1 -timeout 180m -long

web-check:
	npm --prefix web run typecheck
	npm --prefix web run lint
	npm --prefix web run build

# A quick benchmark on a fresh local 5-node cluster; scripts/bench.ps1 runs
# the full matrix of docs/BENCHMARKS.md.
bench:
	mkdir -p bin
	$(GO) build -o bin/raftscope ./cmd/raftscope
	bin/raftscope bench --local 5 --clients 64 --duration 20s

docker:
	docker build -f deploy/Dockerfile -t raftscope:$(VERSION) .

clean:
	rm -rf bin web/dist
	find $(UI_DIST) -mindepth 1 ! -name .gitkeep -exec rm -rf {} +
