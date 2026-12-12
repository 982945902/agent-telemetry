TSC ?= tsc

.PHONY: generate build check install-macos

generate:
	go generate ./spec

build:
	go build -trimpath -o bin/agent-telemetry ./cmd/agent-telemetry

check:
	go run ./cmd/registry -check
	go test -race ./spec ./internal/collector ./internal/store ./internal/sources ./internal/watch ./sdk/go ./cmd/agent-telemetry ./conformance
	node --test sdk/typescript/index.test.mjs adapters/omp/index.test.mjs adapters/streams/index.test.mjs
	PYTHONPATH=sdk/python python3 -B -m unittest discover -s sdk/python/tests
	$(TSC) --noEmit --strict --module nodenext sdk/typescript/index.d.mts

install-macos: build
	/bin/bash scripts/install-macos.sh
