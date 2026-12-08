GOFLAGS ?= -mod=mod
export GOFLAGS

build:
	go build -o kpi-qa ./cmd/kpi-qa

run: build
	./kpi-qa

test:
	go test ./...
