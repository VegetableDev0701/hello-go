GO      ?= go
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
MODULE  := github.com/VegetableDev0701/hello-go
LDFLAGS := -s -w -X $(MODULE)/internal/daemon.Version=$(VERSION) -X $(MODULE)/internal/cli.Version=$(VERSION)
FUZZTIME ?= 10s

# package:FuzzTarget pairs used by `make fuzz`.
FUZZ_TARGETS := \
	internal/codec:FuzzReader internal/codec:FuzzBytesRoundTrip \
	internal/manifest:FuzzDecodeEdit internal/sstable:FuzzOpen internal/wal:FuzzRecovery \
	internal/lz:FuzzDecompress internal/lz:FuzzRoundTrip \
	raft:FuzzDecodeMessage raft:FuzzDecodeConfChange raft:FuzzDecodeEntriesAndSnapshot \
	store:FuzzDecodeCommand store:FuzzDecodeResponse store:FuzzApply store:FuzzParseSnapshot \
	internal/config:FuzzParsePeers internal/config:FuzzParseTokens server:FuzzTxnConversion

.PHONY: all build test short race e2e bench fuzz soak cover vet fmt fmt-check check docker clean

all: check build

build:
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/...

test:
	$(GO) test -timeout 600s ./...

# Everything except the tests that build and run the real binaries.
short:
	$(GO) test -short -timeout 300s ./...

race:
	$(GO) test -race -timeout 900s ./...

e2e:
	$(GO) test -count=1 -timeout 300s ./e2e/

bench:
	$(GO) test -run xxx -bench . -benchtime 2s ./internal/... ./lsm/ ./store/ ./raft/

# Short fuzzing pass over every decoder that reads untrusted bytes.
fuzz:
	@for t in $(FUZZ_TARGETS); do \
		pkg=$${t%%:*}; fn=$${t##*:}; \
		echo "== $$pkg $$fn"; \
		$(GO) test -run xxx -fuzz "^$$fn$$" -fuzztime $(FUZZTIME) ./$$pkg || exit 1; \
	done

# Long randomised Raft fault-injection run: make soak SEEDS=2000
SEEDS ?= 500
soak:
	KV_CHAOS_SEEDS=$(SEEDS) $(GO) test -count=1 -run ChaosSoak -timeout 30m ./raft/

cover:
	$(GO) test -short -coverprofile=coverage.out -timeout 600s ./...
	$(GO) tool cover -func=coverage.out | tail -n 1

vet:
	$(GO) vet ./...

fmt:
	gofmt -l -w .

fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

check: fmt-check vet

docker:
	docker build --build-arg VERSION=$(VERSION) -t kv:$(VERSION) .

# Removes only the build output directory and the coverage profile in this tree.
clean:
	rm -rf bin coverage.out
