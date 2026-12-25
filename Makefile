.PHONY: test

# Tests run in Docker with the race detector. Select some of them with:
#   make test PACKAGES=./runtime/store TEST_ARGS="-run TestJoin"
PACKAGES ?= ./...
TEST_ARGS ?=

ifneq ($(strip $(DEPENDENCY_PROXY_DIR)),)
DEPENDENCY_DOCKER_REGISTRY ?= localhost:18083
GOPROXY ?= http://host.docker.internal:18081/repository/go-proxy/
GOSUMDB ?= off
endif
DEPENDENCY_DOCKER_REGISTRY ?= docker.io
GOPROXY ?= https://proxy.golang.org,direct
GOSUMDB ?= sum.golang.org

test:
	docker run --rm --add-host host.docker.internal:host-gateway \
		-e "GOPROXY=$(GOPROXY)" -e "GOSUMDB=$(GOSUMDB)" -e GOWORK=off -e GOTOOLCHAIN=local \
		-v servicelib-go-mod:/go/pkg/mod -v servicelib-go-build:/root/.cache/go-build \
		-v "$(CURDIR):/workspace:ro" -w /workspace \
		"$(DEPENDENCY_DOCKER_REGISTRY)/library/golang:1.26.4-bookworm" \
		go test -race -count=1 $(TEST_ARGS) $(PACKAGES)
