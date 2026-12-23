.DEFAULT_GOAL := help
# Only export known keys. Local .env must be trusted Make syntax.
-include .env
export IM_ADDR IM_MYSQL_DSN IM_REDIS_ADDR IM_TEST_REDIS_ADDR IM_TEST_MYSQL_DSN
export LOGIC_HTTP_ADDR LOGIC_GRPC_ADDR GATEWAY_NODE_ID GATEWAY_WS_ADDR GATEWAY_GRPC_ADDR
export GATEWAY_PUBLIC_WS_ADDR GATEWAY_ADVERTISE_GRPC_ADDR

.PHONY: help build logic gateway server proto test-up test-down test check
help:
	@echo 'make build | logic | gateway | server | proto | check | test-down'
build:
	go build -o bin/ ./cmd/...
logic gateway server:
	go run ./cmd/$@
proto:
	PATH="$$PATH:$$(go env GOPATH)/bin" protoc -I proto --go_out=. --go_opt=module=go-im-v2 --go-grpc_out=. --go-grpc_opt=module=go-im-v2 proto/im/v1/im.proto
test-up:
	docker compose -f compose.test.yml up -d --wait
test-down:
	docker compose -f compose.test.yml down
test: test-up
	go test -race -count=1 ./...
check: test
	go vet ./...
