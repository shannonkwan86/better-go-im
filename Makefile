.DEFAULT_GOAL := help
# Only export known keys. Local .env must be trusted Make syntax.
-include .env
export IM_ADDR IM_MYSQL_DSN IM_REDIS_ADDR IM_TEST_REDIS_ADDR IM_TEST_MYSQL_DSN
export LOGIC_HTTP_ADDR LOGIC_GRPC_ADDR GATEWAY_NODE_ID GATEWAY_WS_ADDR GATEWAY_GRPC_ADDR
export GATEWAY_PUBLIC_WS_ADDR GATEWAY_ADVERTISE_GRPC_ADDR

.PHONY: help build logic gateway server proto test-up test-down test check
help:
	@echo 'make build | logic | gateway | server | proto | check | test-down | up | demo | bench | verify | down'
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

.PHONY: image up down
image:
	CGO_ENABLED=0 GOOS=linux go build -o bin/linux/ ./cmd/logic ./cmd/gateway
	docker build -t go-im-v2:local .
up: image
	docker compose -f compose.demo.yml up -d --wait
	@curl --retry 20 --retry-delay 1 --retry-all-errors -fsS http://127.0.0.1:18080/dispatch
	@curl -fsS http://127.0.0.1:18080/dashboard | grep -q "活跃网关"
	@for i in $$(seq 1 20); do curl -fsS http://127.0.0.1:18080/metrics | grep -qx "im_gateways 2" && exit 0; sleep 1; done; exit 1
down:
	docker compose -f compose.demo.yml down

.PHONY: demo bench verify
demo:
	go run ./cmd/demo
bench:
	go run ./cmd/demo -c 20 -n 100
verify: check up
	$(MAKE) demo
