-include .env
export

MIGRATIONS_DIR := migrations
IMAGE ?= trip-service:local
DOCKER_HTTP_PORT ?= 8080
DOCKER_GRPC_PORT ?= 9091

.PHONY: run build migrate migrate-down migrate-status psql generate test docker-build docker-run lint test-integration
run:
	go run ./cmd/trip-service

build:
	go build -o bin/trip-service ./cmd/trip-service

migrate:
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" up

migrate-down:
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" down

migrate-status:
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)" status

psql:
	psql "$(DATABASE_URL)"

generate:
	@mkdir -p internal/generated
	go tool oapi-codegen -config oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	protoc \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		--go_out=internal/generated \
		--go_opt=paths=source_relative \
		--go_opt=Mpush/v1/push.proto=github.com/LuCh-Ans/template/internal/generated/push/v1 \
		--go-grpc_out=internal/generated \
		--go-grpc_opt=paths=source_relative \
		--go-grpc_opt=Mpush/v1/push.proto=github.com/LuCh-Ans/template/internal/generated/push/v1 \
		-I contracts/proto \
		contracts/proto/trip/v1/trip_service.proto \
		contracts/proto/push/v1/push.proto
	go generate ./internal/...

test:
	@mkdir -p bin
	go test -race -count=2 -coverprofile=bin/coverage.out ./...
	go tool cover -func=bin/coverage.out

test-integration:
	go test -race -tags=integration -count=2 ./internal/repository/... ./internal/container/... ./internal/gateway/push/... ./internal/infra/kafka/... ./internal/gateway/tripevents/... ./internal/consumer/...

docker-build:
	docker build -f deploy/Dockerfile -t $(IMAGE) .

docker-run:
	docker run --rm --env-file .env \
		-p $(DOCKER_HTTP_PORT):8080 -p $(DOCKER_GRPC_PORT):9091 \
		-e HTTP_ADDR=:8080 \
		-e GRPC_ADDR=:9091 \
		-e DATABASE_URL="$(subst localhost,host.docker.internal,$(DATABASE_URL))" \
		-e OTEL_EXPORTER_OTLP_ENDPOINT="$(subst localhost,host.docker.internal,$(OTEL_EXPORTER_OTLP_ENDPOINT))" \
		-e PUSH_HTTP_URL="$(subst localhost,host.docker.internal,$(PUSH_HTTP_URL))" \
		-e PUSH_GRPC_ADDR="$(subst localhost,host.docker.internal,$(PUSH_GRPC_ADDR))" \
		-e KAFKA_LOOPBACK_HOST=host.docker.internal \
		-e BROKER_BROKERS="$(subst localhost,host.docker.internal,$(BROKER_BROKERS))" \
		$(IMAGE)

lint:
	golangci-lint run ./...
