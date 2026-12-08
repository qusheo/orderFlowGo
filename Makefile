.PHONY: proto test coverage up down
proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/product/product.proto proto/pickup/pickup.proto

test: proto
	go test -mod=mod ./...

coverage: proto
	go test -mod=mod -coverprofile=coverage.out ./cmd/... ./internal/...
	go tool cover -func=coverage.out
	go tool cover -html=coverage.out -o coverage.html

up:
	docker compose up --build -d

down:
	docker compose down
