FROM golang:1.23.6-bookworm AS build
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/product/product.proto proto/pickup/pickup.proto
ARG SERVICE
RUN CGO_ENABLED=0 go build -mod=mod -trimpath -o /app ./cmd/${SERVICE}
FROM debian:bookworm-slim
COPY --from=build /app /app
USER 65532:65532
ENTRYPOINT ["/app"]
