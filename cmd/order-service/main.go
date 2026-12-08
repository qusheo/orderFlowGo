package main

import (
	"context"
	"log"
	"os/signal"
	"sync"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"orderflow/internal/broker"
	"orderflow/internal/config"
	"orderflow/internal/domain"
	"orderflow/internal/order"
	"orderflow/internal/postgres"
	"orderflow/internal/transport"
)

// main подключает PostgreSQL, gRPC-клиент и запускает REST API с обработкой событий Kafka
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, config.StartupTimeout)
	db, err := postgres.Open(startup, config.Env("DATABASE_URL", "postgres://orderflow:orderflow@localhost:5432/orders_db?sslmode=disable"))
	cancel()
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	conn, err := grpc.NewClient(config.Env("PRODUCT_GRPC_ADDR", "localhost:50051"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	pickupConn, err := grpc.NewClient(config.Env("PICKUP_GRPC_ADDR", "localhost:50052"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer pickupConn.Close()
	service := order.New(postgres.Orders{DB: db}, transport.NewProductClient(conn), transport.NewPickupClient(pickupConn))
	addr := config.Env("KAFKA_ADDR", "localhost:9092")
	writer := broker.NewWriter(addr, domain.OrderTopic)
	defer writer.Close()
	reader := broker.NewReader(addr, domain.ProductTopic, "order-service")
	defer reader.Close()
	pickupReader := broker.NewReader(addr, domain.PickupTopic, "order-service")
	defer pickupReader.Close()
	httpServer := transport.NewHTTPServer(config.Env("HTTP_ADDR", ":8082"), transport.OrderRoutes(service))
	var workers sync.WaitGroup
	workers.Add(3)
	go func() { defer workers.Done(); broker.RunPublisher(ctx, postgres.Outbox{DB: db}, writer) }()
	go func() { defer workers.Done(); broker.RunConsumer(ctx, reader, service.HandleEvent) }()
	go func() { defer workers.Done(); broker.RunConsumer(ctx, pickupReader, service.HandleEvent) }()
	go transport.ServeHTTP(httpServer, stop)
	log.Print("order-service started")
	<-ctx.Done()
	transport.ShutdownHTTP(httpServer)
	workers.Wait()
}
