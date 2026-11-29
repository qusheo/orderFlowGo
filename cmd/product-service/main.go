package main

import (
	"context"
	"log"
	"net"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"orderflow/internal/broker"
	"orderflow/internal/cache"
	"orderflow/internal/config"
	"orderflow/internal/domain"
	"orderflow/internal/postgres"
	"orderflow/internal/product"
	"orderflow/internal/transport"
	pb "orderflow/proto/product"
)

// main подключает зависимости и запускает HTTP, gRPC и фоновые процессы Kafka
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, config.StartupTimeout)
	db, err := postgres.Open(startup, config.Env("DATABASE_URL", "postgres://orderflow:orderflow@localhost:5432/products_db?sslmode=disable"))
	cancel()
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	redis := cache.New(config.Env("REDIS_ADDR", "localhost:6379"))
	defer redis.Client.Close()
	service := product.New(postgres.Products{DB: db}, redis)
	addr := config.Env("KAFKA_ADDR", "localhost:9092")
	writer := broker.NewWriter(addr, domain.ProductTopic)
	defer writer.Close()
	reader := broker.NewReader(addr, domain.OrderTopic, "product-service")
	defer reader.Close()
	listener, err := net.Listen("tcp", config.Env("GRPC_ADDR", ":50051"))
	if err != nil {
		log.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterProductServiceServer(grpcServer, &transport.ProductGRPC{Service: service})
	reflection.Register(grpcServer)
	httpServer := transport.NewHTTPServer(config.Env("HTTP_ADDR", ":8081"), transport.ProductRoutes(service))
	var workers sync.WaitGroup
	workers.Add(2)
	go func() { defer workers.Done(); broker.RunPublisher(ctx, postgres.Outbox{DB: db}, writer) }()
	go func() { defer workers.Done(); broker.RunConsumer(ctx, reader, service.HandleEvent) }()
	go transport.ServeHTTP(httpServer, stop)
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			log.Printf("grpc: %v", err)
			stop()
		}
	}()
	log.Print("product-service started")
	<-ctx.Done()
	transport.ShutdownHTTP(httpServer)
	done := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(config.ShutdownTimeout):
		grpcServer.Stop()
	}
	workers.Wait()
}
