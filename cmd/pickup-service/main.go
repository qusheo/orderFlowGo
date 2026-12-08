package main

import (
	"context"
	"log"
	"net"
	"os/signal"
	"sync"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"orderflow/internal/broker"
	"orderflow/internal/config"
	"orderflow/internal/domain"
	"orderflow/internal/pickup"
	"orderflow/internal/postgres"
	"orderflow/internal/transport"
	pb "orderflow/proto/pickup"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, config.StartupTimeout)
	db, err := postgres.Open(startup, config.Env("DATABASE_URL", "postgres://orderflow:orderflow@localhost:5432/pickup_db?sslmode=disable"))
	cancel()
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	service := pickup.New(postgres.Pickups{DB: db})
	addr := config.Env("KAFKA_ADDR", "localhost:9092")
	writer := broker.NewWriter(addr, domain.PickupTopic)
	defer writer.Close()
	reader := broker.NewReader(addr, domain.OrderTopic, "pickup-service")
	defer reader.Close()
	listener, err := net.Listen("tcp", config.Env("GRPC_ADDR", ":50052"))
	if err != nil {
		log.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterPickupServiceServer(grpcServer, &transport.PickupGRPC{Service: service})
	reflection.Register(grpcServer)
	httpServer := transport.NewHTTPServer(config.Env("HTTP_ADDR", ":8084"), transport.PickupRoutes(service))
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
	log.Print("pickup-service started")
	<-ctx.Done()
	transport.ShutdownHTTP(httpServer)
	transport.ShutdownGRPC(grpcServer)
	workers.Wait()
}
