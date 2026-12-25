package main

import (
	"be-terramesh-gis-service/internal/config"
	"be-terramesh-gis-service/internal/database"
	"be-terramesh-gis-service/internal/domain/delivery"
	"be-terramesh-gis-service/internal/domain/repository"
	"be-terramesh-gis-service/internal/domain/usecase"
	"be-terramesh-gis-service/internal/shared/interceptor"
	messagebroker "be-terramesh-gis-service/internal/shared/message-broker"
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// database
	cfg, err := config.LoadDatabaseConfig()
	if err != nil {
		log.Fatalf("[SERVICE-GIS] Gagal memuat konfigurasi: %v", err)
	}
	db, err := database.ConnectPostgreSQL(cfg.DBDsn)
	if err != nil {
		log.Printf("[SERVICE-GIS] Gagal terhubung ke database PostgreSQL: %v", err)
	} else {
		defer db.Close()
	}

	// redis
	redisCfg, err := config.LoadRedisConfig()
	if err != nil {
		log.Fatalf("[CONFIG] Gagal memuat konfigurasi Redis: %v", err)
	}
	rdb, err := database.ConnectRedis(redisCfg)
	if err != nil {
		log.Fatalf("[REDIS] Status: GAGAL -> %v", err)
	} else {
		defer rdb.Close()
	}

	// jwt token config
	tokenCfg, err := config.LoadTokenConfig()
	if err != nil {
		log.Fatalf("[CONFIG] Gagal memuat konfigurasi Token JWT: %v", err)
	}

	// kafka message broker
	kafkaCfg, err := config.LoadKafkaConfig()
	if err != nil {
		log.Fatalf("[CONFIG] Gagal memuat konfigurasi Kafka: %v", err)
	}

	kafkaClient, err := database.ConnectKafka(kafkaCfg)
	if err != nil {
		log.Printf("[SERVICE-GIS] Gagal terhubung ke Kafka: %v", err)
	} else {
		defer kafkaClient.Close()
	}

	broker := messagebroker.NewBroker(db, kafkaClient, kafkaCfg.ClientID)

	userRepo := repository.NewPostgresUserRepository(db)
	userUsecase := usecase.NewUserUsecase(userRepo, broker, kafkaCfg)

	var workerWG sync.WaitGroup
	workerWG.Add(1)
	go func() {
		defer workerWG.Done()
		broker.StartOutboxWorker(appCtx)
	}()

	authEventsConsumer := broker.NewConsumer(kafkaCfg.AuthEventsTopic, kafkaCfg.ConsumerGroup, kafkaCfg.UserEventsTopic)
	userUsecase.RegisterEventHandlers(authEventsConsumer)
	workerWG.Add(1)
	go func() {
		defer workerWG.Done()
		authEventsConsumer.Start(appCtx)
	}()

	// interceptor / guard middleware
	blacklistChecker := interceptor.NewRedisBlacklistChecker(rdb)
	gisMiddleware := interceptor.VerifyTokenMiddleware(tokenCfg.AccessSecret, blacklistChecker)
	gisHandler := delivery.NewGisHandler(gisMiddleware)

	r := gin.Default()

	r.GET("/gis/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":  http.StatusOK,
			"message": "[SERVICE-GIS] Server Berhasil Berjalan",
			"date":    time.Now().Format("2006-01-02 15:04:05"),
		})
	})

	gisHandler.RegisterRoutes(r)

	srv := &http.Server{
		Addr:    ":" + cfg.AppPort,
		Handler: r,
	}

	serverErr := make(chan error, 1)
	go func() {
		fmt.Println("[SERVICE-GIS] Server running on port:", cfg.AppPort)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	select {
	case err := <-serverErr:
		log.Fatalf("[SERVICE-GIS] Gagal menjalankan server: %v", err)
	case <-appCtx.Done():
		stop()
		log.Println("[SERVICE-GIS] Context canceled, shutting down gracefully...")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("[SERVICE-GIS] Paksa menutup server HTTP: %v", err)
		}

		workerDone := make(chan struct{})
		go func() {
			workerWG.Wait()
			close(workerDone)
		}()

		select {
		case <-workerDone:
		case <-shutdownCtx.Done():
		}

		log.Println("[SERVICE-GIS] Server berhasil dimatikan")
	}
}
