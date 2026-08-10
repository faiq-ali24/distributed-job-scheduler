package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/application"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/database"
	store "github.com/faiq-ali24/distributed-job-scheduler/internal/store/postgres"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/worker"
)

func runApp() error {
	dbURL, exists := os.LookupEnv("DATABASE_URL")

	if !exists || strings.TrimSpace(dbURL) == "" {
		log.Println("database url does not exist")
		return errors.New("database URL does not exist")
	}

	dbCtx, dbCancel := context.WithTimeout(context.Background(), 5*time.Second)

	db, dbErr := database.CreateDBConnection(dbCtx, dbURL)
	dbCancel()
	if dbErr != nil {
		log.Printf("Error while initializing database: %v", dbErr.Error())
		return dbErr
	}
	defer db.Close()

	jobStore := store.NewStore(db)
	jobService := application.NewJobService(jobStore)
	handler := NewHandler(jobService)
	worker := worker.NewWorker(jobStore)

	mux := http.NewServeMux()
	// TODO(post-db): Add authentication and per-job authorization around the job routes.
	mux.HandleFunc("POST /jobs", handler.createJob)
	mux.HandleFunc("GET /jobs/{id}", handler.getJob)

	// TODO(post-db): Configure read-header, read, write, and idle timeouts for untrusted clients.
	server := http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	workerDone := make(chan int)
	serverErr := make(chan error, 1)

	go func() {
		log.Println("Server running on http://localhost:8080")
		err := server.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			serverErr <- err
		}
	}()

	workerCtx, workerCancel := context.WithCancel(context.Background())

	go func() {
		worker.Run(workerCtx)
		close(workerDone)
	}()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	var appErr error = nil

	select {
	case <-ctx.Done():
	case err := <-serverErr:
		log.Printf("server error: %v", err)
		appErr = err
	}

	workerCancel()

	shutdownCtx, shutdownDone := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer shutdownDone()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
		appErr = err

		if err := server.Close(); err != nil {
			appErr = err
			log.Printf("forced shutdown failed: %v", err)
		}
	}

	log.Println("server stopped")

	workerStopTimeoutCtx, workerStopTimeoutCancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer workerStopTimeoutCancel()

	select {
	case <-workerStopTimeoutCtx.Done():
		log.Println("worker Stop Timed out")
		appErr = errors.New("worker Stop Timed out")
	case <-workerDone:
		log.Println("Worker Stopped")
	}

	return appErr
}

func main() {
	err := runApp()
	if err != nil {
		os.Exit(1)
	}
}
