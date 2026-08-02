package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/application"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/store"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/worker"
)

func main() {
	jobStore := store.NewStore()
	jobService := application.NewJobService(jobStore)
	handler := NewHandler(jobService)
	worker := worker.NewWorker(jobStore)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", handler.createJob)
	mux.HandleFunc("GET /jobs/{id}", handler.getJob)

	server := http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	workerDone := make(chan int)

	go func() {
		log.Println("Server running on http://localhost:8080")
		err := server.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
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

	<-ctx.Done()

	shutdownCtx, shutdownDone := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer shutdownDone()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)

		if err := server.Close(); err != nil {
			log.Printf("forced shutdown failed: %v", err)
		}
	}

	log.Println("server stopped")

	workerCancel()

	workerStopTimeoutCtx, workerStopTimeoutCancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer workerStopTimeoutCancel()

	select {
	case <-workerStopTimeoutCtx.Done():
		log.Println("Worker Stop Timed out")
	case <-workerDone:
		log.Println("Worker Stopped")
	}
}
