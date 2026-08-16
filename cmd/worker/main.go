package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/database"
	store "github.com/faiq-ali24/distributed-job-scheduler/internal/store/postgres"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/worker"
)

func runWorker() error {
	dbURL, exists := os.LookupEnv("DATABASE_URL")

	if !exists || strings.TrimSpace(dbURL) == "" {
		log.Println("database url does not exist")
		return errors.New("database URL does not exist")
	}
	dbCtx, dbCancel := context.WithTimeout(context.Background(), 5*time.Second)

	db, dbErr := database.CreateDBConnection(dbCtx, dbURL)
	dbCancel()
	if dbErr != nil {
		log.Printf("Error while initializing database: %v", dbErr)
		return dbErr
	}
	defer db.Close()

	var workerErr error = nil
	jobStore := store.NewStore(db)
	workerProc := worker.NewWorker(jobStore)

	workerResult := make(chan error, 1)

	workerCtx, workerCancel := context.WithCancel(context.Background())

	go func() {
		err := workerProc.Run(workerCtx)
		workerResult <- err
	}()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	select {
	case <-ctx.Done():
	case err := <-workerResult:
		workerCancel()
		if err != nil {
			log.Printf("error occurred while running a worker cause: %v", err)
		}
		log.Println("Worker Stopped")
		return err
	}
	workerCancel()

	workerStopTimeoutCtx, workerStopTimeoutCancel := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)
	defer workerStopTimeoutCancel()

	select {
	case <-workerStopTimeoutCtx.Done():
		log.Println("worker Stop Timed out")
		workerErr = errors.New("worker Stop Timed out")
	case err := <-workerResult:
		workerErr = err
		log.Println("Worker Stopped")
	}

	return workerErr
}

func main() {
	err := runWorker()
	if err != nil {
		os.Exit(1)
	}
}
