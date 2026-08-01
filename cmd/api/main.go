package main

import (
	"log"
	"net/http"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/application"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/store"
)

func main() {
	jobStore := store.CreateStore()
	jobService := application.NewJobService(jobStore)
	handler := NewHandler(jobService)
	mux := http.NewServeMux()

	mux.HandleFunc("POST /jobs", handler.createJob)
	log.Println("Server running on http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}
