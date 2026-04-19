package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
)

type JobRequest struct {
	Type    string       `json:"type"`
	Payload EmailPayload `json:"payload"`
}

type EmailPayload struct {
	ToEmail string `json:"to"`
	Message string `json:"message"`
}

type Job struct {
	ID       int        `json:"job_id"`
	Data     JobRequest `json:"data"`
	Status   string     `json:"status"`
	Attempts int        `json:"attempts"`
}

type SuccessResponse struct {
	JobID  int    `json:"job_id"`
	Status string `json:"status"`
}

var (
	jobStore     *JobStore
	limiter      *RateLimiter
	limitManager *LimitManager
)

func main() {
	jobStore = NewJobStore(100)
	jobStore.StartWorkers(3)
	http.HandleFunc("/jobs", queueJobHandler)
	http.HandleFunc("/job/", getJobHandler)
	limitManager = NewLimitManager()
	server := &http.Server{
		Addr:    ":8090",
		Handler: nil,
	}
	// start async in a parallel routine
	go func() {
		log.Println("Server running on :8090")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	log.Println("Shutdown signal received")
	server.Shutdown(context.Background())
	jobStore.Stop()
}

func queueJobHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "Method Not Allowed",
		})
		return
	}
	var userId = r.Header.Get("X-User-ID")
	limiter = limitManager.GetRateLimiter(userId)
	if !limiter.Allow() {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "Request Throttled",
		})
		return
	}
	var requestBody JobRequest
	err := json.NewDecoder(r.Body).Decode(&requestBody)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Invalid Body provided",
		})
		return
	}
	job, err := jobStore.AddJob(requestBody)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": err.Error(),
		})
		return
	}

	resp := &SuccessResponse{
		JobID: job.ID, Status: "queued",
	}
	writeJSON(w, http.StatusCreated, resp)
}

func getJobHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{
			"error": "Method Not Allowed",
		})
		return
	}
	path := r.URL.Path
	idStr := strings.TrimPrefix(path, "/job/")
	jobId, err := strconv.Atoi(idStr)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "invalid job id",
		})
		return
	}
	job, ok := jobStore.GetJob(jobId)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "Job Not Found!!",
		})
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Println("Error during Encoding Response:", err)
	}
}
