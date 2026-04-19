# Async Job Queue in Go

A lightweight background job processing system built from scratch in Go.
This project focuses on understanding core backend concepts like concurrency, retries, timeouts, and failure recovery.

---

## 🚀 Features

* **Worker Pool** — concurrent job processing using goroutines
* **Retry with Exponential Backoff** — handles transient failures
* **Timeout Handling** — jobs are bounded using `context.WithTimeout`
* **Backpressure** — prevents overload when the queue is full
* **Rate Limiting** — controls incoming request rate
* **ACK + Recovery** — prevents job loss on worker failure
* **Basic Logging** — using Go’s standard `log` package

---

## 🧠 Architecture

```
Client → HTTP API → Job Queue → Workers
                      ↓
               Processing Store
                      ↓
              ACK / Retry / Recovery
```

---

## ⚙️ Tech Stack

* Go (Golang)
* Native concurrency primitives (goroutines, channels, mutex)

---

## 📦 API

### Create Job

```
POST /jobs
```

#### Request Body

```json
{
  "type": "email",
  "payload": {
    "to": "user@example.com",
    "message": "Hello!"
  }
}
```

#### Response

```json
{
  "job_id": 1,
  "status": "queued"
}
```

---

### Get Job Status

```
GET /job/{id}
```

#### Response

```json
{
  "job_id": 1,
  "status": "completed"
}
```

---

## ▶️ How to Run

```bash
go run main.go
```

Server runs on:

```
http://localhost:8090
```

---

## 🧪 Example

```bash
curl -X POST http://localhost:8090/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"email","payload":{"to":"test@test.com","message":"hello"}}'
```

---

## 🧩 Key Concepts Explored

* Worker pool design
* Channel-based job queues
* Retry mechanisms with backoff
* Context-based timeouts
* Rate limiting basics
* At-least-once job processing
* Failure recovery using ACK pattern

---

## ⚠️ Limitations

* In-memory queue (no persistence)
* Single-node system (not distributed)
* No deduplication or idempotency guarantees

---

## 📌 Motivation

Built to understand how background job systems work internally, instead of relying on external libraries or frameworks.
