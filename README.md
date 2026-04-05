# Prooducer-Consumer-problem-simulator
### OS Synchronization · Semaphores & Mutex — Mini Project

---

## Project Overview

This is a **full-stack simulation** of the classic **Producer-Consumer (Bounded Buffer) Problem** from Operating Systems. It demonstrates real-world synchronization using:

| Primitive | Purpose |
|---|---|
| `threading.Semaphore(N)` — `sem_empty` | Tracks empty slots; producers block when 0 |
| `threading.Semaphore(0)` — `sem_full`  | Tracks filled slots; consumers block when 0 |
| `threading.Lock()` — `mutex`           | Mutual exclusion on buffer access |

---

## Project Structure

```
producer_consumer/
├── frontend/
│   ├── index.html       ← Main UI (single-page app)
│   ├── style.css        ← Dark terminal aesthetic styles
│   └── app.js           ← WebSocket client + local JS fallback
│
├── backend/
│   ├── server.py        ← Flask + SocketIO + real Python threads
│   └── requirements.txt ← Python dependencies
│
└── README.md            ← This file
```

---

## Setup & Run

### Option A — Frontend Only (no Python needed)
1. Open `frontend/index.html` directly in any browser
2. The app detects the backend is unavailable and runs a **JavaScript simulation** automatically
3. All sync logic (semaphores, mutex, threads) is faithfully simulated in JS

### Option B — Full Stack (real Python threads)

**1. Install Python dependencies:**
```bash
cd backend
pip install -r requirements.txt
```

**2. Start the backend:**
```bash
python server.py
```

**3. Open the frontend:**
```
Open frontend/index.html in your browser
```

The frontend auto-connects via WebSocket. You'll see **"Backend Connected"** in the header.

---

## How It Works

### The Problem
Producers and consumers share a fixed-size circular buffer. Without synchronization:
- Two producers could write to the same slot → **data corruption**
- A consumer could read from an empty buffer → **undefined behavior**
- A producer could overflow a full buffer → **data loss**

### Solution: Semaphores + Mutex

```python
# Initialization
buffer[N]
sem_empty = threading.Semaphore(N)   # empty slots available
sem_full  = threading.Semaphore(0)   # filled slots available
mutex     = threading.Lock()          # mutual exclusion

def producer():
    item = produce_item()
    sem_empty.acquire()    # WAIT: block if no empty slot
    mutex.acquire()        # LOCK: enter critical section
    enqueue(buffer, item)  # WRITE: write to buffer safely
    mutex.release()        # UNLOCK: exit critical section
    sem_full.release()     # SIGNAL: notify a waiting consumer

def consumer():
    sem_full.acquire()     # WAIT: block if no filled slot
    mutex.acquire()        # LOCK: enter critical section
    item = dequeue(buffer) # READ: read from buffer safely
    mutex.release()        # UNLOCK: exit critical section
    sem_empty.release()    # SIGNAL: notify a waiting producer
    consume_item(item)
```

### Why This Ordering Matters

> ⚠️ **CRITICAL:** Always `wait(semaphore)` BEFORE `lock(mutex)`.

If you reverse the order (lock first, then wait):
- Producer acquires mutex, then blocks on `sem_empty = 0`
- Consumer tries to acquire mutex (already held) → **DEADLOCK**

---

## Features

| Feature | Description |
|---|---|
| Real Python threads | `threading.Thread` per producer/consumer |
| Real semaphores | `threading.Semaphore` — not simulated |
| Real mutex | `threading.Lock` — actual OS primitive |
| Live buffer visualization | Circular queue with flash animations |
| Semaphore gauges | Real-time bar graphs for sem_empty, sem_full, mutex |
| Thread state cards | Running / Waiting / Idle with progress bars |
| Adjustable speeds | Producer and consumer speeds independently |
| 1–4 producers/consumers | Multiple concurrent threads |
| Log panel | Color-coded timestamped operation log |
| Docs tab | Built-in pseudocode + explanation |
| Backend optional | JS fallback when Python is not running |

---

## REST API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET  | `/api/state`  | Current simulation snapshot |
| POST | `/api/start`  | Start with config JSON body |
| POST | `/api/stop`   | Stop simulation |
| POST | `/api/reset`  | Reset to initial state |

**Start payload example:**
```json
{
  "buffer_size": 6,
  "n_producers": 2,
  "n_consumers": 2,
  "prod_speed": 800,
  "cons_speed": 1000
}
```

## WebSocket Events

| Direction | Event | Data |
|---|---|---|
| Client → Server | `start_simulation` | Config object |
| Client → Server | `stop_simulation`  | — |
| Client → Server | `reset_simulation` | — |
| Server → Client | `state_update`     | Full state snapshot |
| Server → Client | `log_event`        | `{type, thread, msg}` |

---

## Demonstration Scenarios

### Scenario 1 — Buffer Full (Producer blocks)
- Set 4 producers, 1 consumer
- Set producer speed fast, consumer speed slow
- Watch producers block on `sem_empty = 0`

### Scenario 2 — Buffer Empty (Consumer blocks)
- Set 1 producer, 4 consumers  
- Watch consumers block on `sem_full = 0`

### Scenario 3 — Race condition demonstration
- Set 4 producers + 4 consumers
- Watch mutex contention in the log (MUTEX tags)
- Observe mutual exclusion preventing simultaneous buffer access

---

## Technologies Used

| Layer | Technology |
|---|---|
| Backend | Python 3.8+, Flask, Flask-SocketIO, eventlet |
| Frontend | HTML5, CSS3, Vanilla JavaScript |
| Communication | WebSocket (Socket.IO) |
| Threads | Python `threading` module |
| Sync | `threading.Semaphore`, `threading.Lock` |

---

## College Presentation Tips

1. **Start with Scenario 1** — show producers blocking, explain sem_empty reaches 0
2. **Switch to Scenario 2** — show consumers blocking, explain sem_full = 0
3. **Point to mutex bar** — explain why mutual exclusion prevents data corruption
4. **Open Documentation tab** — walk through pseudocode live
5. **Ask:** "What happens if we swap the order of wait() and lock()?" → explain deadlock

---

Authors

814724104077-Kowshika R

814724104078-Kumaraguru V

814724104079-Kumbalingam R

814724104080-Lakshmipriya V A

*Built for OS / Systems Programming mini project presentation.*
