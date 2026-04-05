"""
backend/server.py
=================
Producer-Consumer Problem Simulator — Python Backend

Uses REAL Python threading primitives:
  - threading.Semaphore  for sem_empty and sem_full
  - threading.Lock       for mutex (mutual exclusion)
  - threading.Thread     for producer/consumer threads

Architecture:
  Flask + Flask-SocketIO serves WebSocket events to the browser.
  Simulation state is emitted every ~100ms via a background ticker.

Install:
    pip install flask flask-socketio flask-cors eventlet

Run:
    python server.py
"""

import threading
import time
import random
from collections import deque

from flask import Flask, jsonify, request
from flask_socketio import SocketIO, emit
from flask_cors import CORS

# ─────────────────────────────────────────────────────────────────
# Flask + SocketIO setup
# ─────────────────────────────────────────────────────────────────
app = Flask(__name__)
app.config["SECRET_KEY"] = "producer-consumer-secret"
CORS(app, origins="*")
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")


# ─────────────────────────────────────────────────────────────────
# Simulation State  (shared across all threads)
# ─────────────────────────────────────────────────────────────────
class SimState:
    """Central mutable state.  All access is protected by the mutex
    or by Python's GIL for simple attribute reads."""

    def __init__(self):
        self.reset()

    def reset(self, buffer_size=6, n_producers=2, n_consumers=2,
              prod_speed=800, cons_speed=1000):

        self.buffer_size  = buffer_size
        self.n_producers  = n_producers
        self.n_consumers  = n_consumers
        self.prod_speed   = prod_speed / 1000.0   # ms → seconds
        self.cons_speed   = cons_speed / 1000.0

        # Circular buffer
        self.buffer      = [None] * buffer_size
        self.head        = 0
        self.tail        = 0
        self.count       = 0

        # ── Synchronization primitives ──────────────────────────
        # sem_empty  : counts available empty slots (initialized to N)
        self.sem_empty   = threading.Semaphore(buffer_size)
        # sem_full   : counts filled slots (initialized to 0)
        self.sem_full    = threading.Semaphore(0)
        # mutex      : binary semaphore / mutual exclusion lock
        self.mutex       = threading.Lock()

        # Mirror values for UI (approximate; read without mutex for speed)
        self.sem_empty_val = buffer_size
        self.sem_full_val  = 0
        self.mutex_val     = 1          # 1 = unlocked, 0 = locked
        self.mutex_holder  = "None"

        # Stats
        self.produced    = 0
        self.consumed    = 0
        self.waiting     = 0
        self.item_counter = 1

        # Thread metadata for UI
        self.producer_meta = []   # list of dicts {state, progress, items}
        self.consumer_meta = []

        # Flash hint for buffer animation
        self.flash_slot  = -1
        self.flash_type  = ""   # "add" | "rem"

        # Running flag (threads check this)
        self.running     = False
        self.threads     = []

        # Log queue (drained by broadcaster)
        self.log_queue   = deque(maxlen=500)
        self.log_lock    = threading.Lock()

    def log(self, event_type: str, thread: str, msg: str):
        """Enqueue a log event to be pushed to the frontend."""
        entry = {"type": event_type, "thread": thread, "msg": msg}
        with self.log_lock:
            self.log_queue.append(entry)

    def snapshot(self) -> dict:
        """Return a JSON-serialisable snapshot of the current state."""
        return {
            "buffer":      list(self.buffer),
            "buffer_size": self.buffer_size,
            "head":        self.head,
            "tail":        self.tail,
            "count":       self.count,
            "sem_empty":   self.sem_empty_val,
            "sem_full":    self.sem_full_val,
            "mutex":       self.mutex_val,
            "mutex_holder":self.mutex_holder,
            "produced":    self.produced,
            "consumed":    self.consumed,
            "waiting":     self.waiting,
            "flash_slot":  self.flash_slot,
            "flash_type":  self.flash_type,
            "producers":   list(self.producer_meta),
            "consumers":   list(self.consumer_meta),
        }


sim = SimState()


# ─────────────────────────────────────────────────────────────────
# Producer Thread
# ─────────────────────────────────────────────────────────────────
def producer_thread(thread_id: int):
    """
    Classic producer algorithm:
        1. Produce an item (sleep to simulate work)
        2. wait(sem_empty)  — block if no empty slot
        3. lock(mutex)      — enter critical section
        4. enqueue item     — write to buffer
        5. unlock(mutex)    — exit critical section
        6. signal(sem_full) — notify a consumer
    """
    meta = sim.producer_meta[thread_id]
    name = f"P{thread_id + 1}"

    while sim.running:
        speed = sim.prod_speed

        # ── Step 1: Produce an item ──────────────────────────────
        meta["state"] = "running"
        meta["progress"] = 0
        item_val = sim.item_counter
        sim.item_counter += 1
        sim.log("produce", name, f"Producing item <span class='highlight'>#{item_val}</span>…")

        # Animate progress bar during production time
        steps = 20
        for i in range(steps + 1):
            if not sim.running:
                return
            meta["progress"] = (i / steps) * 100
            time.sleep(speed * 0.65 / steps)

        if not sim.running:
            return

        # ── Step 2: wait(sem_empty) — block if buffer is full ────
        meta["state"] = "waiting"
        waited = False
        while sim.running:
            # Non-blocking check so we can honour running=False
            acquired = sim.sem_empty.acquire(blocking=False)
            if acquired:
                sim.sem_empty_val = max(0, sim.sem_empty_val - 1)
                break
            if not waited:
                waited = True
                sim.waiting += 1
                sim.log("wait", name,
                        "Buffer FULL — blocking on <span class='highlight'>sem_empty=0</span>")
            time.sleep(0.05)

        if not sim.running:
            return
        if waited:
            sim.waiting = max(0, sim.waiting - 1)

        meta["state"] = "running"

        # ── Step 3: lock(mutex) — acquire mutual exclusion ───────
        mutex_waited = False
        while sim.running:
            acquired = sim.mutex.acquire(blocking=False)
            if acquired:
                sim.mutex_val = 0
                sim.mutex_holder = name
                break
            if not mutex_waited:
                mutex_waited = True
                sim.log("mutex", name,
                        "Waiting for <span class='highlight'>mutex lock</span>…")
            time.sleep(0.03)

        if not sim.running:
            sim.sem_empty.release()
            sim.sem_empty_val = min(sim.buffer_size, sim.sem_empty_val + 1)
            return

        # ── Step 4: Critical section — write to buffer ───────────
        idx = sim.tail
        sim.buffer[sim.tail] = item_val
        sim.tail = (sim.tail + 1) % sim.buffer_size
        sim.count += 1
        sim.flash_slot = idx
        sim.flash_type = "add"

        sim.log("produce", name,
                f"Locked mutex — wrote <span class='highlight'>{item_val}</span> to buffer[{idx}]")

        sim.produced += 1
        meta["items"] = meta.get("items", 0) + 1

        # ── Step 5: unlock(mutex) ────────────────────────────────
        sim.mutex_val = 1
        sim.mutex_holder = f"Released by {name}"
        sim.mutex.release()

        # ── Step 6: signal(sem_full) ─────────────────────────────
        sim.sem_full.release()
        sim.sem_full_val = min(sim.buffer_size, sim.sem_full_val + 1)
        sim.log("produce", name,
                f"signal(sem_full) → <span class='highlight'>sem_full={sim.sem_full_val}</span> ✓")

        time.sleep(speed * 0.35)

    meta["state"] = "sleeping"


# ─────────────────────────────────────────────────────────────────
# Consumer Thread
# ─────────────────────────────────────────────────────────────────
def consumer_thread(thread_id: int):
    """
    Classic consumer algorithm:
        1. wait(sem_full)    — block if buffer is empty
        2. lock(mutex)       — enter critical section
        3. dequeue item      — read from buffer
        4. unlock(mutex)     — exit critical section
        5. signal(sem_empty) — notify a producer
        6. Consume the item  (sleep to simulate work)
    """
    meta = sim.consumer_meta[thread_id]
    name = f"C{thread_id + 1}"

    while sim.running:
        speed = sim.cons_speed
        meta["state"] = "running"
        meta["progress"] = 0

        # ── Step 1: wait(sem_full) — block if buffer is empty ────
        meta["state"] = "waiting"
        waited = False
        while sim.running:
            acquired = sim.sem_full.acquire(blocking=False)
            if acquired:
                sim.sem_full_val = max(0, sim.sem_full_val - 1)
                break
            if not waited:
                waited = True
                sim.waiting += 1
                sim.log("wait", name,
                        "Buffer EMPTY — blocking on <span class='highlight'>sem_full=0</span>")
            time.sleep(0.05)

        if not sim.running:
            return
        if waited:
            sim.waiting = max(0, sim.waiting - 1)

        meta["state"] = "running"

        # ── Step 2: lock(mutex) ───────────────────────────────────
        mutex_waited = False
        while sim.running:
            acquired = sim.mutex.acquire(blocking=False)
            if acquired:
                sim.mutex_val = 0
                sim.mutex_holder = name
                break
            if not mutex_waited:
                mutex_waited = True
                sim.log("mutex", name,
                        "Waiting for <span class='highlight'>mutex lock</span>…")
            time.sleep(0.03)

        if not sim.running:
            sim.sem_full.release()
            sim.sem_full_val = min(sim.buffer_size, sim.sem_full_val + 1)
            return

        # ── Step 3: Critical section — read from buffer ───────────
        idx = sim.head
        item_val = sim.buffer[sim.head]
        sim.buffer[sim.head] = None
        sim.head = (sim.head + 1) % sim.buffer_size
        sim.count -= 1
        sim.flash_slot = idx
        sim.flash_type = "rem"

        sim.log("consume", name,
                f"Locked mutex — dequeued <span class='highlight'>{item_val}</span> from buffer[{idx}]")

        sim.consumed += 1
        meta["items"] = meta.get("items", 0) + 1

        # ── Step 4: unlock(mutex) ─────────────────────────────────
        sim.mutex_val = 1
        sim.mutex_holder = f"Released by {name}"
        sim.mutex.release()

        # ── Step 5: signal(sem_empty) ─────────────────────────────
        sim.sem_empty.release()
        sim.sem_empty_val = min(sim.buffer_size, sim.sem_empty_val + 1)
        sim.log("consume", name,
                f"signal(sem_empty) → <span class='highlight'>sem_empty={sim.sem_empty_val}</span>")

        # ── Step 6: Consume (simulate processing time) ────────────
        steps = 20
        for i in range(steps + 1):
            if not sim.running:
                return
            meta["progress"] = (i / steps) * 100
            time.sleep(speed * 0.7 / steps)

        if not sim.running:
            return
        sim.log("consume", name,
                f"Item <span class='highlight'>{item_val}</span> consumed ✓")

        time.sleep(speed * 0.3)

    meta["state"] = "sleeping"


# ─────────────────────────────────────────────────────────────────
# State Broadcaster  (background thread → all connected clients)
# ─────────────────────────────────────────────────────────────────
def state_broadcaster():
    """Push state snapshot + log events to all WebSocket clients ~10×/s."""
    last_flash_clear = time.time()

    while True:
        time.sleep(0.1)

        if sim.running or sim.produced > 0:
            # Drain log queue
            with sim.log_lock:
                logs = list(sim.log_queue)
                sim.log_queue.clear()

            # Push individual log events
            for entry in logs:
                socketio.emit("log_event", entry)

            # Clear flash hint after one cycle
            if time.time() - last_flash_clear > 0.12:
                sim.flash_slot = -1
                sim.flash_type = ""
                last_flash_clear = time.time()

            # Push state snapshot
            socketio.emit("state_update", sim.snapshot())


broadcaster = threading.Thread(target=state_broadcaster, daemon=True)
broadcaster.start()


# ─────────────────────────────────────────────────────────────────
# REST API  (optional; WebSocket is primary)
# ─────────────────────────────────────────────────────────────────
@app.route("/api/state", methods=["GET"])
def api_state():
    return jsonify(sim.snapshot())


@app.route("/api/start", methods=["POST"])
def api_start():
    data = request.get_json(force=True, silent=True) or {}
    _start_simulation(data)
    return jsonify({"status": "started"})


@app.route("/api/stop", methods=["POST"])
def api_stop():
    _stop_simulation()
    return jsonify({"status": "stopped"})


@app.route("/api/reset", methods=["POST"])
def api_reset():
    _reset_simulation()
    return jsonify({"status": "reset"})


# ─────────────────────────────────────────────────────────────────
# SocketIO Events
# ─────────────────────────────────────────────────────────────────
@socketio.on("start_simulation")
def on_start(data):
    _start_simulation(data)


@socketio.on("stop_simulation")
def on_stop():
    _stop_simulation()


@socketio.on("reset_simulation")
def on_reset():
    _reset_simulation()


# ─────────────────────────────────────────────────────────────────
# Simulation helpers
# ─────────────────────────────────────────────────────────────────
def _start_simulation(cfg: dict):
    global sim

    if sim.running:
        return

    buf   = int(cfg.get("buffer_size", 6))
    n_p   = max(1, min(4, int(cfg.get("n_producers", 2))))
    n_c   = max(1, min(4, int(cfg.get("n_consumers", 2))))
    pspd  = float(cfg.get("prod_speed", 800))
    cspd  = float(cfg.get("cons_speed", 1000))

    sim.reset(buffer_size=buf, n_producers=n_p, n_consumers=n_c,
              prod_speed=pspd, cons_speed=cspd)

    # Initialise thread metadata dicts
    sim.producer_meta = [{"state": "sleeping", "progress": 0, "items": 0} for _ in range(n_p)]
    sim.consumer_meta = [{"state": "sleeping", "progress": 0, "items": 0} for _ in range(n_c)]

    sim.running = True
    sim.log("system", "SYS",
            f"Started — buffer={buf}, producers={n_p}, consumers={n_c}")

    # Launch producer threads (staggered start)
    for i in range(n_p):
        t = threading.Thread(target=_delayed_producer, args=(i, i * 0.18), daemon=True)
        sim.threads.append(t)
        t.start()

    # Launch consumer threads
    for i in range(n_c):
        t = threading.Thread(target=_delayed_consumer, args=(i, i * 0.22 + 0.1), daemon=True)
        sim.threads.append(t)
        t.start()


def _delayed_producer(i, delay_sec):
    time.sleep(delay_sec)
    producer_thread(i)


def _delayed_consumer(i, delay_sec):
    time.sleep(delay_sec)
    consumer_thread(i)


def _stop_simulation():
    if not sim.running:
        return
    sim.running = False
    sim.log("system", "SYS",
            f"Simulation stopped. "
            f"Produced: <span class='highlight'>{sim.produced}</span>, "
            f"Consumed: <span class='highlight'>{sim.consumed}</span>")


def _reset_simulation():
    _stop_simulation()
    time.sleep(0.3)   # let threads exit
    sim.reset()
    socketio.emit("state_update", sim.snapshot())
    socketio.emit("log_event", {
        "type": "system", "thread": "SYS",
        "msg": "Simulator reset. Ready to start."
    })


# ─────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print(" Producer-Consumer Simulator — Python Backend")
    print(" http://localhost:5000")
    print(" Open frontend/index.html in your browser")
    print("=" * 55)
    socketio.run(app, host="0.0.0.0", port=5000, debug=False, allow_unsafe_werkzeug=True)
