"""
CS 4459: Assignment 3 — Worker Service
Distributed Order Processing with Message-Based Coordination

Each worker is a FastAPI microservice that coordinates with peers
using REQUEST/REPLY messages and Lamport logical clocks to ensure
mutual exclusion when accessing the inventory service.
"""

from fastapi import FastAPI
from pydantic import BaseModel
import os
import requests
import time
import threading

app = FastAPI()

# --- Environment Variables (set by Docker Compose — DO NOT MODIFY) ---
WORKER_ID = int(os.environ["WORKER_ID"])
NUM_WORKERS = int(os.environ["NUM_WORKERS"])
NUM_ORDERS = int(os.environ.get("NUM_ORDERS", "50"))
INVENTORY_URL = os.environ.get("INVENTORY_URL", "http://inventory-service:8000")


class AccessRequest(BaseModel):
    timestamp: int
    sender_id: int


class ReplyRequest(BaseModel):
    timestamp: int
    sender_id: int


class StateResponse(BaseModel):
    worker_id: int
    clock: int
    state: str
    request_timestamp: int
    replies_received: int
    deferred_count: int


class StartResponse(BaseModel):
    status: str
    worker_id: int
    orders_processed: list[int]


class PeersResponse(BaseModel):
    worker_id: int
    peers: list[int]


def get_peer_url(worker_id: int) -> str:
    """Returns the base URL for a peer worker."""
    return f"http://worker-{worker_id}:{5000 + worker_id}"


# --- Coordination State ---
# Use state_lock to protect all coordination state.
# Multiple threads access this state: the /start processing loop,
# the /request handler, and the /reply handler.

state_lock = threading.Lock()
clock = 0
state = "RELEASED"          # "RELEASED", "WANTED", or "HELD"
request_timestamp = None    # Clock value when we requested access
replies_received = 0        # Count of REPLY messages for current request
deferred_queue = []         # Worker IDs whose REPLY we deferred

# Event to signal when all replies have been received.
# acquire() waits on this; the /reply handler sets it.
all_replies = threading.Event()


# ============================================================
#  Implement the coordination protocol and endpoints
# ============================================================

# --- Coordination Functions ---

def acquire():
    """
    Rule 1: Request access to the critical section.
    Sets state to WANTED, increments clock, records timestamp,
    sends REQUEST to all peers, waits for N-1 REPLYs.
    """
    global state, clock, request_timestamp, replies_received, state_lock
    state_lock.acquire()
    state = "WANTED"
    clock = clock + 1
    request_timestamp = clock
    state_lock.release()

    for worker in range(NUM_WORKERS):
        if worker != WORKER_ID:
            print("[Worker {}, clock = {}] Sending REQUEST to Worker {}".format(WORKER_ID, clock, worker))
            url = get_peer_url(worker) + "/request"
            request_data = AccessRequest(timestamp=request_timestamp, sender_id=WORKER_ID)
            requests.post(url, json=request_data)
    all_replies.wait()

    while replies_received != NUM_WORKERS - 1:
        time.sleep(5)

    if replies_received == NUM_WORKERS - 1:
        state_lock.acquire()
        state = "HELD"
        state_lock.release()


def release():
    """
    Rule 4: Release access to the critical section.
    Sets state to RELEASED, sends REPLY to all deferred peers.
    """
    global state, request_timestamp, clock, state_lock, deferred_queue

    state_lock.acquire()
    state = "RELEASED"
    request_timestamp = None
    state_lock.release()

    while len(deferred_queue) > 0:
        worker = deferred_queue.pop()
        clock = clock + 1
        print("[Worker {}, clock = {}] Sending REPLY to Worker {}".format(WORKER_ID, clock, worker))
        url = get_peer_url(worker) + "/reply"
        request_data = ReplyRequest(timestamp=clock, sender_id=WORKER_ID)
        requests.post(url, json=request_data)


# --- Message Handlers ---

# POST /request
# Receives: {"timestamp": int, "sender_id": int}
# Rule 2: Decide whether to reply immediately or defer.
app.post("/request")
def requestAccess(access: AccessRequest):
    global state, deferred_queue, request_timestamp, clock
    clock = max(access.timestamp, clock) + 1

    if state == "HELD":
        deferred_queue.append(access.sender_id)
    elif state == "WANTED":
        if request_timestamp < access.timestamp:
            deferred_queue.append(access.sender_id)
        elif request_timestamp > access.timestamp:
            clock = clock + 1
            print("[Worker {}, clock = {}] Sending REPLY to Worker {}".format(WORKER_ID, clock, access.sender_id))
            url = get_peer_url(access.sender_id) + "/reply"
            request_data = ReplyRequest(timestamp=clock, sender_id=WORKER_ID)
            requests.post(url, json=request_data)
        else:
            if WORKER_ID < access.sender_id:
                deferred_queue.append(access.sender_id)
            else:
                clock = clock + 1
                print("[Worker {}, clock = {}] Sending REPLY to Worker {}".format(WORKER_ID, clock, access.sender_id))
                url = get_peer_url(access.sender_id) + "/reply"
                request_data = ReplyRequest(timestamp=clock, sender_id=WORKER_ID)
                requests.post(url, json=request_data)
    else:
        clock = clock + 1
        print("[Worker {}, clock = {}] Sending REPLY to Worker {}".format(WORKER_ID, clock, access.sender_id))
        url = get_peer_url(access.sender_id) + "/reply"
        request_data = ReplyRequest(timestamp=clock, sender_id=WORKER_ID)
        requests.post(url, json=request_data)


# Implement POST /reply
# Receives: {"timestamp": int, "sender_id": int}
# Rule 3: Update clock, increment replies_received.
# If replies_received == NUM_WORKERS - 1, signal all_replies.
app.post("/reply")
def acknowledgeRequest(ack: ReplyRequest):
    global clock, replies_received
    clock = max(ack.timestamp, clock) + 1
    replies_received = replies_received + 1

    if replies_received == NUM_WORKERS - 1:
        all_replies.set()

# --- Other Endpoints ---

# Implement GET /state
# Must return: {"worker_id": ..., "clock": ..., "state": ...,
#               "request_timestamp": ..., "replies_received": ...,
#               "deferred_count": ...}
app.get("/state")
def getState():
    global clock, state, request_timestamp, replies_received, deferred_queue
    return StateResponse(worker_id=WORKER_ID, clock=clock, state=state, request_timestamp=request_timestamp, replies_received=replies_received, deferred_count=len(deferred_queue))


# Implement POST /start
# Must: loop NUM_ORDERS times, acquire, get available item,
#        call POST /process-order with idempotency_key, release.
#        Stop early if no items available.
# Must return: {"status": "completed", "worker_id": ..., "orders_processed": ...}
app.post("/start")
def start():
    global clock
    for i in range(NUM_ORDERS):
        clock = clock + 1
        acquire()
        clock = clock + 1
        print("[Worker {}, clock = {}] Requesting available items from Inventory Service".format(WORKER_ID, clock))
        url = INVENTORY_URL + "/reply/inventory/available"
        available_items = requests.get(url)

        if available_items.json().get("count") > 0:
            clock = clock + 1
            idempotency_key = "worker-{}-order-{}".format(WORKER_ID, i+1)
            print("[Worker {}, clock = {}] Processing order from Inventory Service".format(WORKER_ID, clock))
            url = INVENTORY_URL + "/inventory/process-order"
            process_order_request = {
                "worker_id": WORKER_ID,
                "item_id": available_items.json()[0].get("item_id"),
                "idempotency_key": idempotency_key
            }
            requests.post(url, json=process_order_request)

        clock = clock + 1
        release()

    clock = clock + 1
    print("[Worker {}, clock = {}] Retrieving order summary from Inventory Service".format(WORKER_ID, clock))
    url = INVENTORY_URL + "/inventory/summary"
    orders_processed = requests.get(url)
    return StartResponse(status="completed", worker_id=WORKER_ID, orders_processed=orders_processed)


# Implement GET /peers
# Must return: {"worker_id": ..., "peers": [...]}
app.get("/peers")
def get_peers():
    peers = []
    for worker in range(NUM_WORKERS):
        if worker != WORKER_ID:
            peers.append(get_peer_url(worker))

    return PeersResponse(worker_id=WORKER_ID, peers=peers)
