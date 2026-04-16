# Lamport's Distributed Mutual Exclusion — Java Simulation

## Algorithm Overview

Lamport's Mutual Exclusion algorithm ensures that in a distributed system,
only ONE node can be in the critical section at any time — without a central
lock manager. It uses **logical clocks** and **message passing** to order requests.

### How It Works

| Phase     | Action |
|-----------|--------|
| REQUEST   | Node broadcasts `(REQUEST, timestamp, nodeId)` to all peers and adds itself to its own priority queue |
| REPLY     | Every peer immediately sends back a `REPLY` |
| CS Entry  | Allowed only when: ① our request is at the **head** of the priority queue AND ② we have **REPLYs from all** other nodes |
| RELEASE   | After leaving CS, broadcast `RELEASE` so peers remove our entry from their queues |

Tie-breaking: requests are ordered by **(timestamp, nodeId)** — guaranteeing
**mutual exclusion** and **fairness (FIFO ordering)**.

---

## Project Structure

```
LamportMutex/
├── Main.java      ← Simulation driver (configure TOTAL_NODES & ITERATIONS here)
├── Node.java      ← Full algorithm implementation (one thread = one node)
├── Message.java   ← Message types: REQUEST, REPLY, RELEASE
└── README.md
```

---

## Setup & Run

### Prerequisites
- Java JDK 17+ (uses switch expressions)

### Compile
```bash
cd LamportMutex
javac *.java
```

### Run
```bash
java Main
```

### Expected Output
```
╔══════════════════════════════════════════════════╗
║   Lamport's Mutual Exclusion — Java Simulation   ║
║   Nodes: 4     Iterations per node: 2            ║
╚══════════════════════════════════════════════════╝

  Node 0 → BROADCAST REQUEST  (clock=1)
  Node 1 → BROADCAST REQUEST  (clock=1)
  Node 2 ← REQUEST from Node 0  (clock=2)
  ...
★ Node 3 ENTERING critical section  [round 1]
★ Node 3 EXITING  critical section  [round 1]
  ...
══════════════════════════════════════════════════
  Simulation complete in 3241 ms
  All 4 nodes completed 2 CS entries each ✓
══════════════════════════════════════════════════
```

---

## Configuration (in Main.java)

| Variable       | Default | Description                    |
|----------------|---------|--------------------------------|
| `TOTAL_NODES`  | 4       | Number of simulated nodes      |
| `ITERATIONS`   | 2       | How many CS entries per node   |

---

## Key Concepts Demonstrated

- **Lamport Logical Clocks** — `clock = max(local, received) + 1`
- **Priority Queue Ordering** — by (timestamp, nodeId)
- **Message Passing** — via `BlockingQueue<Message>` (simulates network channels)
- **Mutual Exclusion Guarantee** — only one node in CS at a time
- **Fairness** — requests served in timestamp order (no starvation)

---

## Complexity

| Metric          | Value              |
|-----------------|--------------------|
| Messages per CS | **3(N-1)**         |
| Synchronization | Logical clocks only|
| Fault tolerance | None (basic version)|
