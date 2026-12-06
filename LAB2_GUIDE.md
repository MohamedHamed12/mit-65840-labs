---
title: "MIT 6.5840 Lab 2 — Key/Value Server and Distributed Locks"
tags: [distributed-systems, go, rpc, concurrency, linearizability, mit-65840]
course: "MIT 6.5840 Spring 2026"
reference_commit: "35f40bc3229a45abe0811675dacf83dfc6761d25"
---

# MIT 6.5840 Lab 2 — A step-by-step engineering guide

This independent study guide follows the Spring 2026 lab and the learning journey from a single-machine key/value service to a distributed lock that tolerates lost RPC messages. It is designed to be read in order, with a terminal and a clean copy of the official starter code beside you. Write the code yourself, run each checkpoint, and explain the invariants before moving on.

> **Academic integrity:** Read the [MIT collaboration policy](https://pdos.lcs.mit.edu/6.824/labs/collab.html). Current or prospective course students must follow its restrictions on viewing and sharing solutions. This guide teaches design, pseudocode, small Go examples and verification rather than reproducing full submission-ready source files. The repository is public at the time of writing; do not browse its completed solution commits if the course policy applies to you. Use the official starter instead. This is a personal study guide, not official MIT course material.

**Sources:** [Official Lab 2](https://pdos.csail.mit.edu/6.824/labs/lab-kvsrv1.html), [Spring 2026 schedule](https://pdos.csail.mit.edu/6.824/schedule.html), [Go tour](https://go.dev/tour/), [Go memory model](https://go.dev/ref/mem), [Porcupine](https://github.com/anishathalye/porcupine). Repository-specific names and behavior below were inspected at the reference commit above. Diagrams, scenarios and exercises are explanatory examples. The completed implementation has been merged; this document does not certify that its tests have passed.

## Table of contents

1. [How to study and set up](#0-how-to-study-and-set-up)
2. [Foundations and API contract](#1-foundations-and-api-contract)
3. [Phase 1 — Reliable KV server and Clerk](#phase-1--reliable-kv-server-and-clerk)
4. [Phase 2 — Concurrent writes and linearizability](#phase-2--concurrent-writes-and-linearizability)
5. [Phase 3 — Reliable distributed lock](#phase-3--reliable-distributed-lock)
6. [Phase 4 — Unreliable RPC](#phase-4--unreliable-rpc)
7. [Phase 5 — Retries and ErrMaybe](#phase-5--retries-and-errmaybe)
8. [Phase 6 — Unreliable distributed lock](#phase-6--unreliable-distributed-lock)
9. [Phase 7 — Full verification](#phase-7--full-verification)
10. [Phase 8 — Correctness and final check-off](#phase-8--correctness-and-final-check-off)
11. [Practice and answers](#practice-and-answers)
12. [Quick reference and transition to Raft](#quick-reference-and-transition-to-raft)

## 0. How to study and set up

### 0.1 The problem you will solve

A client wants to store and retrieve information on another machine. Multiple clients may update the same key concurrently; their messages can be lost. We need an API that prevents duplicated successful writes when an RPC is retried. We then use that API to coordinate clients competing for a shared resource.

The lab is deliberately **not** a replicated database. One server owns the entire in-memory map. Server crashes, durable storage, consensus and replica recovery belong to later labs.

### 0.2 Study workflow

For every phase:

1. Read the contract and predict the behavior of a small example.
2. Trace the state and identify the invariant.
3. Write pseudocode on paper.
4. Implement only the relevant function in Go.
5. Run a focused test.
6. Investigate the first failure, not its downstream symptoms.
7. Run regression tests.
8. Explain why the design works and what it cannot guarantee.

Official lab exercises are reliable KV, reliable lock, unreliable KV and unreliable lock. Our eight teaching phases split them further to make reasoning and testing manageable.

| Phase | Work | Exit checkpoint |
|---|---|---|
| 1 | Map, mutex, versioned server API and basic Clerk | Basic reliable test |
| 2 | Contention, memory use and linearizability | Reliable concurrency and memory tests |
| 3 | Lock representation, acquisition and release | Four reliable lock tests |
| 4 | Network failure semantics | Trace request/reply loss |
| 5 | Safe retransmission and ambiguous results | Unreliable KV tests |
| 6 | Resolve ambiguous lock operations | Unreliable lock and deterministic regression tests |
| 7 | Full suite and stress runs | Record actual results |
| 8 | Safety, liveness, limitations and oral exam | Explain unfamiliar failure scenarios |

### 0.3 Environment

Use the course starter and instructions rather than starting from this repository's finished implementation. From the lab repository root:

```bash
git status --short --branch
go version
cd src
make RUN="-run '^TestReliablePut$'" kvsrv1
```

The initial skeleton is expected to fail because its methods are not implemented. A failure at the first Put is not necessarily a network issue: a stub Clerk may return an error without making any RPC.

The Makefile normally builds the server daemon with Go's race detector, then runs the selected package tests:

```text
go build -race -o main/kvsrv1d main/kvsrv1d.go
cd kvsrv1 && go test -v -race ...
```

The target for lock tests is `lock1`. Running raw `go test` without building the daemon may fail because the executable is absent or stale. Use make unless deliberately investigating the harness. The Makefile has a legacy Go/MacOS race-detector exception; verify the printed command.

If you use GitHub Codespaces, the typical project path is `/workspaces/mit-65840-labs/src`. Use `git status` before switching branches. Do not reset or discard your work to follow a tutorial.

### 0.4 Source map

| File relative to repository root | Responsibility |
|---|---|
| src/kvsrv1/rpc/rpc.go | Error values, version type, RPC messages |
| src/kvsrv1/server.go | State, Get/Put handlers, server construction |
| src/kvsrv1/client.go | Clerk, RPC retry policy |
| src/kvsrv1/lock/lock.go | Distributed locking on the Clerk interface |
| src/kvsrv1/test.go | Constructs test server and Clerks |
| src/kvsrv1/kvsrv_test.go | Official KV tests; this repository adds one contention test |
| src/kvsrv1/lock/lock_test.go | Official lock tests |
| src/kvsrv1/unreliable_test.go | Additional concurrent unreliable KV test |
| src/kvsrv1/lock/ambiguous_test.go | Additional deterministic ambiguous-lock test |
| src/kvtest1/kvtest.go | Workload helpers, JSON encoding, counters |
| src/kvtest1/porcupine.go | History recording and linearizability checking |
| src/models1/kv.go | Sequential model used by Porcupine |
| src/tester1/clnts.go | Client endpoints and forwarding calls |
| src/labrpc/labrpc.go | Simulated network |
| src/main/kvsrv1d.go | Server daemon entry |
| src/Makefile | Builds and runs the tests |

The production implementation is concentrated in three files: server.go, client.go and lock/lock.go. Do not modify the official RPC API or weaken the tests to make a broken implementation pass.

### 0.5 Architecture

```mermaid
flowchart TD
    A[Application A] --> LA[Lock A]
    B[Application B] --> LB[Lock B]
    LA --> CA[Clerk A]
    LB --> CB[Clerk B]
    CA --> N[Simulated RPC network]
    CB --> N
    N --> S[Single KV server]
    S --> M[Mutex-protected map of value and version]
```

A client can also call its Clerk directly. The lock is a library on top of the Clerk; the server never needs to know which key represents a lock. This layering is important: network uncertainty is handled by the Clerk, version atomicity by the server, and application-specific recovery by the lock.

## 1. Foundations and API contract

### 1.1 RPC is not an ordinary function call

A local Go call runs in one process. An RPC sends an encoded request to another process, where a handler executes, then sends an encoded reply. Go pointers to RPC arguments and replies refer to local objects; the network transfers encoded data, not shared memory.

```mermaid
sequenceDiagram
    participant A as Application
    participant C as Clerk
    participant N as Network
    participant S as KV server
    A->>C: Get(k)
    C->>N: Call KVServer.Get
    N->>S: Decode and dispatch
    S-->>N: Encoded reply
    N-->>C: Decode into reply object
    C-->>A: value, version, error
```

In the repository, tester.Clnt.Call obtains a per-server endpoint and forwards to ClientEnd.Call. The latter sends a request and waits for its result. The boolean result says whether a reply was obtained, not whether the application operation was successful.

### 1.2 The state

For each string key, store a pair of string value and unsigned version. Imagine this map:

| Key | Value | Version |
|---|---|---:|
| inventory | 50 | 3 |
| currency | EGP | 1 |

Versions are per key, not global, not timestamps and not client IDs. A successful Put increments only that key's version, even if the value itself is unchanged.

### 1.3 Read the RPC definitions

Open rpc/rpc.go before writing code. Understand each field:

| Type or field | Meaning |
|---|---|
| rpc.Err | Named string error/status type, not Go's built-in error interface |
| rpc.OK | Operation accepted |
| rpc.ErrNoKey | Requested key does not exist |
| rpc.ErrVersion | Conditional write rejected due to version mismatch |
| rpc.ErrMaybe | Clerk-only ambiguous write outcome |
| rpc.Tversion | Named uint64 version type |
| GetArgs.Key | Which key to read |
| GetReply.Value | Stored value on success |
| GetReply.Version | Stored version on success |
| GetReply.Err | Application status |
| PutArgs.Key | Target key |
| PutArgs.Value | Replacement value |
| PutArgs.Version | Expected version before the write |
| PutReply.Err | Application status |

ErrWrongLeader and ErrWrongGroup are reserved for later labs. The single server does not return ErrMaybe; the Clerk produces it. RPC message fields are exported (capitalized) so the RPC encoder can see them.

### 1.4 Contract: every branch matters

| Existing state | Request | Reply | State afterward |
|---|---|---|---|
| Missing | Get(k) | ErrNoKey | Missing |
| Missing | Put(k, A, 0) | OK | (A, 1) |
| Missing | Put(k, A, 3) | ErrNoKey | Missing |
| (A, 1) | Get(k) | OK, A, 1 | (A, 1) |
| (A, 1) | Put(k, B, 0) | ErrVersion | (A, 1) |
| (A, 1) | Put(k, B, 1) | OK | (B, 2) |
| (B, 2) | Put(k, B, 2) | OK | (B, 3) |
| (B, 3) | Put(k, C, 8) | ErrVersion | (B, 3) |

A missing key is not the same as an existing key whose value is the empty string. Version zero authorizes **creation** only when the key is absent. An existing key requires its actual version.

### 1.5 Worked example: prevent a lost update

Two clients read quantity 10 at version 4. Each wants to subtract 1.

Without a conditional write both can store 9, losing one subtraction. With a version check, A stores 9 at version 5; B's write using version 4 fails. B must reread 9 at version 5, recompute 8, and submit a new logical write with version 5. The final quantity is 8 at version 6.

This is optimistic concurrency control, conceptually compare-and-swap. It is not a transaction across multiple keys.

**Checkpoint:** What should Put(k, X, 0) return after k has been created? Why does the server not silently overwrite it?

## Phase 1 — Reliable KV server and Clerk

### 1.1 Go building blocks

Review these before implementing.

```go
type sample struct {
    value string
    count uint64
}

m := make(map[string]sample)
v, exists := m["missing"]
```

The second result of a map lookup distinguishes absence from a zero-value entry. Reading a nil map is allowed, but assigning into one panics. Allocate each server's map in its constructor. A zero-value sync.Mutex is ready to use; never copy it after use.

A struct value is copied out of a map. Mutating a local struct copy does not update the map; assign the new struct back. Go strings are immutable. A variable named exactly like its type can shadow that type inside the same scope. In our initial work, using a local named entry prevented the expression entry{...} from resolving to a type. A name such as current avoids this collision.

### 1.2 Design server state

Open server.go.

| Design element | Purpose |
|---|---|
| entry | Groups value and version so they form one state |
| entry.value | Stored string |
| entry.version | Stored rpc.Tversion |
| KVServer.mu | Serializes access to the map |
| KVServer.data | Map from string key to entry |
| MakeKVServer | Allocates an independent empty map |
| StartKVServer | Creates a server object and exposes it to the supplied RPC harness |

Do not store a per-client request table. The version mechanism will prevent duplicate successful writes without additional memory proportional to clients.

**Your task:** define those two structs and initialize the map. Leave supplied server bootstrap code intact.

### 1.3 Implement the Get handler

Signature:

```go
func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply)
```

A method has a receiver (kv), the decoded request (args), and a pointer to the reply that the RPC framework will encode. It does not need to return the reply as a Go return value.

Pseudocode:

```text
GET:
    enter critical section
    arrange for unlock on every exit
    lookup the key, obtaining value and existence
    if missing:
        set reply status to ErrNoKey
        return
    copy both fields to reply
    set reply status to OK
    leave critical section
```

Line-by-line reasoning in implementation order:

1. Lock kv.mu before touching the map.
2. Defer its Unlock immediately; early returns will still release it.
3. Use a comma-ok lookup using args.Key.
4. On a missing key, set reply.Err and return; do not invent a value.
5. Copy the stored string into reply.Value.
6. Copy the corresponding stored version into reply.Version.
7. Set rpc.OK only once the result has been prepared.

Why does a read need the mutex? A Go map is not safe for concurrent reads and writes, and both fields must describe the same state. A read that observes a new value paired with an old version would violate the API.

### 1.4 Implement the Put handler

Signature:

```go
func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply)
```

Decision diagram:

```mermaid
flowchart TD
    A[Acquire mutex and read entry] --> B{Key exists?}
    B -->|No| C{Expected version zero?}
    C -->|Yes| D[Create at version 1]
    C -->|No| E[ErrNoKey]
    B -->|Yes| F{Expected equals stored version?}
    F -->|Yes| G[Replace value and increment version]
    F -->|No| H[ErrVersion]
    D --> I[OK]
    G --> I
    I --> J[Unlock on return]
    E --> J
    H --> J
```

Line-by-line reasoning:

1. Acquire the same mutex used by Get and defer its release.
2. Read the current entry and existence flag.
3. If absent, inspect the requested version.
4. Reject nonzero creation requests with ErrNoKey; do not insert anything.
5. For a valid creation, create an entry with the requested value and version 1.
6. Report success and return immediately from the creation branch.
7. If present, compare the stored version to args.Version.
8. On mismatch, report ErrVersion without changing state.
9. On a match, replace the map entry, using the old stored version plus one.
10. Report OK. The deferred unlock releases the critical section.

The comparison and mutation must be one atomic operation from other goroutines' point of view. Do not unlock between them. Avoid incrementing the stored version on any rejection.

**Exercise:** draw the state after a sequence of Put(k,A,0), Put(k,B,0), Put(k,C,1), Get(k). Check the answer against the API table.

### 1.5 Implement the reliable Clerk

Open client.go. The Clerk holds a tester.Clnt pointer and server name. MakeClerk stores them and returns an interface that promises Get and Put methods. The interface hides the concrete transport from the lock.

For Get:

1. Construct a GetArgs with the key.
2. Declare a fresh GetReply.
3. Invoke the supplied Call method with service name KVServer.Get, the argument pointer and reply pointer.
4. If a response arrives, return the value, version and status.
5. Never treat a zero-initialized reply as valid when Call returns false.

For Put:

1. Construct PutArgs with the original key, value and expected version.
2. Declare a fresh PutReply.
3. Use the service name KVServer.Put and pointer arguments.
4. On a delivered response, return reply.Err, not a hardcoded OK.

An example of the transport boundary (not the entire method):

```go
ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
```

The ampersand takes a pointer; the RPC helper fills the local reply object. The Go method name must match the registered server handler. A false result is addressed properly in Phase 5; the final repository already implements retry loops in both Clerk methods.

**Common mistakes:** incorrect method name; not passing reply by pointer; unexported RPC fields; returning ErrNoKey from a stub; ignoring the returned status; forgetting to initialize the map.

### 1.6 First test and debugging

```bash
gofmt -w kvsrv1/server.go kvsrv1/client.go
make RUN="-run '^TestReliablePut$'" kvsrv1
```

Read TestReliablePut: it creates k at version 0, checks the stored value/version, rejects a stale version 0 write, rejects a nonzero-version write to missing y, then reads y and expects ErrNoKey.

When the test fails, inspect the first assertion. Is the Clerk issuing an RPC? Does the handler execute? Which branch does it take? Which reply field is incorrect? If the daemon is missing, use the Makefile rather than changing the algorithm.

**Exit checkpoint:** explain why the first successful creation ends at version 1, and why no failure branch may change the state.

## Phase 2 — Concurrent writes and linearizability

### 2.1 Two competing writers

```mermaid
sequenceDiagram
    participant A as Client A
    participant S as Server
    participant B as Client B
    A->>S: Get(k)
    S-->>A: initial, v1
    B->>S: Get(k)
    S-->>B: initial, v1
    A->>S: Put(A, v1)
    Note over S: A, v2
    S-->>A: OK
    B->>S: Put(B, v1)
    S-->>B: ErrVersion
```

The winner is unspecified. Exactly one write can succeed using that expected version. The final value must equal the winner's requested value and the version must be 2.

A stale application-level attempt can reread, recompute its intended update and start a new write. That is different from retrying the same RPC after network loss. Do not conflate these two retry levels.

### 2.2 Why a mutex around each individual access is insufficient

Consider a broken algorithm:

```text
lock; read current; unlock
if expected equals current.version:
    lock; replace entry; unlock
```

No map access is unprotected, but A and B can both read version 1 before either writes. Both pass the check and both report OK. This is a logical atomicity failure, even if the Go race detector reports no data races.

The correct critical section includes lookup, validation and mutation. For successful Put the map assignment is the linearization point. For a rejected Put it is the protected check that determines the rejection. For Get it is the protected read of the entry.

### 2.3 Build a focused contention test

Our additional test is named TestConcurrentSameVersionPut in kvsrv1/kvsrv_test.go. Write a test from this specification before looking at completed code.

1. Create a reliable test server using MakeTestKV(t, true).
2. Defer ts.Cleanup to release server and network resources.
3. Name the test run with ts.Begin.
4. Use a Clerk to create k with value initial and expected version 0. Fail if creation fails.
5. Create two independent Clerks. Each will write A or B with expected version 1.
6. Create an unbuffered channel of empty structs as a start gate.
7. Define a small result struct carrying the requested value and status.
8. Create a result channel with capacity 2.
9. Launch one goroutine per Clerk. Each waits for the gate, performs its write and sends its result.
10. Close the gate. Every receiver can now proceed.
11. Receive exactly two results. Count OK, retain the winning value, allow ErrVersion, fail on anything else.
12. Assert exactly one OK.
13. Read k. Assert OK, version 2 and the winner's actual value.

Go concepts illustrated:

```go
start := make(chan struct{})
results := make(chan int, 2)
go func() {
    <-start
    results <- 1
}()
close(start)
```

Closing a channel wakes all current receivers, and future receives also proceed immediately. Sending a single empty struct wakes only one receiver. A gate makes goroutines eligible to run together but does not guarantee simultaneous execution or force a particular interleaving. Passing the Clerk and value as goroutine parameters makes the captured inputs explicit. A buffered results channel allows both writers to report without waiting for an immediate receive.

**Do not** coordinate this test using arbitrary sleeps. Check final state after both result receives.

```bash
make RUN="-run '^TestConcurrentSameVersionPut$'" kvsrv1
```

This is an additional repository test, not an original MIT requirement.

### 2.4 Understand the ten-client test

TestPutConcurrentReliable starts ten clients, targets the same key for a workload interval of one second, and collects their results.

Follow these functions in kvtest1/kvtest.go:

| Function | What to understand |
|---|---|
| SpawnClientsAndWait | Creates per-client result channels, starts workers, waits the workload interval, sends stop signals, receives all results |
| runClient | Creates a Clerk, invokes the worker, reports result, deletes Clerk |
| OneClientPut | Initializes local per-key versions to 0; repeatedly performs OnePut; counts confirmed and ambiguous outcomes |
| OnePut | Sends JSON containing client ID and expected version; validates allowed errors; reads latest state; returns on OK or ErrMaybe; otherwise retries after ErrVersion with fresh version |
| PutJson | JSON-encodes the input and records the logical Put |
| GetJson | Reads and records a logical Get; decodes the value into a supplied pointer; returns version |
| CheckPutConcurrent | Aggregates counters and compares them with final version |

Important subtlety: this helper's done channel receives one stop signal per client; it is not closed as in our two-client start gate. A worker finishes its in-progress logical operation before noticing the stop signal, so one second is a workload duration, not a hard deadline.

EntryV contains Id and V. V is the version supplied by the writer, not the incremented version stored by the server. The helper has a partial value sanity check after a confirmed write and a read of exactly the next version; its current condition uses AND between the two mismatches, so it does not reject every possible individual field mismatch. The broader tests and your own assertions are still useful.

Reliable invariant for a key initially absent:

    final version = total number of confirmed successful Put calls

A rejected write contributes zero. A successful write contributes exactly one. The test also runs the history checker.

```bash
make RUN="-run '^TestPutConcurrentReliable$'" kvsrv1
```

### 2.5 Linearizability

A history is linearizable if the operations can be explained by a legal sequential execution that preserves real-time precedence. If operation X completes before operation Y starts, X must precede Y in that explanation. Overlapping operations may be ordered either way if their results remain legal.

Example of a legal history:

| Operation | Start | End | Result |
|---|---:|---:|---|
| A: Put(k,A,0) | 1 | 5 | OK |
| B: Get(k) | 2 | 4 | ErrNoKey |
| C: Get(k) | 6 | 7 | A,1 |

B overlaps A and may be ordered before A. C begins after A finishes and must see the effect of A unless another successful write intervenes. If C instead returned ErrNoKey in this history, the history would be illegal under the full API specification.

Linearizability is stronger than simply ending with the right version. Two operations may return impossible values despite correct aggregate counts.

### 2.6 What Porcupine actually checks here

Open kvtest1/porcupine.go and models1/kv.go. The test helpers record a logical operation's input, output, call time, return time and client ID. A mutex protects the history slice; Read copies the slice before checking. The model partitions operations by key, begins each key at empty value/version zero, and defines sequential transitions.

The particular supplied model at our reference commit:

- For Get, compares the returned **value** to the model value. It does not independently validate Get's returned version or error.
- For Put at a matching model version, accepts OK or ErrMaybe and advances model state.
- For Put at a mismatched model version, accepts ErrVersion or ErrMaybe and leaves state unchanged.

Do not claim that this model checks every field of every RPC. Supplement it with explicit API assertions.

CheckOperationsVerbose can report Legal, Illegal or Unknown. Illegal fails the test. Unknown is a timeout; the supplied wrapper prints a message and allows the test to continue. That is not a proof that the history is legal.

A further implementation detail: the file's comment says the time.Since(t0) approach uses monotonic time, but t0 is created using time.Unix, which does not carry a monotonic reading. Do not use that comment as evidence of a monotonic-clock guarantee.

The recorder only includes operations routed through recording helpers, such as PutJson and GetJson. A direct call to a Clerk is not automatically a full Porcupine history entry.

When visualization is available, use the supplied environment options, for example:

```bash
VIS_ENABLE=always VIS_FILE=/tmp/lab2-history.html make RUN="-run '^TestPutConcurrentReliable$'" kvsrv1
```

Whether an output file is produced also depends on the checker's annotation/finalization conditions. Inspect any generated file and test output. On illegal histories, the default wrapper attempts to write a diagnostic visualization.

### 2.7 Memory efficiency test

TestMemPutManyClientsReliable creates 20,000 Clerks and sends nonzero-version writes to missing k before measuring memory, to force client endpoint allocation. It then writes one key 20,000 times with successive versions and a 1,000-character value. It measures the server's memory before and after and compares growth to a small allowance of ten bytes per client.

The point: maintaining a separate deduplication table entry for each Clerk is not required for versioned writes. Server state should primarily grow with stored keys and values, not with the number of historical clients. This is a workload-specific memory check, not a universal proof of memory complexity.

```bash
make RUN="-run '^TestMemPutManyClientsReliable$'" kvsrv1
make RUN="-run Reliable" kvsrv1
```

**Exit checkpoint:** explain a data-race-free implementation that is still non-linearizable and why version comparison must remain inside the mutex.

## Phase 3 — Reliable distributed lock

### 3.1 Why a local mutex is not enough

A mutex coordinates goroutines in a process sharing that mutex object. Separate processes or machines cannot share an ordinary sync.Mutex. They need a common service to arbitrate access.

```mermaid
flowchart LR
    A[Client A] --> S[KV server]
    B[Client B] --> S
    S --> K["key = inventory-lock; value = owner; version = epoch"]
```

Use one KV key per named lock. An absent key or existing empty string represents an available lock; a nonempty owner token represents a held lock. Empty values are valid KV values.

### 3.2 Design Lock and MakeLock

File: kvsrv1/lock/lock.go.

The constructor receives a kvtest.IKVClerk and lockname. The existing interface exposes only Get and Put. The lock should use it rather than access server internals or the tester's network.

| Field | Why necessary |
|---|---|
| ck | Talk to the shared KV service |
| lockname | Identify the resource |
| owner | Identify this lock instance |

A and B both use inventory as their lockname but have distinct owner tokens. A third lock named payments is independent even if created with the same Clerk. Our implementation uses kvtest.RandValue(16), which generates a nonempty random alphabetic token. Uniqueness is probabilistic, not mathematically guaranteed; reasoning assumes no collision.

Constructor steps:

1. Allocate a Lock object.
2. Store the supplied Clerk.
3. Store the exact name.
4. Generate one stable owner token per instance.
5. Return the pointer. Do not perform an RPC in the constructor.

### 3.3 Acquire reliably

Motivation: reading an empty value is insufficient. Two clients can both see it. The conditional Put is what actually obtains exclusive ownership.

```text
Repeat:
    read lock state
    if absent, attempt creation at version zero
    if present and available, attempt replacement at observed version
    if held, wait
    return only after a successful conditional write
    on failure, retry with a new read
```

Implementation walkthrough:

1. Start an indefinite loop (the API has no timeout result).
2. Get the lock key using the embedded Clerk.
3. If the key is missing, use version 0 explicitly.
4. Permit an acquisition write only if missing or the read succeeded and the value is empty.
5. Attempt to store the stable owner token with that version.
6. Return on OK; this is the reliable-network success condition.
7. On contention or an occupied lock, continue polling.
8. Sleep for a short interval between unsuccessful attempts; the repository uses 10 ms. This limits busy polling but does not guarantee fairness.

```mermaid
flowchart TD
    A[Get lock] --> B{Missing or available?}
    B -->|Yes| C[Conditional Put owner]
    B -->|No| D[Wait briefly]
    C --> E{OK?}
    E -->|Yes| F[Return acquired]
    E -->|No| D
    D --> A
```

### 3.4 Release reliably

The owner must not delete the key or overwrite a lock now held by another client. Instead it conditionally writes the empty string while retaining version history.

Implementation walkthrough:

1. Read the current owner and version.
2. If the key is missing, return without writing.
3. If the read succeeded and the owner differs, return without writing.
4. If the read succeeded and matches our owner, attempt a version-checked write of the empty string.
5. Return on OK.
6. Otherwise wait briefly and retry from a fresh read.

The current implementation chooses a no-op for release of a lock not held by this instance. The intended calling protocol pairs successful acquisitions with releases. This is not a reentrant lock; calling Acquire again while holding the same lock can wait forever.

### 3.5 Trace a complete lifecycle

| Event | Stored value | Version |
|---|---|---:|
| Before use | Absent | Conceptual 0 |
| A creates and acquires | A | 1 |
| B sees A and waits | A | 1 |
| A releases | Empty string | 2 |
| B acquires | B | 3 |
| B releases | Empty string | 4 |

A successful acquire and a successful release are each one KV write. The version must not reset on release. If it reset, an old delayed write could become valid again, an ABA-like failure.

### 3.6 Correctness argument

Assume one live server, monotonically increasing versions without wraparound, unique owner tokens, cooperative callers, sequential use of each lock instance, and no arbitrary writes to the lock key.

- If two clients observe the same available version, only one conditional Put can succeed.
- If the key is occupied, another legitimate client does not attempt to replace the owner.
- Release verifies ownership and uses the observed version, so a stale release cannot erase a newer owner's acquisition.

Safety means two legitimate clients do not simultaneously hold the same lock. Liveness means progress is possible when RPCs eventually succeed, the owner releases, and contenders get execution opportunities. Individual starvation is still possible; fairness and recovery from a crashed owner are not guaranteed.

### 3.7 Reliable lock tests

From src:

```bash
make RUN="-run '^TestReliableBasic$'" lock1
make RUN="-run '^TestReliableNested$'" lock1
make RUN="-run '^TestOneClientReliable$'" lock1
make RUN="-run '^TestManyClientsReliable$'" lock1
```

The first test uses one acquisition/release. The second holds two different lock names simultaneously and changes acquisition/release order. The third repeatedly exercises one client. The fourth uses ten competing clients for a two-second workload interval.

Read oneClient in lock_test.go: it acquires a shared lock, checks a separate sentinel key l0 is empty, writes its client ID into l0, waits 10 ms to widen the critical-section overlap opportunity, clears l0 using the next version, and releases. If two clients enter concurrently, the sentinel can expose that violation. The test permits OK or ErrMaybe for the sentinel writes; under its intended mutual-exclusion assumptions no competing writer should be changing that sentinel at the same time.

**Exit checkpoint:** why are lockname and owner different? Why must the release preserve the key version?

## Phase 4 — Unreliable RPC

### 4.1 Inspect the real network simulator

Read labrpc/labrpc.go, especially ClientEnd.Call and Network.processReq.

The normal endpoint path encodes a request, sends it to the network, waits for a reply and returns a boolean indicating whether it received one. In the unreliable simulator the handler may not run, or it may run and the response can be discarded. processReq can also simulate delay, unavailable endpoints and optional long reordering.

In the inspected code, when unreliable and connected, a random test drops about 10% of requests before dispatch. A separate random test drops about 10% of replies after the handler has run, conditional on reaching that stage. These are simulator probabilities, not guarantees about real networks or a promise that each schedule occurs in every test.

### 4.2 Three histories

```mermaid
sequenceDiagram
    participant C as Clerk
    participant S as KV server
    C->>S: Put(B, v5)
    Note over S: B, v6
    S-->>C: OK
```

Successful RPC: server changed state and caller knows it.

```mermaid
sequenceDiagram
    participant C as Clerk
    participant S as KV server
    C-xS: Put(B, v5) dropped
    Note over S: A, v5
    Note over C: Call returns false
```

Lost request: no mutation; caller receives no reply.

```mermaid
sequenceDiagram
    participant C as Clerk
    participant S as KV server
    C->>S: Put(B, v5)
    Note over S: B, v6
    S-xC: OK dropped
    Note over C: Call returns false
```

Lost response: mutation happened, but caller receives the same failure indication.

**Key distinction:** transport status false is not a server status such as ErrNoKey or ErrVersion. It means no usable reply arrived. Retrying after false is not automatically safe for arbitrary operations.

### 4.3 Ambiguous completion and duplicate effects

Imagine a non-idempotent withdrawal: starting with 500, withdrawing 100 succeeds but loses its reply. Repeating the unconditional withdrawal takes another 100, leaving 300 instead of 400.

For this lab's conditional writes, sending the same version again cannot apply a second successful change after the first increment. A lost request can still be retried successfully; a lost response can leave uncertainty about what happened.

| Term | Meaning |
|---|---|
| At-most-once successful effect | Zero or one successful application of the logical request |
| At-least-once | One or more executions under stated delivery assumptions |
| Exactly-once | Exactly one effect; requires stronger conditions than our API provides |
| Idempotent effect | Repetition has the same intended state effect |
| Ambiguous completion | Caller does not know whether a requested effect occurred |

The handler may execute more than once to reject duplicate requests. The guarantee is at most one **successful state mutation**, not at most one RPC handler invocation. A retry can change the response from OK to ErrVersion, so response idempotence is not implied.

**Exercise:** predict the version if a retry incorrectly increments its expected version after no reply. Initial version 5, first write succeeded, reply lost. Explain why the resulting version 7 is wrong.

## Phase 5 — Retries and ErrMaybe

### 5.1 Get retries

Get has no state-changing effect. A retry may observe a later value, but the resulting read can be linearized within the original logical call interval.

Walk through Clerk.Get:

1. Build the request once from the original key.
2. Enter a retry loop.
3. Allocate a fresh reply each attempt.
4. Invoke Call using the same key.
5. On false, continue without inspecting the reply.
6. On true, return the delivered value, version and status.

In this lab, the server returns OK or ErrNoKey for Get. Do not loop forever on a definitive missing-key response.

### 5.2 Put retries

The expected version belongs to the logical request. It is immutable across transport retries.

```mermaid
flowchart TD
    A[Build immutable request; no prior failure] --> B[Send RPC]
    B --> C{Reply received?}
    C -->|No| D[Remember failed attempt]
    D --> B
    C -->|Yes| E{ErrVersion and prior failure?}
    E -->|Yes| F[Return ErrMaybe]
    E -->|No| G[Return server status]
```

Line-by-line design:

1. Populate PutArgs once with key, value and version.
2. Create a boolean retry-history flag initially false. It is local to one call, not shared between calls.
3. Start the retry loop.
4. Create a new reply for the current attempt.
5. If Call fails, mark the flag true and continue.
6. If a delivered reply is ErrVersion and the flag is true, return ErrMaybe.
7. Otherwise return the server's reply unchanged.

Why not return ErrMaybe on every ErrVersion? A first successfully delivered rejection with no previous failed attempt is definite. Why not return ErrMaybe after every retry? The retry can actually succeed; delivered OK confirms success. ErrNoKey is also a definitive status under this lab's no-delete, no-state-loss model. Only the ambiguous stale-version case requires ErrMaybe.

| Earlier failed RPC? | Delivered status | Clerk result |
|---|---|---|
| No | OK | OK |
| No | ErrVersion | ErrVersion |
| No | ErrNoKey | ErrNoKey |
| Yes | OK | OK |
| Yes | ErrVersion | ErrMaybe |
| Yes | ErrNoKey | ErrNoKey |

### 5.3 At-most-once proof

Suppose a logical Put carries expected version n. If it succeeds, the new stored version becomes n+1 (creation is the n=0 case). Subsequent successful writes can only increase the version. A retransmission still carries n, so it cannot meet the version condition again. If the first attempt never reaches the server, a retry may perform the write once. The reasoning assumes no deletion/recreation, state loss or counter wraparound.

A higher-level application may intentionally issue a new logical Put after rereading and recomputing. That is allowed, but it is **not** a transport retransmission of the previous logical request.

### 5.4 Why a general Get cannot always resolve ErrMaybe

Start with x=(old,5). A sends Put(A,5), B also writes.

| Step | History H1: A succeeds | History H2: A never succeeds |
|---|---|---|
| A first attempt | Stores A at 6, reply lost | Request lost |
| B writes | Stores B at 7 using version 6 | Stores B at 6, then B at 7 |
| A retries original v5 | ErrVersion | ErrVersion |
| A's Clerk result | ErrMaybe | ErrMaybe |
| Fresh Get | B,7 | B,7 |

Both histories produce the same observations to A, yet its write executed only in H1. No amount of inspecting just the final value and version necessarily reconstructs what happened. A server-side per-request result history could provide more information, at a memory and persistence cost that this lab intentionally avoids.

### 5.5 Original unreliable KV test

```bash
make RUN="-run '^TestUnreliableNet$'" kvsrv1
```

TestUnreliableNet runs 100 successive expected versions with one writer. It uses PutJson to encode integer i. For each logical version it begins at i=0. If ErrMaybe occurs, it tries the same version again with a different illustrative integer i. Since it is the only writer using that current version, ambiguity here implies that the first write has happened. Later attempts must not modify the state. The test checks the final decoded value remains 0 and version is try+1, and requires that at least one ErrMaybe occurred. It checks the recorded history using Porcupine.

Note that the test's follow-up PutJson calls are distinct application calls, not internal transport retries; the Clerk itself never changes the original arguments when retransmitting.

### 5.6 Additional concurrent unreliable KV test

The original single-writer test does not explore ambiguity from competing writers. Our extra TestPutConcurrentUnreliable uses the same workload harness as the reliable case, but selects an unreliable network.

Write the test in the kvsrv1 package:

1. Create a test server with reliable=false and defer cleanup.
2. Start ten clients for a one-second workload using SpawnClientsAndWait.
3. Each runs OneClientPut on the one shared key k.
4. Collect all returned ClntRes values.
5. Sum Nok and Nmaybe independently.
6. Read the final JSON value and version with GetJson using a fresh Clerk and an EntryV decode destination.
7. Require the final version to be at least Nok and at most Nok+Nmaybe.
8. Check the recorded history with a ten-second checker budget.

Why these bounds? Starting from a missing key, each confirmed write adds one version; each ambiguous call adds zero or one. Definitely rejected calls add zero. All writers are counted. There are no other writes, so:

    Nok <= final version <= Nok + Nmaybe

For Nok=30 and Nmaybe=10: versions 30, 35 and 40 are valid by this invariant; 29 and 41 are not. The invariant is necessary, not sufficient for full correctness.

The supplied CheckPutConcurrent helper uses equality in the reliable case and only the upper bound in its unreliable branch. Our extra test explicitly checks both bounds.

```bash
make RUN="-run '^TestUnreliableNet$' -count=5" kvsrv1
make RUN="-run '^TestPutConcurrentUnreliable$' -count=5" kvsrv1
make kvsrv1
```

If writing the additional test on the official starter, create it yourself; the exact custom test is not required by MIT.

**Exit checkpoint:** explain why adding one to the version after a failed RPC violates at-most-once, and why ErrMaybe cannot always be converted to a definite result.

## Phase 6 — Unreliable distributed lock

### 6.1 The reliable implementation has a liveness bug

A successful acquisition may have an ambiguous result. If the old Acquire loop accepts only OK, it can wait forever on a lock that it itself acquired.

```mermaid
sequenceDiagram
    participant A as Client A
    participant S as KV server
    A->>S: Get(lock)
    S-->>A: empty, v5
    A->>S: Put(owner A, v5)
    Note over S: owner A, v6
    S-xA: OK lost
    A->>S: Retry same Put
    S-->>A: ErrVersion
    Note over A: Clerk returns ErrMaybe
    loop Old Acquire polls forever
        A->>S: Get(lock)
        S-->>A: owner A, v6
    end
```

Safety alone is not enough. Here the lock prevents others from entering, but its rightful owner cannot progress.

### 6.2 Why ownership resolves this particular ambiguity

Ordinary KV values can be overwritten by subsequent writers. A legitimate held lock cannot be overwritten by another legitimate contender; only its holder can release it. With distinct owner IDs and sequential use of each lock instance, finding our owner token after an ambiguous acquisition proves we acquired and still hold the lock.

After an ErrMaybe, read the owner:

| Current result | Meaning/action |
|---|---|
| OK, our owner | We hold the lock; return from Acquire |
| OK, another owner | We do not own it; wait and retry |
| OK, empty | Available; retry using a fresh version |
| ErrNoKey | No existing lock; retry creation through normal path |

A later read is required; ErrMaybe by itself must never authorize entering the critical section.

Implementation change: retain the reliable acquisition state machine, but distinguish Put outcomes. For OK, return. For ErrMaybe, perform a Get; return only when its status is OK and owner matches. For every other outcome or unmatched owner, continue the existing wait/retry loop. Go's blank identifier (_) discards the version in the recovery read because only current ownership matters here.

```mermaid
flowchart TD
    P[Conditional acquisition Put] --> R{Result}
    R -->|OK| A[Acquired]
    R -->|ErrMaybe| G[Read owner]
    R -->|Other rejection| W[Wait then retry]
    G --> Q{OK and own token?}
    Q -->|Yes| A
    Q -->|No| W
```

Do not write a second owner using an invented newer version to resolve uncertainty. Do not reset the stable owner token while an operation is unresolved.

### 6.3 Release already recovers ambiguity

Trace a release from (A,5):

1. A reads its own token and version 5.
2. A's conditional write of the empty string succeeds, storing (empty,6).
3. The reply is lost; a retransmission at version 5 receives ErrVersion.
4. The Clerk reports ErrMaybe.
5. Release loops and reads the current owner.
6. If it is empty, the operation is finished.
7. If B acquired in the meantime, the read shows B; A must return without modifying B's lock.
8. If the first release did not happen and the owner is still A, the next loop can retry with the observed version.

```mermaid
sequenceDiagram
    participant A as Client A
    participant S as KV server
    participant B as Client B
    A->>S: Put(empty, v5)
    Note over S: empty, v6
    S-xA: OK lost
    B->>S: Put(B, v6)
    S-->>B: OK
    A->>S: Retry Put(empty, v5)
    S-->>A: ErrVersion
    A->>S: Get(lock)
    S-->>A: B, v7
    Note over A: No longer owner; return
```

Under the stated assumptions, no change to the reliable Release loop is needed. A different token is not an error that calls for forcibly clearing the key.

### 6.4 Safety and liveness review

- A successful conditional acquisition is the linearization point, even if the successful response was lost.
- A recovery read confirms an earlier acquisition; it does not create a second acquisition.
- A valid release linearizes at its successful clearing write.
- Rejected stale requests do not mutate state.
- An occupied key cannot be acquired by a distinct legitimate owner.
- Lost messages can delay progress, but a lost successful acquisition reply no longer causes self-deadlock.

This does not guarantee progress during a permanent partition, owner crash or server failure; nor does it guarantee bounded waiting or fairness.

### 6.5 Deterministic regression test: ambiguous completion

Random network tests are valuable but cannot guarantee an exact failure schedule. Test the lock's recovery directly at the Clerk interface.

Design a small wrapper that embeds kvtest.IKVClerk. Go promotes the embedded interface's Get and Put methods. Define your own Put method to override the promoted Put; forward to the embedded interface explicitly and convert successful results to ErrMaybe. All other statuses remain unchanged. Get is forwarded automatically.

```go
type exampleWrapper struct {
    kvtest.IKVClerk
}
```

This demonstrates interface embedding and the decorator/test-double pattern. The wrapper models the Clerk's uncertain result after a successful state mutation. It does not inject actual packet loss or test the Clerk retry mechanism itself.

Write TestLockAmbiguousPut in the lock package (same package so its test can inspect an owner token):

1. Start a reliable test server and defer cleanup.
2. Create a normal Clerk for independent observations.
3. Wrap it to report successful writes as ErrMaybe.
4. Construct lock A using the wrapped Clerk; construct lock B on the same lock name using a separate normal Clerk.
5. Acquire A. Check stored value equals A's owner and version is 1.
6. Release A. Check stored value is empty and version is 2.
7. Acquire and release B to demonstrate the resource is usable by someone else.
8. Repeat the complete cycle. A's next acquisition is version 5; its release is version 6.
9. In a strengthened exercise, explicitly check B's owner and versions 3 and 4 (and 7 and 8 on the second cycle). The repository test instead asserts A's exact versions across both cycles and exercises B's acquire/release.

Add a bounded Go test timeout because the old bug would cause the synchronous Acquire call to hang.

```bash
make RUN="-run '^TestLockAmbiguousPut$' -timeout=30s" lock1
```

Expected regression behavior: before the fix, the wrapped successful acquisition reports ErrMaybe and the old Acquire waits indefinitely; after the fix it can verify ownership and continue. These are expected behaviors from the design, not recorded test results.

Optional challenge: implement a separate scripted Clerk that returns ErrMaybe without applying the write (because another client obtained that version). Assert Acquire does not return until it actually owns the lock. This covers the other ambiguity branch, not covered deterministically by the successful-write wrapper.

### 6.6 Actual unreliable network tests

```bash
make RUN="-run '^TestOneClientUnreliable$'" lock1
make RUN="-run '^TestManyClientsUnreliable$'" lock1
make lock1
```

The first verifies repeated single-client operations despite randomized losses. The second tests contention plus losses using the sentinel critical section. The deterministic regression and actual-network tests complement each other.

**Exit checkpoint:** explain why a general KV read cannot resolve ambiguity but the lock protocol can, and why a release retry must never erase another client's owner token.

## Phase 7 — Full verification

### 7.1 Test inventory at the reference commit

The official suite has ten tests; this repository adds three. Run from src.

| Package | Test | Main property |
|---|---|---|
| kvsrv1 | TestReliablePut | API branches |
| kvsrv1 | TestConcurrentSameVersionPut (extra) | Exactly one winner |
| kvsrv1 | TestPutConcurrentReliable | Concurrent writes and modeled history |
| kvsrv1 | TestMemPutManyClientsReliable | Memory growth |
| kvsrv1 | TestUnreliableNet | Retry semantics and at-most-once effect |
| kvsrv1 | TestPutConcurrentUnreliable (extra) | Confirmed/ambiguous counts and modeled history |
| lock | TestReliableBasic | Basic acquisition/release |
| lock | TestReliableNested | Named-lock independence |
| lock | TestOneClientReliable | Repeated use |
| lock | TestManyClientsReliable | Mutual exclusion |
| lock | TestOneClientUnreliable | Lost-message handling |
| lock | TestManyClientsUnreliable | Contention and lost-message handling |
| lock | TestLockAmbiguousPut (extra) | Deterministic ambiguous success |

### 7.2 Commands

```bash
make kvsrv1 lock1
make RUN="-run 'Concurrent|Unreliable' -count=20" kvsrv1
make RUN="-run 'Unreliable|Ambiguous|ManyClients' -count=20" lock1
```

Adjust repetitions to available time and compute. Random schedules improve coverage but do not prove all interleavings. The final full-suite run should include the memory test. The default make target also runs later labs; use named targets so unfinished Raft code does not confuse the Lab 2 verification.

Before committing your own solution, run gofmt on your changed Go files and inspect git diff. Do not modify official tests to avoid failures.

### 7.3 Understand verification layers

| Tool or method | Detects | Does not guarantee |
|---|---|---|
| Functional assertions | Wrong status, value, version | All interleavings |
| Version accounting | Lost/duplicate successful writes in workload | Full history legality |
| Go race detector | Observed unsynchronized memory accesses | Logical atomicity or linearizability |
| Porcupine | Legality of recorded history against supplied model | Unobserved histories, fields absent from model, timeout results |
| Deterministic wrapper | Recovery on specifically injected ambiguous outcomes | Real transport behavior |
| Randomized fault tests | Some realistic loss/contention schedules | Every possible failure |
| Invariant reasoning | Correctness under explicitly stated assumptions | That implementation actually matches design |

### 7.4 Debugging checklist

| Symptom | Investigate first |
|---|---|
| Put ErrNoKey on initial v0 | Stub Clerk, incorrect missing-key branch |
| entry is not a type | Local variable shadowed struct type |
| Assignment to entry in nil map | Missing constructor initialization |
| RPC always fails | Service name, endpoint, daemon, exported message fields |
| Both writers return OK | Check and mutation split across lock boundaries |
| Version greater than number of logical successful writes | Duplicate write accepted or changed retry arguments |
| ErrMaybe never observed | Fault test not unreliable, retries missing, or too few randomized attempts |
| Acquire hangs after lost response | Own token not verified after ErrMaybe |
| Release clears B's lock | Missing ownership or version check |
| Data race | Shared map or result counters accessed without synchronization |
| No tests to run | Wrong package target, exact test name or regex |
| Test can't launch daemon | Build it through the repository Makefile |
| Porcupine Unknown | Time budget exhausted; do not report proven legality |

When debugging: read the failing assertion, identify the earliest invalid transition, reconstruct a minimal schedule, propose the smallest correction, rerun that test, then rerun earlier tests. A longer sleep is not a correctness fix.

### 7.5 Record evidence

Fill this table after running the commands; do not substitute expected output for actual output.

| Check | Command or commit | Result |
|---|---|---|
| Reliable KV | make RUN="-run Reliable" kvsrv1 | Pending |
| Unreliable KV | make RUN="-run Unreliable" kvsrv1 | Pending |
| Reliable locks | make RUN="-run Reliable" lock1 | Pending |
| Unreliable locks | make RUN="-run Unreliable" lock1 | Pending |
| Deterministic lock test | TestLockAmbiguousPut | Pending |
| Full race-enabled suite | make kvsrv1 lock1 | Pending |
| Repeated stress tests | Chosen regex/count | Pending |

In the original learning journey, the changes were merged but complete execution logs were not independently verified. This guide adds no claim that the suite passes.

## Phase 8 — Correctness and final check-off

### 8.1 Invariants

| Invariant | Mechanism | Counterexample if removed |
|---|---|---|
| Server state initialized | Allocate per-server map | Nil-map assignment panics |
| Reads observe coherent state | Same mutex as writes | Concurrent map race or inconsistent pair |
| Versions advance exactly once per successful write | Atomic version validation/update | Two writers succeed at one version |
| Rejection has no effect | Return before mutation | Failed request changes state |
| Retransmission uses same request | Immutable arguments across attempts | Version 7 after duplicate logical write |
| Ambiguity reported only when warranted | Per-call retry flag | False certainty or unnecessary ErrMaybe |
| Only one valid lock owner | Conditional available-to-held transition | Two critical sections overlap |
| Only own lock cleared | Check owner and version | Delayed release erases another holder |
| Ambiguous acquire verified | Read own token | Self-deadlock or false ownership |
| Lock version preserved | Clear value instead of deleting | Old request becomes valid again |

These arguments assume server state is not lost, counters do not wrap, callers obey the lock protocol, owner tokens do not collide, and a lock instance is not used for concurrent/reentrant acquisition.

### 8.2 Complexity and trade-offs

With fixed-size keys/values, Go map lookup and replacement are expected O(1). Server state grows with the number and size of stored keys/values, not with a separate permanent table of client IDs. The mutex serializes all map operations, which is simple and correct for the lab but limits throughput. Serialization, hashing large strings, memory allocation and mutex contention add costs.

Clerk memory per logical call is constant in number of retries; time is proportional to RPC attempts and their latency. Acquire additionally depends on polling, ownership duration and contention; there is no finite worst-case bound. Release similarly may need retries. Each distinct lock name consumes a KV entry that remains present after release. Random owner generation is not a cryptographic authorization mechanism.

### 8.3 Production limitations

- One in-memory server is a single point of failure.
- No replication, durable log or recovery after server state loss.
- Permanent network failures can block operations indefinitely.
- The lock has no lease, fencing token exposed to downstream resources, crash recovery or fairness.
- All clients must cooperate; this is not a security boundary.
- No cross-key transactions or guaranteed exactly-once application processing.
- Fixed 10 ms polling may be inefficient for heavy contention.
- Version overflow and owner-token collision are excluded by the teaching model.

Production designs must separately address these concerns. Adding a timeout or lease carelessly can break mutual exclusion if an old owner keeps acting after its authority expires. Fencing requires the protected resource to reject obsolete authority.

## Practice and answers

Attempt the questions before reading the corresponding answers. These cover the original learning conversation plus additional edge cases.

<details>
<summary>1–10: API and Go fundamentals</summary>

1. Why use a struct for the stored entry? **Answer:** the value and version describe the same logical state, simplifying coherent reads and replacements.
2. Why use comma-ok lookup? **Answer:** the zero value is not proof a key exists; empty strings are legitimate data.
3. What happens on reading versus writing a nil map? **Answer:** lookup returns a zero value and false; assignment panics.
4. Why initialize the map in MakeKVServer rather than a package global? **Answer:** each server has independent state and lifetime; globals break isolation.
5. What is the first stored version? **Answer:** 1, after successful creation with expected version 0.
6. Missing key with expected version 4? **Answer:** ErrNoKey and no insertion.
7. Existing version 3 with expected version 0? **Answer:** ErrVersion and unchanged state.
8. Why use a mutex in Get? **Answer:** protect concurrent map access and observe a coherent pair.
9. Why defer Unlock? **Answer:** it releases the mutex on every normal return path, including errors.
10. What causes entry is not a type? **Answer:** a local variable named entry shadows the type; use a different local name.

</details>

<details>
<summary>11–18: Concurrency and testing</summary>

11. A and B both Put with expected version 5. Can both report OK? **Answer:** no, the first successful write advances the version to 6.
12. Why not increment B's local version after ErrVersion? **Answer:** it does not know the latest value/version; other clients may have advanced several times. Reread and recompute.
13. Why close a start channel instead of sending once? **Answer:** closing broadcasts to all receivers; one send is consumed by one receiver.
14. Does a start gate force an exact overlap? **Answer:** no; scheduling remains nondeterministic.
15. Why collect the winning value as well as count OK? **Answer:** the final data must reflect the successful request, not just the correct version.
16. Can race-free code violate linearizability? **Answer:** yes; individually locked read and write with an unlocked validation gap permit two successful writes.
17. What does Porcupine Unknown mean? **Answer:** its time budget ended without a definitive result; the wrapper may allow the test to pass, but it is not proof.
18. Why does the memory test use one key and many clients? **Answer:** it isolates unwanted per-client server growth from legitimate growth in number of stored keys.

</details>

<details>
<summary>19–28: RPC ambiguity</summary>

19. Does Call=false mean the request never executed? **Answer:** no, the response might have been lost after execution.
20. Does Call=true mean Put succeeded? **Answer:** no, inspect the delivered reply.Err.
21. Why is Get retry safe? **Answer:** it does not mutate server state; its final observation can occur later in the logical call interval.
22. Why preserve the original Put arguments across retries? **Answer:** a successful attempt consumes its expected version.
23. If the first write at version 5 succeeded and a retry incorrectly uses 6, what happens? **Answer:** it may succeed again, producing version 7 and a duplicated effect.
24. What does ErrMaybe mean? **Answer:** an ambiguous outcome; the logical write may have happened or not.
25. Why not return ErrMaybe for an initial delivered ErrVersion? **Answer:** no prior attempt could have applied the request, so rejection is definite.
26. A first RPC is lost, then a retry returns OK. What should the Clerk return? **Answer:** OK; successful completion is now confirmed.
27. Can Get always disambiguate an ordinary Put? **Answer:** no, later writers can obscure which earlier operation happened.
28. With 80 confirmed writes and 20 ambiguous writes starting absent, what final versions are possible by the counting invariant? **Answer:** 80 through 100 inclusive; that alone does not prove full correctness.

</details>

<details>
<summary>29–38: Distributed locks</summary>

29. Why does sync.Mutex not coordinate separate processes? **Answer:** their mutex objects live in separate address spaces.
30. Why separate lockname from owner? **Answer:** one identifies the resource; the other identifies its holder.
31. Why generate a stable owner token? **Answer:** it lets the lock recognize its own ambiguous acquisition/release results.
32. Why not immediately return when Get sees the lock empty? **Answer:** another contender can see the same state; a conditional write decides ownership.
33. Why not delete the key on release? **Answer:** retained increasing version prevents stale writes from matching a reset state.
34. What deadlocks the reliable Acquire under a lost response? **Answer:** it polls an occupied key owned by itself without recognizing its acquisition.
35. What may a lock do on ErrMaybe? **Answer:** read current ownership and return only if its distinct token is present and Get succeeded.
36. A successfully releases but loses the reply, B acquires before A reads again. What should A do? **Answer:** return without changing B's ownership.
37. Is the lock reentrant or fair? **Answer:** neither is guaranteed.
38. What if the owner crashes? **Answer:** without recovery/leases the lock can remain held indefinitely.

</details>

<details>
<summary>39–45: Advanced reasoning and design</summary>

39. Does a correct version invariant prove a correct history? **Answer:** no; values or read ordering may still be illegal.
40. Does a successful acquisition recovery read itself acquire a lock? **Answer:** no; it confirms an earlier successful conditional write.
41. Why can a deterministic wrapper test ErrMaybe without an unreliable network? **Answer:** the lock depends on the Clerk interface, so a decorator can inject ambiguous results after actual writes.
42. What does the wrapper fail to test? **Answer:** actual transport retry behavior and, in the provided wrapper, ambiguous outcomes where the write did not execute.
43. Can you safely use the same owner token across unrelated clients? **Answer:** no; one may mistake the other's ownership for its own and enter.
44. Why are versions not a complete production fencing solution here? **Answer:** the protected external resource would need to validate authority, not merely trust that a client once acquired a KV lock.
45. What fundamentally changes when the single server is replicated? **Answer:** peers must agree on a durable, ordered command history despite failures; consensus is required, not just a mutex and per-key versions.

</details>

### Design challenges

- Write a pure local state-machine test that enumerates every row of the Put contract without networking. Compare its coverage with the RPC integration tests.
- Design a deterministic two-client interleaving that breaks a server which releases its mutex between checking and updating.
- Extend the ambiguous Clerk test with a rejected acquisition reported as ErrMaybe. Explain how to bound the test's wait without changing the production API.
- Propose a production lock using fencing tokens; explain why lease expiration alone is unsafe.
- Explain which guarantee survives when the network loses every message forever: safety may survive, while progress cannot be guaranteed.

## Quick reference and transition to Raft

### One-minute mental model

```text
KV server:
    map[key] = value + monotonically increasing version
    mutex protects validation AND mutation
    missing + expected 0 creates version 1
    successful matching Put increments once

Clerk:
    retry the original RPC after transport failure
    OK confirms success
    initial ErrVersion is definite rejection
    ErrVersion after a failed RPC becomes ErrMaybe

Distributed lock:
    missing or empty = available
    nonempty owner token = held
    conditional Put acquires
    ErrMaybe -> verify ownership
    conditional clear releases
    never erase a different owner
```

### Before starting Lab 3

A single KV server can provide linearizable operations while alive, but it cannot maintain service and data through loss of its in-memory state. Replicating the map without an agreement protocol is not enough: two servers could accept conflicting writes in different orders.

```mermaid
flowchart LR
    C[Clients] --> L[Raft leader]
    L --> R1[Follower 1]
    L --> R2[Follower 2]
    L --> M[Ordered committed log]
```

Raft introduces terms, elections, majority quorums, replicated logs, commitment, persistent state and snapshots. Lab 3 implements the consensus layer; Lab 4 will use it to build a fault-tolerant KV service with semantics related to Lab 2.

Before advancing, be able to explain all of these in your own words: atomicity, the version invariant, the difference between RPC failure and operation rejection, ErrMaybe, why ownership resolves ambiguous acquisition, and why race freedom is not linearizability.

**Next:** [Official Lab 3 — Raft](https://pdos.csail.mit.edu/6.824/labs/lab-raft1.html). Start by understanding why a majority must agree before a replicated operation can be considered committed.
