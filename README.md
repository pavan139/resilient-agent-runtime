# Resilient agent runtime

<!-- at-a-glance -->
[![ci](https://github.com/pavan139/resilient-agent-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/pavan139/resilient-agent-runtime/actions/workflows/ci.yml) ![license: MIT](https://img.shields.io/badge/license-MIT-blue)

| | |
| --- | --- |
| **Problem** | When an agent crashes between a side effect and its acknowledgement, a naive retry runs the effect twice. |
| **Result** | A transactional outbox/inbox with payload-bound deduplication passes 12/12 defined failure cases. |
| **Try it** | `pip install -e .` then `python -m resilient_runtime outbox-demo --output artifacts/ack-gap.json` |
<!-- /at-a-glance -->


The receiver commits a credit, and then the sender dies before it records the acknowledgement. On restart, the sender cannot tell whether the command already ran.

This implementation redelivers the same message. The receiver checks its retained inbox key and payload, then returns a duplicate receipt without adding another credit. Sender and receiver use separate SQLite databases; there is no transaction spanning them.

| Point in the replay | Sender | Receiver |
| --- | --- | --- |
| Workflow commits | Enqueue intent, ledger, checkpoint | No credit yet |
| Receiver commits, sender loses ACK | Inflight message | One inbox entry and seven fictional units |
| Dispatcher restarts | Second attempt, accepted ACK | Duplicate receipt; still seven units |
| Final allowed attempt loses ACK | Can end as a dead letter | Credit may already be committed |

As the last row shows, a dead letter does not prove that no effect occurred.

## Run the demo

```sh
python -m pip install -e .
python -m resilient_runtime outbox-demo --output artifacts/ack-gap.json
python -m resilient_runtime outbox-evaluate --output artifacts/delivery-cases.json
```

The [recorded replay](replays/outbox-demo.json) shows both durable stores before and after recovery. The protocol experiment passed 12/12 defined cases, including eight concurrent deliveries, an admission race, a payload conflict, an outage and restart, and an actual child-process exit after the receiver commits. That figure counts cases whose invariants held; it is not an availability percentage.

```mermaid
sequenceDiagram
    participant W as Workflow
    participant S as Sender SQLite
    participant D as Dispatcher
    participant R as Receiver SQLite
    W->>S: Commit intent, ledger, and checkpoint
    D->>S: Claim message with owner, epoch, and attempt
    D->>R: Deliver outside sender transaction
    R->>R: Commit inbox key and fictional credit
    R-->>D: Payload-bound receipt
    Note over D,R: Crash here loses the sender ACK
    D->>S: ACK only under the current lease
```

## Using the outbox

```python
from resilient_runtime import Action
from resilient_runtime.outbox import OutboxRuntime, Receiver, Dispatcher

with OutboxRuntime("workflow.sqlite") as workflow:
    workflow.submit("request-1", [Action("credit-1", tool="enqueue_credit", amount=7)])
    workflow.run("request-1")

with Receiver("receiver.sqlite") as receiver, Dispatcher("workflow.sqlite", receiver) as dispatcher:
    dispatcher.drain()
    print(receiver.snapshot())
```

When a workflow completes, its intent is durable, but that does not mean the receiver has applied it. Admission reserves future enqueue slots when a plan is submitted. The default backlog limit is 128 reserved or undelivered messages; delivery attempts are capped at five. Dead letters count against capacity until they are reconciled. Message identity includes a persistent sender namespace, workflow, and action; a changed payload cannot reuse an inbox key.

A lease epoch fences sender queue updates, but it cannot undo a receiver transaction. Cancellation stops uncommitted workflow actions; outbox intents that already committed can still be delivered. The `delivered` result flag means the sender accepted an ACK. A `False` result can leave the receiver's outcome unknown.

## Local execution and checks

The base `Runtime` also applies fictional credits inside a single database. Its effect, ledger, checkpoint, and event share a transaction; attempts are stored separately. Just before each action's transaction commits, it checks cancellation, deadlines, and lease ownership. Invocation deadlines are cooperative and cannot kill a stuck Python hook.

```sh
python -m resilient_runtime evaluate --output artifacts/local-faults.json
python -m unittest discover -s verification -v
```

The recorded local evaluation passes 31/31 scenarios. The full suite has 64 tests, including ones that cover separate connections, concurrent deliveries from multiple threads, and abrupt process exits.

```text
src/resilient_runtime/runtime.py             local workflow state machine
src/resilient_runtime/outbox.py              admission, delivery, and receiver inbox
verification/                               crash, lease, and transaction checks
workflows/example.json                      fictional plan and local limits
replays/                                    executed local and two-store reports
operations/outbox-protocol.md                failure matrix and assumptions
dev/check_runtime.py                        package and CLI verification
```

[Commit boundaries](operations/commit-boundaries.md), [failure regressions](operations/failure-regressions.md), [fault scenarios](operations/fault-scenarios.md), and [ACK-gap results](operations/ack-gap-results.md) describe the local and two-store guarantees separately. The transport is an in-process adapter between two durable SQLite files. The design assumes inbox retention, stable message identity, continued scheduling, and receiver availability. The code does not provide automatic reconciliation, authenticated transport, or cross-database atomicity. It also does not guarantee in all cases that each effect happens, or that it happens only once.
