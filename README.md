# Event-Driven Architecture on AWS — A Mini-Research Study

[![AWS EventBridge](https://img.shields.io/badge/AWS-EventBridge-FF9900?logo=amazonaws&logoColor=white)](https://aws.amazon.com/eventbridge/)
[![Amazon SQS](https://img.shields.io/badge/Amazon-SQS-FF4F8B?logo=amazonaws&logoColor=white)](https://aws.amazon.com/sqs/)
[![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900?logo=awslambda&logoColor=white)](https://aws.amazon.com/lambda/)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](order_processor.py)

> **TL;DR** — Event-driven systems promise that no message is lost, but the
> delivery contract is *at-least-once*: the same message can arrive twice.
> This study simulates 10,000 orders (5% duplicate delivery, 2% transient
> failure per attempt) across three consumer designs. A naive consumer
> double-processed **479** orders. The textbook "claim the event ID first"
> idempotency pattern double-processed **0** — but silently **lost 188**
> orders whose first attempt failed. Claiming *and releasing the claim on
> failure* got **0 lost, 0 doubled**. The one-line difference between
> "exactly-once effect" and "zero-times processing" is a `release()` in the
> exception path.

![Event-driven order pipeline: producer, EventBridge bus, SQS queues, Lambda consumers, DynamoDB idempotency store and DLQs](architecture.svg)

---

## 1. The question

Think of a restaurant kitchen. A waiter (the producer) pins order tickets on
a rail (the event bus) instead of shouting at each cook. Cooks (consumers)
take tickets when they are ready. That decoupling is the whole appeal of
event-driven architecture: the waiter never waits for the kitchen, and a
busy grill station does not block the salad station.

But the rail has a quirk: occasionally the *same ticket is pinned twice*,
and occasionally a cook drops a ticket mid-preparation. In AWS terms,
Amazon SQS standard queues deliver messages **at-least-once** and unordered,
and Lambda invocations can fail transiently. So the research question is
concrete:

> **Under at-least-once delivery plus transient failures, which consumer
> design gives an exactly-once *effect* — every order fulfilled once, none
> lost, none doubled?**

## 2. Background, in plain words first

- **Event** — a fact about the past: `OrderCreated`. Past tense, no
  "please" inside. Zero to many services may react; nobody replies.
- **Command** — an instruction to one receiver: `ChargeCard`. If exactly
  one service must handle it and you need an answer, it is a command, not
  an event — use a queue or a direct API call.
- **Event bus (EventBridge)** — the rail. It matches rules on the event
  pattern and routes copies to whoever subscribed. It does not know or
  care what subscribers do.
- **Queue (SQS)** — a buffer in front of each consumer. It absorbs traffic
  spikes and, crucially, *redelivers* a message when processing fails.
- **Idempotency** — doing the same thing twice has the same effect as doing
  it once, like pressing an elevator button that is already lit. The usual
  implementation: before acting, atomically *claim* the event's ID in
  DynamoDB with a conditional write (`attribute_not_exists(event_id)`).
  Only the first claim wins, even under concurrency.
- **Dead-letter queue (DLQ)** — after `maxReceiveCount` failed attempts
  (here 5), a poison message is parked in a DLQ instead of retrying
  forever. Alarm on its depth; redrive after the fix.

The trap this study exposes hides inside the idempotency bullet: claiming
*before* acting is necessary to block concurrent duplicates — but if the
action then fails, the claim remains, and every SQS redelivery is mistaken
for a duplicate and skipped. At-least-once delivery quietly becomes
zero-times processing.

## 3. Architecture

Events flow left to right; nothing calls anything directly (see diagram
above):

| Piece | Job | In this study |
|---|---|---|
| Producer | Emits facts | Order API publishes `OrderCreated.v1` to EventBridge |
| Event bus | Routes by pattern | EventBridge rules fan out to per-consumer queues |
| Queue | Buffers + redelivers | SQS standard queue per consumer, DLQ after 5 receives |
| Consumer | Reacts, scales alone | Lambda: fulfilment, payment, notification |
| Idempotency store | Atomic claim | DynamoDB conditional write on `event_id`, 7-day TTL |

**Choreography vs orchestration:** choreograph the happy path (services
react to events, no central brain), orchestrate the money path (a Step
Functions saga drives steps and compensations explicitly). Choreography
couples loosely but debugs by tracing an event trail; orchestration knows
every step but gives one execution history.

## 4. Method

[`order_processor.py`](order_processor.py) implements the producer, the
DynamoDB claim store, and the Lambda consumer, plus a deterministic
simulation (`--simulate`, seed 42, no AWS credentials needed):

- 10,000 orders; each delivered once, plus a duplicate with probability 5%.
- Each processing attempt fails transiently with probability 2%; SQS then
  redelivers, up to 5 receives, after which the message goes to the DLQ.
- Three consumer designs are compared on identical random streams:
  **naive** (no idempotency), **claim-first** (claim, never release), and
  **claim+release** (claim; on failure, delete the claim so the retry can
  re-claim — this repository's `handle_once`).
- An order counts as *lost* if its side effect ran 0 times, *doubled* if
  it ran 2+ times.

```bash
python order_processor.py            # duplicate + poison-message demo
python order_processor.py --simulate # the 10,000-order comparison below
```

## 5. Results

Base case — 10,000 orders, 5% duplicates, 2% transient failures:

| Consumer design | Lost (0×) | Double-processed (2×+) |
|---|---:|---:|
| Naive (no idempotency) | 0 | **479** |
| Claim-first, never release | **188** | 0 |
| **Claim + release on failure** | **0** | **0** |

Sensitivity — the failure mode scales with whichever rate you raise:

| Scenario | Naive doubled | Claim-first lost | Claim+release lost / doubled |
|---|---:|---:|---:|
| Duplicates 1% / failures 2% | 93 | 188 | 0 / 0 |
| Duplicates 20% / failures 2% | 2,033 | 188 | 0 / 0 |
| Duplicates 5% / failures 10% | 494 | 994 | 0 / 0 |
| Duplicates 5% / failures 30% | 515 | 2,988 | 25 / 0 |

Reading the table: duplicates hurt only the naive design; failures hurt
only claim-first — and they hurt *linearly*, losing roughly the failure
rate of all orders (188 ≈ 2% of 10,000; 994 ≈ 10%; 2,988 ≈ 30%).
Claim+release loses orders only when all 5 retries fail (25 orders at an
extreme 30% failure rate, i.e. 0.3⁵ ≈ 0.24% — those land in the DLQ, where
they are visible and redrivable, instead of vanishing silently).

## 6. The fix, in code

```python
def handle_once(detail, store, effect=fulfill_order):
    event_id = detail["event_id"]
    if not store.claim(event_id):        # DynamoDB conditional write
        return "duplicate"               # at-least-once struck: skip
    try:
        effect(detail["order"])          # the real side effect
    except Exception:
        store.release(event_id)          # <-- the line that saves 188 orders
        raise                            # SQS redelivers; retry re-claims
    return "processed"
```

Two companion details in the same file:

- **Partial batch failures.** The Lambda handler returns
  `batchItemFailures` (with `ReportBatchItemFailures` on the event source
  mapping), so SQS retries only the failed records — neighbours that
  already succeeded are not redelivered because one record failed.
- **TTL on claims.** Idempotency records expire after 7 days, bounding the
  table size and the replay window.

## 7. Best practices

- Key idempotency on the *side effect* (`event_id`), claim atomically
  before acting, and release the claim if the effect did not complete.
- Use SQS FIFO + `MessageGroupId` only where ordering truly matters
  (payments), never by default — FIFO caps per-group throughput.
- Every queue gets a DLQ, a CloudWatch alarm on DLQ depth, and a redrive
  runbook. A DLQ nobody watches is just a slower way to lose messages.
- Register event schemas (EventBridge Schema Registry) and version event
  types (`OrderCreated.v1`); break schemas loudly, not silently.
- Backpressure: batch size + batching window on the event source mapping,
  reserved concurrency as a circuit breaker for downstream dependencies.

## 8. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Card charged twice | At-least-once treated as exactly-once | Atomic claim on `event_id` before the effect |
| Orders vanish, no errors | Claim kept after a failed attempt; retries skipped as duplicates | Release the claim in the exception path (§6) |
| One bad message retries forever | No DLQ / no `maxReceiveCount` | Redrive policy to DLQ + depth alarm |
| Whole batch redelivered repeatedly | Handler raises instead of reporting per-item failures | Return `batchItemFailures` |
| Consumer stalls, queue grows | Downstream throttling, no concurrency cap | Reserved concurrency + batching window |

## 9. Limitations

- The simulation models independent duplicates and failures; real incidents
  correlate (a deploy can fail 100% of attempts for minutes), which makes
  DLQ + redrive — not retries alone — the real safety net.
- Release-on-failure is safe only when the side effect *did not* complete.
  If the effect may have completed before the failure (e.g. the payment
  API timed out after charging), releasing can double-process; then the
  downstream call itself must accept an idempotency key.
- Ordering, schema evolution, and cross-region delivery are discussed but
  not simulated; FIFO behaviour in particular deserves its own study.

## 10. References

- Amazon SQS Developer Guide — at-least-once delivery, visibility timeout,
  dead-letter queues and redrive.
- AWS Lambda Developer Guide — SQS event source mapping,
  `ReportBatchItemFailures` partial batch responses.
- Amazon EventBridge User Guide — event patterns, Schema Registry.
- DynamoDB Developer Guide — conditional writes
  (`attribute_not_exists`) and TTL.
- Hohpe & Woolf, *Enterprise Integration Patterns* — idempotent receiver,
  dead letter channel.

---

*Part of a daily CS/STEAM mini-research series. Run the simulation, change
the rates, and watch which design breaks first.*
