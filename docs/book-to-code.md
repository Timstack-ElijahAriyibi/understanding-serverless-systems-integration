# From the book to the code

Where each of the book's main ideas can be seen in this repository. Each stage README goes into more detail.

| Idea (chapter) | Where to look | What to notice |
| --- | --- | --- |
| Validate, then decide (3) | `stage-03-front-door/src/BrightHome.Orders/OrderValidator.cs` | The price is calculated by BrightHome, never taken from the request |
| Idempotency with a submission key (4) | `stage-04-remember-the-order/src/BrightHome.OrderFunctions/DynamoOrderStore.cs` | One conditional transaction writes the submission and the order, or neither |
| Queues, visibility, dead-letter queues (5) | `stage-05-queue/infra/`, `ReserveStockWorker.cs` | Maximum concurrency 2; a repeat uses the same external reference |
| Transactional Outbox (6) | `stage-06-outbox/src/BrightHome.Orders/Outbox.cs` | The order and its news in one transaction; the dispatcher's two steps |
| Publish/Subscribe and Idempotent Consumer (7) | `stage-07-events/src/BrightHome.Orders/Subscribers.cs` | Reporting counts once, in one transaction; the notifier ignores late, older news (two emails sent at the same moment are not ordered: see the comment) |
| Event streaming with Kafka (8) | The book only | Conceptual — not implemented in this edition |
| Workflow orchestration and Saga (9) | `stage-09-workflow/workflow/order-process.asl.json`, `WorkflowTasks.cs` | Each task is safe to run again; compensations have their own keys |
| Uncertain outcomes (2, 9) | `WorkflowTasks.CapturePaymentAsync` | A timeout leads to a lookup by key, never to a new key |
| Callbacks at awkward times (9) | `WorkflowTasks.HandleDispatchNoticeAsync` | Correlate, record, apply, then mark applied; a repeat of an unapplied notice applies it |
| Orders left behind (9, 13) | `OrderCoordinator.cs`, `stage-13-recovery/src/BrightHome.Orders/Recovery.cs` | "Already exists" is a question; a failed execution raises an alert |
| Replay, retention and reconciliation (13) | `stage-13-recovery/` | Replays refused by consumers with outside effects; TTLs match the book's figures; reconciliation also finds parcels that left while the order never recorded it |
| Testing, contracts and CI (14) | `stage-14-delivery/tests/`, `.github/workflows/ci.yml` | Tests named for business behavior; no AWS keys anywhere |
| Least privilege (11) | Each stage's `infra/` | Every function is granted only the table actions it uses |

Conceptual — not implemented in this edition: Kafka and MSK (Chapter 8), the mapping and Finance adapters (Chapter 10), real sign-in (Chapter 11), dashboards (Chapter 12), the AI assistant (Chapter 15), and a deployed end-to-end system (Chapter 16).
