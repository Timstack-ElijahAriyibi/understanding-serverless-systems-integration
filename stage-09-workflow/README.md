# Stage 9: Put dependent steps in the right order

This stage goes with **Chapter 9** of *Understanding Serverless Systems Integration*. The order coordinator no longer reserves stock itself. When OrderReceived arrives, it starts one **Step Functions** workflow per order, named `order-BH1042`. The workflow reserves stock, captures payment, requests shipment, and then waits, possibly for hours, for the warehouse's dispatch notice.

```mermaid
flowchart TD
  Q[order-coordinator queue] --> C[OrderCoordinator]
  C -->|StartExecution order-BH1042| SM[OrderProcess state machine]
  SM --> R[WarehouseReserve] --> RS[RecordOrderState]
  SM --> P[CapturePayment / ResolvePayment]
  SM --> S[RequestShipment]
  SM --> W[RegisterDispatchWait: task token]
  WH[Warehouse] -->|POST /partners/warehouse/dispatch-notices| DN[DispatchNotice]
  DN -->|SendTaskSuccess| SM
  RS --> T[(Orders table: order, outbox, notices, tokens)]
```

The definition is [`workflow/order-process.asl.json`](workflow/order-process.asl.json). It is the file the CDK stack deploys, and the same file the scenarios run.

## What this stage promises, and what it does not

| It does | It does not, yet |
| --- | --- |
| Starts a workflow only for an order that is still Received, with a fixed name and input | Map product codes from a table. The mapping is still fixed in code; see Chapter 10 |
| Treats ExecutionAlreadyExists as a question. A failed execution raises an **OrderStranded** alert instead of being treated as done | Recover orders by itself. Recovery is a person's decision (redrive or a named recovery execution; see below) |
| Uses the same operation key for every repeat: BH1042-RESERVE-1, -PAYMENT-1, -SHIP-1, -VOID-1, -RELEASE-1, -REFUND-1 | Talk to a real warehouse or payment provider. Both are simulated, in the PartnerSim table |
| Records each Record step's change and its events in one conditional transaction | Check partner signatures on callbacks. The callback route uses AWS IAM, like the rest of the API; see Chapter 11 |
| Treats a capture timeout as an unknown outcome: look up by key, then retry with the same key or hold for payment review | Alarm on "still Received after 10 minutes". That dashboard belongs to Chapter 12 |
| Records every dispatch notice first, so early, duplicate and late notices are all handled. Rejects a notice unless the warehouse accepted that exact shipment attempt for that order (SHIPMENT#BH1042-SHIP-1, recorded by RequestShipment). Marks a notice applied only once SendTaskSuccess is accepted; a repeat of an unapplied notice applies it | Treat a closed task as proof that a notice was applied. The order's state (Shipped or Delivered) decides. Nor does it handle, or test, a notice that arrives before BrightHome has saved the warehouse's acceptance: such a notice is rejected (404), and a real deployment would need the warehouse to retry it later |
| Grants `states:SendTaskSuccess` only to the two functions that need it. The action supports no resource-level permissions, so its resource is `*` | |
| Limits WarehouseReserve to two copies at a time (reserved concurrency) and retries throttling | |

## The files that are new or changed

| File | What it shows |
| --- | --- |
| `workflow/order-process.asl.json` | The OrderProcess state machine: retries, catches, compensations, the task token wait |
| `src/BrightHome.Orders/OrderCoordinator.cs` | Start once per order; describe the execution when the name is in use |
| `src/BrightHome.Orders/WorkflowTasks.cs` | Every task, each safe to run again: state checks, operation keys, conditional updates |
| `src/BrightHome.Orders/OrderStates.cs` | The moves an order may make, and the events each move publishes |
| `src/BrightHome.Orders/Payments.cs`, `Warehouse.cs` | The partner contracts BrightHome relies on |
| `src/BrightHome.OrderFunctions/WorkflowFunctions.cs` | The Lambda handlers for the tasks and for the dispatch-notice callback |
| `src/BrightHome.OrderFunctions/StepFunctionsGateway.cs` | StartExecution, DescribeExecution, SendTaskSuccess |
| `src/BrightHome.OrderFunctions/DynamoWorkflowRecords.cs` | DISPATCHNOTICE#, SHIPMENT#, TASKTOKEN# and OPERATION# items |
| `src/BrightHome.OrderFunctions/DynamoPaymentSimulator.cs` | The simulated payment provider |
| `src/BrightHome.Workflow.Local/LocalStepFunctions.cs` | A small **local stand-in** for Step Functions, used by the scenarios and tests (see below) |
| `infra/BrightHome.Stage09.Infra/Stage09Stack.cs` | The state machine, task functions, permissions, the callback route, two alarms |

## Part 1: run the scenarios, no AWS account needed

```sh
cd stage-09-workflow
dotnet run --project scenarios/BrightHome.Stage09.Scenarios
```

| Scenario | What you should observe |
| --- | --- |
| The successful path | Received, StockReserved, PaymentConfirmed, ShipmentRequested; then Shipped when the notice arrives. Revision 5, R501, P700, SH800 |
| E100 delivered twice | One execution |
| A late copy, a year-old copy, and a replay | Nothing started, because BH1042 is no longer Received |
| The payment reply is lost | The lookup finds P700. One charge |
| The outcome stays unknown | PaymentOutcomeUnknown, then retries; held for payment review if it never clears |
| A notice before the token is stored | Recorded first; the workflow finds it and completes |
| The same notice twice | The second copy is a duplicate. Nothing changes |
| A notice after the 48-hour timeout | Recorded as evidence. The order is on hold, and an alert is raised |
| No stock, a declined card, an expired reservation | Void BH1042-VOID-1; release BH1042-RELEASE-1; reserve again as BH1042-RESERVE-2, or refund BH1042-REFUND-1 |
| An execution fails before recording anything | The order stays Received. A repeated E100 raises OrderStranded. Redrive finishes it with one reservation |
| Two people recover the same order at once | The fixed recovery name lets only one execution through |
| A throttled call and a warehouse outage | Retried, with one lamp reserved |

### About the local runner

`LocalStepFunctions` runs the real definition file and calls C# methods in place of Lambda functions. It imitates these Step Functions behaviors:

- **Execution names:** the same name and input while running returns that execution. Otherwise a reused name is ExecutionAlreadyExists, and names free up 90 days after an execution closes.
- **Retry and Catch:** rules are matched by error name.
- **Task tokens:** `.waitForTaskToken` pauses until the token is returned or times out.
- **Redrive:** a failed execution restarts from the failed state.

It understands only the parts of the States Language this definition uses, and it does not wait in real time. **It is not Step Functions.** Behavior that matters, such as how Lambda reports error names, should be confirmed with a deployment.

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. This stage creates Lambda functions, DynamoDB tables, SQS queues, an EventBridge bus, a Step Functions state machine, CloudWatch alarms and an HTTP API. The workflow's waiting step costs nothing while it waits, but every state transition is charged. Delete the stack when you have finished.

```sh
cdk bootstrap      # once per account and Region
./build.sh
cdk deploy
export API_URL=<ApiUrl>

../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
sleep 15
../scripts/call.sh GET "$API_URL/orders/BH1042" C2207      # ShipmentRequested: the workflow is waiting

# Play the warehouse: send the dispatch notice
../scripts/call.sh POST "$API_URL/partners/warehouse/dispatch-notices" C2207 requests/08-dispatch-notice-BH1042.json
../scripts/call.sh GET "$API_URL/orders/BH1042" C2207      # Shipped
```

Open the state machine in the Step Functions console to see the execution `order-BH1042` and its history. Then try:

- **A declined card:** `requests/07-declined-card.json` uses authorization PAX900, which the simulator declines. Expect PaymentDeclined, and a release under the order's -RELEASE-1 key.
- **A lost payment reply:** deploy with `cdk deploy -c fault=lose-capture-reply-once`. The first capture for each order succeeds but its reply is lost. The execution history shows the lookup finding the capture.
- **The same notice twice:** send `08-dispatch-notice-BH1042.json` again. The answer is `{"outcome":"Duplicate"}`. A repeat is ignored only once the order has moved past ShipmentRequested; a notice that was recorded but never applied is applied by its repeat (`ResumedOnRepeat`).

### Recovering an order left behind (Chapter 9, "When a workflow stops partway")

1. Find the order. Its execution has failed, and the **OrderStranded** alarm fires if a repeated OrderReceived reaches the coordinator.
2. Look at the execution history, and at the simulated partners' records in the PartnerSim table, under `WAREHOUSE#RESERVATION#BH1042-RESERVE-1` and `PAYMENT#CAPTURE#BH1042-PAYMENT-1`.
3. Fix the cause. Then, if the state machine definition is unchanged and fewer than 14 days have passed, redrive:

   ```sh
   aws stepfunctions redrive-execution --execution-arn <arn of order-BH1042>
   ```

4. Otherwise, start one recovery execution with the runbook's fixed name. Never do both for the same order.

   ```sh
   aws stepfunctions start-execution --state-machine-arn <StateMachineArn> \
     --name order-BH1042-recovery-1 --input '{"orderId":"BH1042","eventId":"E100","attempt":1}'
   ```

### Clean up

```sh
cdk destroy
```

## Things to try

1. In `order-process.asl.json`, change CapturePayment's retry to catch `PaymentTimeoutException` and call the provider again. Why does `CapturePaymentAsync` never let that exception escape? (Chapter 9, answer 2.)
2. Remove the status check at the top of `OrderCoordinator.ProcessAsync`, and run the scenarios. Which scenario fails, and what would have happened to Mara a year later?
3. In `HandleDispatchNoticeAsync`, move `TryRecordDispatchNoticeAsync` after the token lookup. Which awkward callback is now lost?

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders`, the local runner and the scenario runner | Built and run with the .NET 10 SDK: all 20 scenarios pass |
| Lambda handlers | Compiled. Tests run the coordinator, a workflow task's JSON output, and the dispatch-notice route with in-memory stand-ins |
| State machine definition | Checked by tests against the code: every target state exists, every function has a handler, and every handled error can be raised. Run end to end by the local runner only |
| AWS SDK code | Tested against moto, a local imitation of AWS. Covered: the Shipped transaction, the notice, token and operation records, both simulators, and StartExecution and DescribeExecution. moto does not run the workflow's tasks, and its SendTaskSuccess does not check tokens |
| CDK app | Compiled; `cdk synth` produces the template with the state machine (Standard), nine task functions, WarehouseReserve's reserved concurrency of 2, the callback route and two alarms |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `scripts/check-stage.sh stage-09-workflow` from the repository root.
