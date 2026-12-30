# Stage 6: Save the order and the news together

This stage goes with **Chapter 6** of *Understanding Serverless Systems Integration*. Stage 5 saved an order and then sent a message as two separate steps. If the send failed, the order was saved but forgotten. Here, ReceiveOrder sends nothing. It writes **three items in one DynamoDB transaction**, and a separate dispatcher publishes the news:

| Item | Purpose |
| --- | --- |
| `SUBMISSION#S900` | Recognizes a repeated click (Chapter 4) |
| `ORDER#BH1042` | The authoritative record |
| `OUTBOX#E100` | The news, OrderReceived, waiting to be published |

```mermaid
flowchart LR
  R[ReceiveOrder] -->|one transaction: submission, order, outbox| D[(Orders table)]
  D -->|change stream, filtered to new OUTBOX# items| P[DispatchOutbox]
  S[SweepOutbox, every 5 minutes] -->|query the pending index| D
  P -->|publish E100, then mark Sent| Q[reserve-stock queue]
  S -->|publish, then mark Sent| Q
  Q --> W[ReserveStock worker]
  W --> WH[(Simulated warehouse)]
```

## What this stage promises, and what it does not

| It does | It does not, yet |
| --- | --- |
| Never leaves a saved order without a record of the news to publish | Publish exactly once. A crash after publishing and before marking sends E100 again, with the same identity, and the worker recognizes it |
| Publishes news within about a second, through the change stream | Tell anyone but the warehouse worker. Stage 7 adds an event bus and more subscribers |
| Publishes anything the stream missed, through a sweep every five minutes | Alarm on items pending for ten minutes. Alarms arrive in Stage 11 |
| Removes sent outbox items automatically after 30 days (DynamoDB time to live) | |

## The files that are new or changed

| File | What it shows |
| --- | --- |
| `src/BrightHome.Orders/Outbox.cs` | The outbox item, the dispatcher's "publish, then mark" and the sweep |
| `src/BrightHome.Orders/OrderService.cs` | One transaction for submission, order and outbox; nothing is sent |
| `src/BrightHome.OrderFunctions/DynamoOrderStore.cs` | The three-item transaction, the pending index, and "mark Sent only if Pending" |
| `src/BrightHome.OrderFunctions/Functions.cs` | The DispatchOutbox (stream) and SweepOutbox (schedule) handlers |
| `src/BrightHome.OrderFunctions/SqsEventPublisher.cs` | Where the news goes in this stage: the reserve-stock queue |
| `infra/BrightHome.Stage06.Infra/Stage06Stack.cs` | Stream, stream filter, pending index, time to live, five-minute schedule |

## Part 1: run the scenarios, no AWS account needed

```sh
cd stage-06-outbox
dotnet run --project scenarios/BrightHome.Stage06.Scenarios
```

| Scenario | What you should observe |
| --- | --- |
| Mara orders | OUTBOX#E100 is Pending; nothing has been sent yet |
| The dispatcher runs | E100 is published and marked Sent; the worker reserves stock |
| A crash after publishing, before marking | E101 was published but is still Pending |
| The sweep at four minutes | Leaves E101 alone, because it is too fresh |
| The sweep at six minutes | Publishes E101 again, an identical copy, and marks it Sent |
| The worker sees both copies | Acts on the first, recognizes the second: one lamp reserved |
| The queue is down | E102 stays Pending; the sweep publishes it later |
| Two dispatchers at once | Both may publish, but only one marks Sent |
| The Chapter 5 gap | Gone. Accepting an order no longer depends on the queue |

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. Delete the stack when you have finished.

```sh
cdk bootstrap      # once per account and Region
./build.sh
cdk deploy
export API_URL=<ApiUrl>

../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
aws dynamodb get-item --table-name <OrdersTableName> --key '{"pk":{"S":"OUTBOX#E100"}}'   # publishStatus Sent, within a second or two
../scripts/call.sh GET  "$API_URL/orders/BH1042" C2207                                     # StockReserved
```

### Try the crash between publishing and marking

```sh
cdk deploy -c fault=crash-after-publish-once
../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json   # change submissionKey in the file first
```

In the DispatchOutbox logs, the first attempt fails after publishing. The stream retries it, and E101 is published a **second** time, then marked Sent. In the ReserveStock logs, the first copy shows `outcome=Done` and the second `outcome=AlreadyDone`. The warehouse stock fell by one. Redeploy without `-c fault=...` to turn the fault off.

The other teaching fault from Stage 5, `crash-after-reserve-once`, still works too.

### Clean up

```sh
cdk destroy
```

## Things to try

1. In `OrderService.cs`, move the outbox item out of the transaction: write it with a separate call after the order. Which scenario from Chapter 6's first table could now happen again, and why can no test using the in-memory store show it?
2. The sweep only takes items pending for at least five minutes. What would go wrong if it took every pending item, including ones created a second ago?
3. Disable the stream event source in the AWS console, and place an order. How long until BH1042 reaches StockReserved, and which function did the publishing?

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders` and the scenario runner | Built and run with the .NET 10 SDK: all scenarios pass |
| Lambda handlers | Compiled. Tests run ReceiveOrder, DispatchOutbox (with a change-stream event), SweepOutbox and ReserveStock |
| AWS SDK code | Tested against moto, a local imitation of AWS: the three-item transaction, the pending index and the conditional "mark Sent" behave as described. moto is not AWS, and the change stream itself was not exercised locally |
| CDK app | Compiled; `cdk synth` produces the template with the stream filter, index, time to live and schedule |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `scripts/check-stage.sh stage-06-outbox` from the repository root.
