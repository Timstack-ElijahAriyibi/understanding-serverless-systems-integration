# Stage 5: Let work wait its turn

This stage goes with **Chapter 5** of *Understanding Serverless Systems Integration*. Stage 4 could keep an order safely, but nothing ever processed it. This stage adds:

- a **reserve-stock queue** (Amazon SQS), with a **dead-letter queue** for messages that keep failing;
- a **ReserveStock worker** (Lambda) that reads the queue in small batches, at most two copies at a time, so the warehouse is never flooded;
- a **simulated warehouse**, with its own table, that honors the contract the chapter relies on: the same external reference returns the same reservation.

```mermaid
flowchart LR
  B[call.sh] -->|POST /orders| G[API Gateway]
  G --> R[ReceiveOrder]
  R -->|1. transaction| D[(Orders table)]
  R -->|2. send message| Q[reserve-stock queue]
  Q -->|batches of 5, max 2 at once| W[ReserveStock worker]
  Q -.->|after 5 failed receives| DLQ[reserve-stock-dlq]
  W -->|read order, update status| D
  W -->|reserve, key BH1042-RESERVE-1| WH[(Simulated warehouse)]
```

## A learning stage, labeled as such

ReceiveOrder saves the order, then sends the message, as **two separate steps**. Chapter 6 shows why that is unsafe: if the send fails, the order is saved but forgotten, and a retry does not help. This stage keeps the flaw on purpose. The last scenario demonstrates it, and Stage 6 fixes it.

## What this stage promises, and what it does not

| It does | It does not, yet |
| --- | --- |
| Reserves stock for each received order, at a pace set by the queue, not by the arrival rate | Guarantee that every saved order gets a message. See the learning-stage note above. |
| Survives repeated deliveries and a worker crash without reserving extra lamps | Take payment or ship anything. BH1042 stops at **StockReserved**; Chapter 9 continues. |
| Processes each message in a batch on its own, and retries only the failures | Use a product map. LAMP01 to WH778 is fixed in code until Stage 9. |
| Moves a message that fails five times to a dead-letter queue | Alert anyone about the dead-letter queue. Alarms arrive in Stage 11. |

## The files that are new or changed

| File | What it shows |
| --- | --- |
| `src/BrightHome.Orders/ReserveStockWorker.cs` | The worker from Chapter 5, with its two repeat-safety checks |
| `src/BrightHome.Orders/Warehouse.cs` | The warehouse contract: request, result, external reference |
| `src/BrightHome.Orders/WorkQueue.cs` | The message on the queue: it carries only the order reference |
| `src/BrightHome.Orders/OrderService.cs` | Save, then send, as two separate steps (the deliberate gap) |
| `src/BrightHome.OrderFunctions/Functions.cs` | The ReserveStock handler and its partial batch response |
| `src/BrightHome.OrderFunctions/DynamoWarehouseSimulator.cs` | The simulated warehouse: reservation and stock in one transaction |
| `src/BrightHome.OrderFunctions/DynamoOrderStore.cs` | The conditional status update ("only if the revision is still 1") |
| `infra/BrightHome.Stage05.Infra/Stage05Stack.cs` | Queue, dead-letter queue, visibility timeout, batch size, maximum concurrency |
| `scenarios/BrightHome.Stage05.Scenarios/Program.cs` | The chapter's ordinary day, bad day, poison message and the gap |

## Part 1: run the scenarios, no AWS account needed

```sh
cd stage-05-queue
dotnet run --project scenarios/BrightHome.Stage05.Scenarios
```

| Scenario | What you should observe |
| --- | --- |
| Mara orders | One message queued, carrying only BH1042 |
| The worker runs | BH1042 is StockReserved, reservation R501, revision 2; the warehouse has 139 lamps left |
| The same message again | Nothing changes, and the warehouse is not called again |
| A crash after the warehouse acted | BH1043 stays Received, but its lamp is already taken as R502 |
| The message is redelivered | BH1043 gets R502, the same reservation, and the stock does not fall again |
| A green lamp, with no stock | BH1044 is StockUnavailable |
| An order that does not exist | A permanent failure, bound for the dead-letter queue |
| The queue does not answer | BH1045 is saved, never queued, and a retry cannot fix it. This is the gap Stage 6 closes |

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. Delete the stack when you have finished.

```sh
cdk bootstrap      # once per account and Region
./build.sh
cdk deploy         # prints ApiUrl, the table names and the queue URLs
export API_URL=<ApiUrl>

../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
sleep 5
../scripts/call.sh GET  "$API_URL/orders/BH1042" C2207      # status StockReserved
../scripts/call.sh POST "$API_URL/orders" C2207 requests/06-green-lamp-out-of-stock.json
sleep 5
../scripts/call.sh GET  "$API_URL/orders/BH1043" C2207      # status StockUnavailable
```

Then look at the evidence:

```sh
aws dynamodb get-item --table-name <PartnerSimTableName> --key '{"pk":{"S":"WAREHOUSE#RESERVATION#BH1042-RESERVE-1"}}'
aws dynamodb get-item --table-name <PartnerSimTableName> --key '{"pk":{"S":"WAREHOUSE#STOCK#WH778"}}'   # 139
aws sqs get-queue-attributes --queue-url <ReserveStockQueueUrl> --attribute-names ApproximateNumberOfMessages
```

In CloudWatch Logs, the ReserveStock log group shows one line per message: `outcome=Done`, or `AlreadyDone` for a repeat.

### Try the bad day on AWS

Redeploy with the teaching fault turned on. The worker then crashes once per order, after the warehouse has reserved and before the order is updated:

```sh
cdk deploy -c fault=crash-after-reserve-once
../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json   # use a new submissionKey in the file
```

The order stays at Received for about a minute, the visibility timeout. Then the message comes back, and the order becomes StockReserved with the **same** reservation. The logs show the crash, then `outcome=Done`. The warehouse stock fell by one, not two. Deploy again without `-c fault=...` to turn the fault off.

### Clean up

```sh
cdk destroy
```

## Things to try

1. In `Stage05Stack.cs`, change `MaxConcurrency` to 10 and `BatchSize` to 1. Which number in Chapter 5's "Setting the pace" calculation changes, and what would the warehouse experience during a promotion?
2. Set `ReportBatchItemFailures` to false and run the handler test `ReserveStock_reports_only_the_failed_message`. Why does it still pass, and what would happen on AWS to the two good messages in that batch?
3. Send a message by hand to the queue with `"orderId":"BH9999"`. Watch it reach `reserve-stock-dlq` after five receives (about five minutes). What should a person do with it? Chapter 13 answers.

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders` and the scenario runner | Built and run with the .NET 10 SDK: all scenarios pass |
| Lambda handlers | Compiled. Tests run ReceiveOrder, GetOrder and ReserveStock with API Gateway and SQS events, including a partial batch failure |
| AWS SDK code | Tested against moto, a local imitation of AWS: the warehouse simulator's transaction, the conditional status update and the SQS send all behave as described. moto is not AWS |
| CDK app | Compiled; `cdk synth` produces the template, including the queue settings above |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `scripts/check-stage.sh stage-05-queue` from the repository root.
