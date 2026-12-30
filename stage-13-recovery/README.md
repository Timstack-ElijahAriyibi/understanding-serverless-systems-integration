# Stage 13: Recover without making things worse

This stage goes with **Chapter 13** of *Understanding Serverless Systems Integration*. It builds on Stage 9, so the order process is unchanged. It adds the tools Chapter 13 relies on when something has gone wrong, and the safeguards that make each tool safe to use.

| Addition | What it does |
| --- | --- |
| **Event archive** | Every event on the brighthome-orders bus is archived for 365 days, so it can be replayed deliberately |
| **Replay safeguards** | The notifier and the coordinator refuse replayed events. Reporting accepts a replay only while it still remembers the events, and refuses older ones |
| **Retention for duplicate protection** | Reporting's SEEN# records expire after 30 days and the notifier's records after 60, through each table's TTL. The book's figures are now real settings |
| **Stranded-order check** | Every 5 minutes, any order still Received after 10 minutes with no running workflow raises **OrderStranded**. It does not depend on a message arriving |
| **Reservations reconciliation** | Every hour, compares what the warehouse holds, or has handed over for shipment, with what the orders say. A parcel whose dispatch notice was recorded over 15 minutes ago, while its order is not Shipped or Delivered, is reported too. Each difference raises **ReconciliationDifference** |
| **Redrive with checks** | A function a person runs to move messages from the order-coordinator dead-letter queue back to its queue, but only those whose order still needs them. Dry run by default |

What this stage does **not** include: the Finance adapter and its ERP outage (Chapter 13's main example), which need Chapter 10's mapping stage; and real-time dashboards (Chapter 12).

## The files that are new or changed

| File | What it shows |
| --- | --- |
| `src/BrightHome.Orders/Recovery.cs` | StrandedOrderCheck, ReservationReconciliation, CoordinatorRedrive |
| `src/BrightHome.Orders/Subscribers.cs` | Replay refusal; each subscriber's duplicate-protection period |
| `src/BrightHome.OrderFunctions/DynamoOrderStore.cs` | The sparse `received` index: orders enter it when created and leave it on their first move |
| `src/BrightHome.OrderFunctions/SubscriberStores.cs` | `expiresAt` on SEEN# and NOTIFIED# records |
| `src/BrightHome.OrderFunctions/SqsDeadLetterQueue.cs` | Send back first, then delete |
| `infra/BrightHome.Stage13.Infra/Stage13Stack.cs` | The archive, TTLs, the index, two schedules, the redrive function, four alarms |

## Part 1: run the scenarios, no AWS account needed

```sh
cd stage-13-recovery
dotnet run --project scenarios/BrightHome.Stage13.Scenarios
```

| Scenario | What you should observe |
| --- | --- |
| The order path | BH1042 shipped, as in Stage 9 |
| E100 replayed three days later | The notifier refuses it and reporting recognizes it, so there is one email and one count. Nothing is started |
| E100 replayed 45 days later | Reporting refuses it instead of counting it twice |
| Orders left behind | The check finds an order whose news never arrived and one whose workflow failed. It ignores an order placed two minutes ago |
| Reconciliation | It finds a reservation still held for a declined order whose release silently failed |
| Reconciliation, shipped side | It finds a parcel that left the warehouse while the order never recorded it (a notice recorded but not applied) |
| Redrive with checks | Only the message whose order is still Received goes back. The others stay for a person |

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. On top of Stage 9's resources, this stage adds an EventBridge archive (archived events are charged for storage), two scheduled functions that run every 5 minutes and every hour, and four CloudWatch alarms. Delete the stack when you have finished.

```sh
cdk bootstrap      # once per account and Region
./build.sh
cdk deploy
export API_URL=<ApiUrl>
../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
```

### Try a replay, limited to one rule

Wait about ten minutes after placing orders, because archiving is not instant. Then replay to the reporting rule only:

```sh
aws events start-replay --replay-name reporting-check-1 \
  --event-source-arn <archive ARN> \
  --event-start-time <an hour ago> --event-end-time <now> \
  --destination '{"Arn":"<brighthome-orders bus ARN>","FilterArns":["<ARN of the rule named reporting>"]}'
```

Reporting's counts should not change, because it remembers those events. Find the archive ARN with `aws events describe-archive --archive-name brighthome-orders-archive`.

### Redrive the coordinator's dead-letter queue

Start with a dry run, then move a small batch:

```sh
aws lambda invoke --function-name <RedriveFunctionName> --payload '{"batchSize":10,"dryRun":true}' \
  --cli-binary-format raw-in-base64-out out.json && cat out.json
aws lambda invoke --function-name <RedriveFunctionName> --payload '{"batchSize":5,"dryRun":false}' \
  --cli-binary-format raw-in-base64-out out.json && cat out.json
```

Fix the cause first. The tool checks each message and moves it, but it does not know why the message failed.

### Clean up

```sh
cdk destroy
```

The archive is deleted with the stack.

## Things to try

1. Remove the `ReplayName` check from `CustomerNotifier`, and run the scenarios. Which customer is thanked twice?
2. In `ReportingWorker`, change the replay limit from 30 days to 60. Why would that count some orders twice? (Look at when SEEN# records expire.)
3. Change `StrandedOrderCheck.Threshold` to 30 seconds. What would the alarm do on a busy afternoon, and why is 10 minutes a better choice?

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders`, the local runner and the scenario runner | Built and run with the .NET 10 SDK: all 7 scenarios pass |
| Lambda handlers | Compiled. The workflow and callback handlers are tested as in Stage 9. The three Chapter 13 handlers are thin wrappers; their logic is tested through the scenarios |
| AWS SDK code | Tested against moto, a local imitation of AWS, adding the `received` index, TTL attributes, the warehouse ledger, and redrive between two SQS queues. moto is not AWS. Archive and replay were not exercised locally |
| CDK app | Compiled; `cdk synth` produces the template with the archive (365 days), TTL on three tables, the `received` index, the schedules and four alarms |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `scripts/check-stage.sh stage-13-recovery` from the repository root.
