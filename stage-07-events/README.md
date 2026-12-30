# Stage 7: Tell every team that needs to know

This stage goes with **Chapter 7** of *Understanding Serverless Systems Integration*. The dispatcher no longer sends news to one queue. It publishes to an **EventBridge bus**, and a **rule** for each subscriber copies the events it asked for to that subscriber's **own queue**:

| Subscriber | Rule matches | What it does |
| --- | --- | --- |
| Order coordinator | OrderReceived | Reserves stock (in Chapter 9's stage, starts a workflow instead) |
| Customer notifications | OrderReceived, StockUnavailable | Emails the customer (simulated), never going backwards in time |
| Reporting | Every order event | Counts orders, units and events, each event exactly once |

Status changes now publish their own news too: when the coordinator records StockReserved, the change and a StockReserved event are written in one transaction, and the outbox delivers it like any other.

```mermaid
flowchart LR
  P[Outbox dispatcher] -->|PutEvents| B[EventBridge bus brighthome-orders]
  B -->|OrderReceived| Q1[order-coordinator queue] --> W1[OrderCoordinator]
  B -->|OrderReceived, StockUnavailable| Q2[customer-notifications queue] --> W2[NotifyCustomer]
  B -->|all order events| Q3[reporting queue] --> W3[UpdateReporting]
  W1 -->|StockReserved + outbox event| D[(Orders table)]
  D --> P
```

## What this stage promises, and what it does not

| It does | It does not, yet |
| --- | --- |
| Gives each subscriber its own copy of each event, its own pace and its own dead-letter queue | Coordinate payment and shipping. That needs a workflow; see Stage 8 |
| Marks Sent only the entries the bus accepted, when PutEvents partly fails | Publish exactly once. Subscribers recognize repeats by `detail.eventId` |
| Counts each event once in reporting, in one transaction | Send real email. The simulated provider records each message in a table |
| Ignores late, older news in the notifier, using `orderRevision` | Check customer marketing consent. No marketing subscriber exists. Nor does it order two emails sent at the same moment: two copies of the notifier can both pass the revision check (see the comment in `Subscribers.cs`) |
| Catches events the bus cannot deliver in a dead-letter queue for each rule | |

## The files that are new or changed

| File | What it shows |
| --- | --- |
| `src/BrightHome.Orders/Outbox.cs` | The event detail from Chapter 7, the envelope parser, and batch publishing with partial failure |
| `src/BrightHome.Orders/Subscribers.cs` | CustomerNotifier (revision guard, send then record) and ReportingWorker (count once) |
| `src/BrightHome.Orders/ReserveStockWorker.cs` | The status change and its StockReserved event written together |
| `src/BrightHome.OrderFunctions/EventBridgePublisher.cs` | PutEvents, reading each result entry |
| `src/BrightHome.OrderFunctions/SubscriberStores.cs` | Each subscriber's own table, plus the simulated customer directory and email |
| `infra/BrightHome.Stage07.Infra/Stage07Stack.cs` | The bus, one rule and queue per subscriber, rule dead-letter queues |

## Part 1: run the scenarios, no AWS account needed

```sh
cd stage-07-events
dotnet run --project scenarios/BrightHome.Stage07.Scenarios
```

| Scenario | What you should observe |
| --- | --- |
| E100 on the bus | The detail exactly as Chapter 7 prints it, with no address |
| Fan-out | Each of the three queues holds one copy |
| Each subscriber works | Stock reserved, one email to mara@example.com, one order counted |
| StockReserved news | Reaches reporting only; Mara is not emailed |
| E102 delivered twice | Counted once, emailed once |
| Late OrderReceived after StockUnavailable | Ignored, because revision 1 is less than 2 |
| One shared queue | Each application would see only about half the orders |
| PutEvents rejects one entry of three | Two marked Sent, one left Pending |

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. Delete the stack when you have finished.

```sh
cdk bootstrap      # once per account and Region
./build.sh
cdk deploy
export API_URL=<ApiUrl>

../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
../scripts/call.sh POST "$API_URL/orders" C2207 requests/06-green-lamp-out-of-stock.json
sleep 10
../scripts/call.sh GET "$API_URL/orders/BH1042" C2207     # StockReserved
../scripts/call.sh GET "$API_URL/orders/BH1043" C2207     # StockUnavailable
```

See what each team received:

```sh
# The emails the simulated provider "sent": one for BH1042, two for BH1043
aws dynamodb scan --table-name <PartnerSimTableName> --filter-expression "begins_with(pk, :e)" \
  --expression-attribute-values '{":e":{"S":"EMAIL#"}}' --query "Items[].[pk.S,subject.S]"
# Reporting's counters
aws dynamodb scan --table-name <ReportingTableName> --query "Items[].[pk.S,count.N]"
```

### See a rule's own queue protect the others

In the EventBridge console, disable the rule named `reporting`, place an order, and re-enable the rule. The order is reserved and Mara is emailed as normal. Reporting simply missed that event: events that arrive while a rule is disabled are not delivered to it. Chapter 13's reconciliation is how a team notices gaps like this.

### Clean up

```sh
cdk destroy
```

## Things to try

1. Add a fourth subscriber, a "marketing" queue matching only OrderReceived, by calling `Subscribe(...)` once more in `Stage07Stack.cs`. Which other files had to change? (None, which is the point of the bus.)
2. In `CustomerNotifier`, swap the order of `SendAsync` and `RecordAsync`. Which failure now loses an email instead of duplicating one? (Chapter 7, "Repeats".)
3. Remove the revision check from `CustomerNotifier` and run the scenarios. Which scenario fails, and what email would Mara have received?

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders` and the scenario runner | Built and run with the .NET 10 SDK: all scenarios pass |
| Lambda handlers | Compiled. Tests run ReceiveOrder, DispatchOutbox, OrderCoordinator, NotifyCustomer and UpdateReporting with their event shapes |
| AWS SDK code | Tested against moto, a local imitation of AWS: PutEvents, the transition transaction, the reporting transaction and the notification log behave as described. moto is not AWS; the bus's routing to queues was not exercised locally |
| CDK app | Compiled; `cdk synth` produces the template with the bus, rules, queues, queue policies and dead-letter queues |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `scripts/check-stage.sh stage-07-events` from the repository root.
