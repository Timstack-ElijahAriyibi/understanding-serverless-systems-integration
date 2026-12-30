# Stage 4: Remember the order, even when Mara clicks twice

This stage goes with **Chapter 4** of *Understanding Serverless Systems Integration*. It extends Stage 3 so that BrightHome can:

- keep every accepted order in a durable database, DynamoDB; and
- recognize a repeated submission, so a double click or a retry never creates a second order.

```mermaid
flowchart LR
  B[Browser or call.sh] -->|POST /orders| G[API Gateway HTTP API]
  B -->|GET /orders/BH1042| G
  G --> R[ReceiveOrder Lambda]
  G --> S[GetOrder Lambda]
  R -->|counter, then transaction:<br/>SUBMISSION#S900 + ORDER#BH1042| D[(DynamoDB Orders table)]
  S -->|read ORDER#BH1042| D
```

## What this stage promises, and what it does not

| It does | It does not, yet |
| --- | --- |
| Validates the order, works out the price itself, and records it durably before replying 202 Accepted | Tell the warehouse, the payment provider or anyone else. BH1042 stays at **Received**. Chapters 5 and 6 fix this. |
| Returns the original order when the same submission key and the same purchase arrive again | Check with the payment provider that PA311 is still valid. Only its presence is checked; Chapter 9 does the rest. |
| Refuses with 409 when a submission key is reused for a different purchase | Identify customers by real sign-in. See "The demonstration customer header" below. |
| Replies 503, never a false "accepted", when it cannot confirm that the order was saved | Keep data after `cdk destroy`. This is a practice stack. |

## The files, in reading order

| File | What it shows |
| --- | --- |
| `src/BrightHome.Orders/OrderValidator.cs` | The order contract from Chapter 2, checked in the order Chapter 3 describes: format, business rules, authorization |
| `src/BrightHome.Orders/Catalog.cs` and `OrderRequest.cs` | Trusted prices; the browser never decides what Mara pays |
| `src/BrightHome.Orders/RequestFingerprint.cs` | How "the same purchase" is decided, including ZIP code normalization |
| `src/BrightHome.Orders/OrderService.cs` | The heart of Chapter 4: take a number, try the transaction, and handle a repeat or a conflict |
| `src/BrightHome.OrderFunctions/DynamoOrderStore.cs` | The DynamoDB counter, the conditional transaction and strongly consistent reads |
| `src/BrightHome.OrderFunctions/Functions.cs` | The thin Lambda wrappers around OrderService |
| `infra/BrightHome.Stage04.Infra/Stage04Stack.cs` | The AWS resources: table, functions, API and least-privilege permissions |
| `scenarios/BrightHome.Stage04.Scenarios/Program.cs` | The chapter's examples, replayed and checked |

`BrightHome.Orders` uses no AWS packages, so you can read and run the business logic without an AWS account.

## Part 1: run the scenarios, no AWS account needed

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download).

```sh
cd stage-04-remember-the-order
dotnet run --project scenarios/BrightHome.Stage04.Scenarios
```

The runner replays the chapter's examples against the business logic. It uses an in-memory stand-in for DynamoDB and prints what you would observe. Here is an excerpt:

```text
PASS  Mara places her order with submission key S900
      observed 202 {"orderId":"BH1042","status":"Received","statusUrl":"https://api.brighthome.example/orders/BH1042"}
PASS  Her browser retries the same submission: the original order comes back
      observed 202 {"orderId":"BH1042",...}
PASS  S900 reused for a different purchase (two lamps) is refused
      observed 409 {"error":"This submission key has already been used for a different order."}
PASS  Sam presses twice at the same moment: both replies name one order
```

The stand-in store uses a lock to make "check and write both items" a single step, which is the guarantee DynamoDB's conditional transaction provides. The scenarios therefore check **BrightHome's logic** on the assumption that the store keeps that guarantee. They do not test DynamoDB itself. Part 2 does that.

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert before you start; an alert warns you but does not stop spending. Use only the fictional data in `requests/`. Delete the stack when you have finished (step 5).

You need:

- the .NET 10 SDK;
- Node.js, which the AWS CDK needs;
- the AWS CLI v2, configured for your practice account;
- the AWS CDK CLI (`npm install -g aws-cdk`);
- curl 7.75 or later.

1. **Bootstrap the account for CDK.** This is needed once per account and Region: `cdk bootstrap`.
2. **Build the Lambda code:** `./build.sh`
3. **Deploy:** `cdk deploy`. At the end, CDK prints `ApiUrl` and `OrdersTableName`. Save the URL with `export API_URL=<the ApiUrl value>`.
4. **Try the chapter's examples.** From this folder:

   ```sh
   ../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
   ../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
   ../scripts/call.sh POST "$API_URL/orders" C2207 requests/02-mara-retry-zip-code-typed-differently.json
   ../scripts/call.sh POST "$API_URL/orders" C2207 requests/03-same-key-different-order.json
   ../scripts/call.sh GET  "$API_URL/orders/BH1042" C2207
   ../scripts/call.sh GET  "$API_URL/orders/BH1042" C3110
   ../scripts/call.sh POST "$API_URL/orders" C2207 requests/04-quantity-zero.json
   ../scripts/call.sh POST "$API_URL/orders" C2207 requests/05-cut-off-body.json
   ```

   On a freshly deployed stack you should observe the following:

   | Request | Expected status | What to notice |
   | --- | --- | --- |
   | Mara's order | 202 | `orderId` is BH1042 and `status` is Received |
   | The same request again | 202 | Still BH1042, not a new order |
   | ZIP code typed as `432151204` | 202 | Still BH1042: the fingerprint normalizes ZIP codes |
   | Same key, two lamps | 409 | The original order is not replaced |
   | GET as C2207 | 200 | Status Received, total 31.22 |
   | GET as C3110 | 404 | Someone else's order is reported as not found |
   | Quantity 0 | 400 | `quantity must be at least 1`; nothing stored |
   | Cut-off body | 400 | `request body is not valid JSON` |

   Now look at what was stored, using the table name from step 3:

   ```sh
   aws dynamodb get-item --table-name <OrdersTableName> --key '{"pk":{"S":"ORDER#BH1042"}}'
   aws dynamodb get-item --table-name <OrdersTableName> --key '{"pk":{"S":"SUBMISSION#S900"}}'
   aws dynamodb get-item --table-name <OrdersTableName> --key '{"pk":{"S":"COUNTER#ORDER"}}'
   ```

   The counter will be higher than the number of orders. Each repeated request took a number that was never used, and Chapter 4 explains why that gap is harmless. The function logs are in CloudWatch Logs, in the log groups named after `ReceiveOrder` and `GetOrder`. Notice that they record statuses and order references but not Mara's address.

5. **Clean up:** `cdk destroy`. This deletes the API, the functions, the log groups and the table with its data.

## The demonstration customer header

Chapter 3 says ReceiveOrder must check that the signed-in customer matches `customerId`. Real sign-in arrives with Chapter 11. Until then, the caller states a customer in the `x-demo-customer-id` header, and `call.sh` sets it for you.

On its own, that header would let anyone claim to be anyone. That is why the whole API also requires requests signed with your AWS credentials (IAM authorization). Nobody outside your account can call it, and the header only lets *you* play different customers. Never use this pattern for real customers.

## Things to try

1. In `RequestFingerprint.cs`, remove the normalization of the ZIP code. Run the scenarios again. Which scenario now fails, and what status does the retry receive? Is that wrong, or just a different policy? (Chapter 4, exercise 2.)
2. In `InMemoryOrderStore.cs`, comment out the line that returns `SubmissionAlreadyExists`, so the store writes whatever it is given, like a write with no condition. Run the scenarios. Which ones fail, and how many orders does Sam end up with? Then restore the line. (Answer: the three S900 repeats and Sam's double press fail. Every repeat becomes a new order, and Sam gets two.) (Chapter 4, "A tempting design that fails".)
3. Find the two `Grant` lines in `Stage04Stack.cs`. Which DynamoDB operation could ReceiveOrder perform if you replaced them with `GrantReadWriteData`, and why does that matter? (A preview of Chapter 11.)

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders` and the scenario runner | Built and run with the .NET 10 SDK: all scenarios pass |
| Lambda handlers | Compiled. Handler tests run them with API Gateway payload 2.0 events and pass |
| `DynamoOrderStore` | Tested against moto, a local imitation of DynamoDB: the counter, the conditional transaction and a refused duplicate all behave as described. moto is not AWS, so a real deployment remains the final test |
| CDK app | Compiled; `cdk synth` produces the template with the dotnet10 runtime, IAM-authorized routes, and the least-privilege grants described above |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `scripts/check-stage.sh stage-04-remember-the-order` from the repository root (see that script for how to start moto).
