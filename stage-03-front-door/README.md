# Stage 3: A front door and a first function

This stage goes with **Chapter 3** of *Understanding Serverless Systems Integration*. It is the smallest useful piece of BrightHome:

- an API Gateway HTTP API that accepts `POST /orders`; and
- a Lambda function, ReceiveOrder, that checks the order and replies honestly.

```mermaid
flowchart LR
  B[Browser or call.sh] -->|POST /orders| G[API Gateway HTTP API]
  G -->|event with body as text| R[ReceiveOrder Lambda]
  R -->|statusCode and body| G
  G -->|200 or 400| B
```

## What this stage promises, and what it does not

ReceiveOrder runs the four checks from Chapter 3: format, business rules, authorization, and a trusted price calculation. Then it replies **"Validation passed"** with the total BrightHome worked out itself.

It does **not** save anything. That is why the reply never says "Order received" or "Order saved". If you close the terminal, nothing is lost, because nothing was ever kept. Stage 4 adds the database.

## The files, in reading order

| File | What it shows |
| --- | --- |
| `src/BrightHome.Orders/OrderValidator.cs` | The checks, in order, each with the message the caller sees |
| `src/BrightHome.Orders/Catalog.cs` | BrightHome's trusted prices and fictional tax rule: $24.50 for LAMP01, 7% sales tax on goods ($1.72), $5.00 delivery: $31.22 in all |
| `src/BrightHome.Orders/ValidationService.cs` | Turns the outcome into an HTTP-style reply |
| `src/BrightHome.OrderFunctions/Functions.cs` | The Lambda handler: reads the API Gateway event, calls the logic and returns the response |
| `infra/BrightHome.Stage03.Infra/Stage03Stack.cs` | The AWS resources: one function, one API and one route |
| `scenarios/BrightHome.Stage03.Scenarios/Program.cs` | The chapter's test requests, replayed and checked |

## Part 1: run the scenarios, no AWS account needed

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download).

```sh
cd stage-03-front-door
dotnet run --project scenarios/BrightHome.Stage03.Scenarios
```

Expected results, matching the table in Chapter 3 ("Three test requests"):

| Request | Status | Body |
| --- | --- | --- |
| Mara's order, quantity 1 | 200 | `{"result":"Validation passed","total":"31.22"}` |
| Quantity 0 | 400 | `{"error":"quantity must be at least 1"}` |
| Body cut off part-way | 400 | `{"error":"request body is not valid JSON"}` |

The runner also checks four more requests: quantity 6, a discontinued product, the wrong customer, and an unidentified caller. Each of these fails a different kind of check.

## Part 2: deploy to a practice AWS account (optional)

> **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. Delete the stack when you have finished.

You need the same tools as in the repository README: the .NET 10 SDK, Node.js, the AWS CLI v2, the AWS CDK CLI and curl 7.75 or later.

```sh
cdk bootstrap        # once per account and Region
./build.sh           # publishes the Lambda code to build/order-functions
cdk deploy           # prints ApiUrl at the end
export API_URL=<the ApiUrl value>

../scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
../scripts/call.sh POST "$API_URL/orders" C2207 requests/02-quantity-zero.json
../scripts/call.sh POST "$API_URL/orders" C2207 requests/03-cut-off-body.json
../scripts/call.sh POST "$API_URL/orders" C3110 requests/01-mara-order.json

cdk destroy          # clean up
```

Things to observe:

- Send the first request twice. Both replies are identical, and nothing anywhere records that either happened, apart from the logs.
- Open the function's log group in CloudWatch Logs. Each request appears with its status. Mara's address does not appear.
- Calling the API URL without `call.sh` (for example, plain `curl -X POST "$API_URL/orders"`) is refused with 403 Forbidden. That is the IAM authorization protecting your practice API.

## The demonstration customer header

The authorization check needs to know who the caller is. Until real sign-in arrives in Chapter 11, the caller states a customer in the `x-demo-customer-id` header. The API as a whole only accepts requests signed with your AWS credentials, so only you can use the header, to play different customers. Never use this pattern for real customers.

## Things to try

1. Change the delivery charge in `Catalog.cs` to 4.00 and run the scenarios. Which scenario fails, and why is it right that the browser cannot influence this number?
2. Add `"total": "0.01"` to `requests/01-mara-order.json` and run it through the scenarios or the deployed API. What total comes back?
3. Move the authorization check to the top of `OrderValidator.Validate`. What does an unidentified caller now see for a cut-off body, and which order of checks do you prefer?

## Build status

| Part | Status |
| --- | --- |
| `BrightHome.Orders` and the scenario runner | Built and run with the .NET 10 SDK: all scenarios pass |
| `BrightHome.OrderFunctions` (the Lambda handler) | Compiled. Handler tests run it with API Gateway payload 2.0 events and pass |
| CDK app | Compiled; `cdk synth` produces the CloudFormation template (dotnet10 runtime, IAM-authorized route) |
| Deployment to AWS | **Not yet tested** in a real AWS account. Please report any problems you meet with `cdk deploy`. |

Run every check with `../scripts/check-stage.sh stage-03-front-door` from the repository root.
