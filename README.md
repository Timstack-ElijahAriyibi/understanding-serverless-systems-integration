# Understanding Serverless Systems Integration: companion code

<img src="docs/cover.png" alt="Cover of Understanding Serverless Systems Integration" width="220" align="right">

The official companion repository for the book ***Understanding Serverless Systems Integration: Designing Resilient, Event-Driven Enterprise Systems in the Cloud*** by Elijah Ariyibi (ORCID [0009-0009-9040-5952](https://orcid.org/0009-0009-9040-5952)), First Edition, Version 1.0.

- **Book DOI:** [10.5281/zenodo.25721210](https://doi.org/10.5281/zenodo.25721210). The DOI is reserved on Zenodo and resolves once the book is published there.
- **Repository:** https://github.com/Timstack-ElijahAriyibi/understanding-serverless-systems-integration
- **Book license:** CC BY-NC 4.0. **Code license:** MIT (this repository).

In the book, Mara orders a white desk lamp from BrightHome, a fictional online shop. Her order, BH1042, travels through BrightHome's order application, warehouse, payment provider, carrier and Finance. Each chapter adds one piece of the integration that carries it. This repository builds that same integration in C# with the AWS CDK, **one folder per chapter that adds code**, so you can read and run each stage beside the chapter that explains it. It is a teaching project, not production software.

<br clear="right">

## How the stages follow the book

| Chapter | Folder | What the stage adds | Status |
| --- | --- | --- | --- |
| 1 and 2 | (none) | The process on paper, and how applications talk. No code. | Conceptual — not implemented in this edition |
| 3 | [`stage-03-front-door`](stage-03-front-door) | API Gateway HTTP API and a Lambda function that validates orders and calculates the price itself. Stores nothing | Validated locally; CDK synthesis validated |
| 4 | [`stage-04-remember-the-order`](stage-04-remember-the-order) | A DynamoDB table; orders accepted once per submission key, using a conditional transaction; a status API | Validated locally; CDK synthesis validated |
| 5 | [`stage-05-queue`](stage-05-queue) | An SQS queue, a dead-letter queue, and a worker running at the warehouse's pace; a simulated warehouse | Validated locally; CDK synthesis validated |
| 6 | [`stage-06-outbox`](stage-06-outbox) | Saving the order and the news about it in one transaction; a stream-fed dispatcher and a five-minute sweep | Validated locally; CDK synthesis validated |
| 7 | [`stage-07-events`](stage-07-events) | An EventBridge bus with a rule and queue per subscriber: order coordinator, customer notifications, reporting | Validated locally; CDK synthesis validated |
| 8 | (none) | Kafka and Amazon MSK, as an optional branch beside the order path | Conceptual — not implemented in this edition |
| 9 | [`stage-09-workflow`](stage-09-workflow) | Step Functions: one workflow per order; uncertain payment outcomes; dispatch-notice callbacks; compensations; orders left behind and their recovery | Validated locally; CDK synthesis validated |
| 10 to 12 | (none) | Warehouse and Finance adapters, supplier files, sign-in and permissions, dashboards | Conceptual — not implemented in this edition |
| 13 | [`stage-13-recovery`](stage-13-recovery) | Event archive and replay safeguards; duplicate-protection retention; stranded-order check; reservations reconciliation; dead-letter redrive with checks | Validated locally; CDK synthesis validated |
| 14 | [`stage-14-delivery`](stage-14-delivery) | The test matrix as tests, contract tests, CI for every stage, an example delivery pipeline | Validated locally; CDK synthesis validated; pipeline is an example only |
| 15 and 16 | (none) | The support assistant; the whole system in one stack | Conceptual — not implemented in this edition |
| 17 | (none) | Applying the reasoning to another process. No code. | Conceptual — not implemented in this edition |

What the statuses mean:

| Status | Meaning |
| --- | --- |
| Validated locally | The scenarios run and pass with the .NET 10 SDK. The automated tests pass, including the AWS SDK code run against moto, a local imitation of AWS |
| CDK synthesis validated | `cdk synth` produces the CloudFormation template without errors |
| Validated against AWS | Deployed to a real AWS account and checked. **No stage has reached this yet** |
| Conceptual — not implemented in this edition | The book explains it; there is no code for it here |

Each stage is complete and works on its own. The code repeats from one stage to the next on purpose, so you can compare two folders and see exactly what a chapter changed:

```sh
diff -r stage-03-front-door/src stage-04-remember-the-order/src
```

[docs/book-to-code.md](docs/book-to-code.md) maps the book's main ideas to the files that show them.

## Inside every stage

```text
stage-NN-name/
  README.md        what the stage promises and does not, a file tour, how to run, deploy and clean up
  src/
    BrightHome.Orders/          business logic only, no AWS packages
    BrightHome.OrderFunctions/  the Lambda handlers and AWS SDK code
  infra/           the AWS CDK app (C#) describing the stage's AWS resources
  scenarios/       a runnable replay of the chapter's examples
  requests/        the chapter's sample requests as JSON files
  build.sh         publishes the Lambda code for deployment
  cdk.json         tells the CDK how to run the infra app
```

BrightHome's decisions, such as what counts as a valid order or the same purchase, live in `BrightHome.Orders`, which has no AWS dependency. The AWS layer only translates between AWS and that logic. This mirrors the book's habit of separating the job from the product that does it. It also means the **scenarios run without an AWS account**.

## Two ways to use a stage

**Without AWS.** Install the [.NET 10 SDK](https://dotnet.microsoft.com/download), then run, for example:

```sh
cd stage-04-remember-the-order
dotnet run --project scenarios/BrightHome.Stage04.Scenarios
```

**On AWS (optional).** You will need:

- the .NET 10 SDK;
- Node.js, which the AWS CDK needs;
- the AWS CLI v2, configured for a practice account;
- the AWS CDK CLI (`npm install -g aws-cdk`);
- curl 7.75 or later.

Each stage README gives the exact steps: `./build.sh`, `cdk deploy`, try the requests with `scripts/call.sh`, then `cdk destroy`.

## Safety and cost

- **Use a separate practice account or an approved sandbox, never a production account.** Set a budget alert first. Alerts warn you; they do not cap spending.
- Every stage's API requires requests signed with your AWS credentials (IAM authorization), so it is not open to the internet. `scripts/call.sh` does the signing.
- Until the Chapter 11 stage, "which customer is calling" comes from an `x-demo-customer-id` header. It is a teaching stand-in, protected only by the IAM authorization above. It is not a pattern for real customers.
- Stacks are set up so that `cdk destroy` removes everything, including stored data. Real systems would keep their data and back it up.
- All people, orders, addresses and payment references are fictional. Never put real customer or card data into these stages. The book's design never handles card numbers at all.

## What has and has not been verified

Every stage is checked by `scripts/check-stage.sh`, locally and on every push by the [CI workflow](.github/workflows/ci.yml). The script runs four checks:

1. the chapter's scenarios;
2. automated tests of the Lambda handlers, plus the AWS SDK code run against moto, an open-source local imitation of AWS APIs;
3. publishing the Lambda code;
4. `cdk synth`.

Each stage README has a build-status table showing what passed.

None of the stages has yet been deployed to a real AWS account by the author. moto and `cdk synth` catch most mistakes, but not all: AWS itself is the final test. Please open an issue if a stage does not deploy or behave as its README describes.

AWS limits and prices change. The stage READMEs point to the book's references rather than repeating figures.

## Running identifiers

These match the book's "BH1042 at a glance" table:

- customer C2207 (Mara), with C3110 as a second customer;
- submission key S900;
- product LAMP01; BH1042 is priced like this (the 7% sales tax is fictional, on goods only, rounded half up per line):

  | Line | Amount |
  | --- | ---: |
  | LAMP01, one white desk lamp | $24.50 |
  | Sales tax, 7% of $24.50 = $1.715, rounded | $1.72 |
  | Delivery (not taxed) | $5.00 |
  | **Total** | **$31.22** |

  The payment provider receives it as 3,122 cents;
- payment authorization PA311;
- first order number BH1042.

## Citing the book and this project

To cite the book:

> Ariyibi, E. (2026). *Understanding Serverless Systems Integration: Designing Resilient, Event-Driven Enterprise Systems in the Cloud* (Version 1.0). Zenodo. https://doi.org/10.5281/zenodo.25721210

To cite this code, use GitHub's "Cite this repository" button, which reads [CITATION.cff](CITATION.cff).

## License

The code in this repository is released under the [MIT License](LICENSE). Copyright (c) 2026 Elijah Ariyibi.

The book *Understanding Serverless Systems Integration* is licensed separately and is not covered by the MIT License. No part of the book's text is included in this repository.
