# Stage 14: From development to production

This stage goes with **Chapter 14** of *Understanding Serverless Systems Integration*. Its application and infrastructure are the same as Stage 13's. What Chapter 14 adds is the evidence that a change is safe to release:

| Addition | Where |
| --- | --- |
| **The test matrix as tests.** One test per row of Chapter 14's table, named for the business behavior and checking the business outcome | `tests/BrightHome.OrderFunctions.Tests/TestMatrixTests.cs` |
| **Contract tests.** The warehouse's published sample reply, checked for exactly the fields the adapter reads; and every order event, checked for the fields each subscriber uses | `contracts/`, `tests/BrightHome.OrderFunctions.Tests/ContractTests.cs` |
| **State machine checks.** The definition is checked against the code before anything is deployed | `tests/BrightHome.OrderFunctions.Tests/StateMachineDefinitionTests.cs` (from Stage 9) |
| **Continuous integration.** Every stage's checks run on each push, with no AWS credentials | `../.github/workflows/ci.yml` |
| **A delivery pipeline, as an example.** Test, deploy to a test account, approve, deploy to production, using OpenID Connect | `pipeline/deliver.yml`, `pipeline/README.md` (not active) |

## The test matrix

| Test (Chapter 14's matrix) | Status |
| --- | --- |
| Submitting the same order twice creates one order, also when the two arrive at once | Test |
| A repeated reservation request reserves one lamp | Test |
| A lost payment reply is resolved without a second charge | Test |
| Finance is unavailable | **Not covered.** It needs Chapter 10's Finance adapter, which the companion project does not yet include |
| A dispatcher crash after publishing causes no double count | Test |
| An older event does not overwrite newer information | Test |
| A dispatch notice early, late or twice leaves the order consistent | Test, three cases |
| Replaying a shipped order's OrderReceived repeats no business operation | Test |
| A consumer crash between recording and applying leaves neither | Test |

Run them:

```sh
cd stage-14-delivery
dotnet test tests/BrightHome.OrderFunctions.Tests
```

## Deploying

The stack is Stage 13's. Follow [Stage 13's README](../stage-13-recovery/README.md#part-2-deploy-to-a-practice-aws-account-optional), using this folder. The same warnings apply: use a practice account, set a budget alert, and run `cdk destroy` when you have finished.

## Build status

| Part | Status |
| --- | --- |
| Scenario runner | Built and run with the .NET 10 SDK: the 7 Stage 13 scenarios pass |
| Tests | All pass with the .NET 10 SDK, including the test matrix, the contract tests, and the AWS SDK tests against moto. moto is not AWS |
| CDK app | Compiled; `cdk synth` produces the same template as Stage 13 |
| CI workflow | Written for GitHub Actions. Its results appear on the repository's Actions tab |
| Delivery pipeline | **Example only.** Not active here, and not run against real AWS accounts |
| Deployment to AWS | **Not yet tested** in a real AWS account |

Run every check with `scripts/check-stage.sh stage-14-delivery` from the repository root.
