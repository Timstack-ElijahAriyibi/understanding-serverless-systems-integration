# Contracts

`warehouse-reservation-v2.sample.json` is the kind of sample reply a warehouse supplier publishes for its reservation API (Chapter 14, "Contract tests"). **It is fictional**, like the warehouse. In a real project the file would come from the supplier, or from a shared contract repository. It would be replaced whenever the supplier announced a change, and the contract tests would then show at once whether BrightHome's adapter still works.

The tests that read it are in `tests/BrightHome.OrderFunctions.Tests/ContractTests.cs`.
