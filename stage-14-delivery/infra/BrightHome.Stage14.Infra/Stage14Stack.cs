using Amazon.CDK;
using Amazon.CDK.AWS.Apigatewayv2;
using Amazon.CDK.AWS.DynamoDB;
using Amazon.CDK.AWS.CloudWatch;
using Amazon.CDK.AWS.Events;
using Amazon.CDK.AWS.IAM;
using Amazon.CDK.AWS.Lambda;
using Amazon.CDK.AWS.Lambda.EventSources;
using Amazon.CDK.AWS.Logs;
using Amazon.CDK.AWS.SQS;
using Amazon.CDK.AWS.StepFunctions;
using Amazon.CDK.AwsApigatewayv2Authorizers;
using Amazon.CDK.AwsApigatewayv2Integrations;
using Amazon.CDK.CustomResources;
using Constructs;
using HttpMethod = Amazon.CDK.AWS.Apigatewayv2.HttpMethod;
using LambdaFunction = Amazon.CDK.AWS.Events.Targets.LambdaFunction;
using SqsQueue = Amazon.CDK.AWS.Events.Targets.SqsQueue;
using SqsQueueProps = Amazon.CDK.AWS.Events.Targets.SqsQueueProps;

namespace BrightHome.Stage14.Infra;

/// <summary>
/// The same stack as Stage 13 (Chapter 14 adds tests and a pipeline, not infrastructure).
/// Chapter 13's additions to the Chapter 9 design: an archive of the bus's events for replay,
/// retention for every consumer's duplicate protection, a check for orders left behind, an
/// hourly reservations reconciliation, and a dead-letter redrive that checks before it moves.
/// </summary>
public sealed class Stage14Stack : Stack
{
    private const string Handlers = "BrightHome.OrderFunctions::BrightHome.OrderFunctions.Functions::";
    private readonly Code _code = Code.FromAsset("build/order-functions");
    private readonly Dictionary<string, string> _environment = [];

    public Stage14Stack(Construct scope, string id, IStackProps props) : base(scope, id, props)
    {
        // ---------------------------------------------------------------- tables
        var orders = NewTable("Orders", stream: true);
        orders.AddGlobalSecondaryIndex(new GlobalSecondaryIndexProps
        {
            IndexName = "pending",
            PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "gsi1pk", Type = AttributeType.STRING },
            SortKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "gsi1sk", Type = AttributeType.STRING },
            ProjectionType = ProjectionType.ALL,
        });
        // Orders that are still Received, and only those, for the stranded-order check.
        orders.AddGlobalSecondaryIndex(new GlobalSecondaryIndexProps
        {
            IndexName = "received",
            PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "gsi2pk", Type = AttributeType.STRING },
            SortKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "gsi2sk", Type = AttributeType.STRING },
            ProjectionType = ProjectionType.KEYS_ONLY,
        });
        var partnerSim = NewTable("PartnerSim");                     // simulated warehouse, payment provider, customers and email
        var notifications = NewTable("Notifications", ttl: true);    // the notifier's own record, kept 60 days
        var reporting = NewTable("Reporting", ttl: true);            // the reporting team's counters; SEEN# records kept 30 days

        // ---------------------------------------------------------------- the event bus
        var bus = new EventBus(this, "OrdersBus", new EventBusProps { EventBusName = "brighthome-orders" });
        // Every order event is archived for a year, so a consumer can be replayed (Chapter 13).
        var archive = bus.Archive("OrdersArchive", new BaseArchiveProps
        {
            ArchiveName = "brighthome-orders-archive",
            Description = "BrightHome order events, for deliberate, limited replays",
            EventPattern = new EventPattern { Source = ["brighthome.orders"] },
            Retention = Duration.Days(365),
        });

        _environment["ORDERS_TABLE"] = orders.TableName;
        _environment["PARTNER_SIM_TABLE"] = partnerSim.TableName;
        _environment["NOTIFICATIONS_TABLE"] = notifications.TableName;
        _environment["REPORTING_TABLE"] = reporting.TableName;
        _environment["EVENT_BUS_NAME"] = bus.EventBusName;
        if (Node.TryGetContext("fault") is string fault) _environment["FAULT_INJECTION"] = fault;

        // ---------------------------------------------------------------- accepting orders
        var receiveOrder = NewFunction("ReceiveOrder");
        var getOrder = NewFunction("GetOrder");
        orders.Grant(receiveOrder, "dynamodb:UpdateItem", "dynamodb:PutItem", "dynamodb:GetItem");
        orders.Grant(getOrder, "dynamodb:GetItem");

        // ---------------------------------------------------------------- publishing
        var dispatchOutbox = NewFunction("DispatchOutbox");
        var sweepOutbox = NewFunction("SweepOutbox");
        orders.Grant(dispatchOutbox, "dynamodb:UpdateItem");
        orders.Grant(sweepOutbox, "dynamodb:Query", "dynamodb:UpdateItem");
        bus.GrantPutEventsTo(dispatchOutbox);
        bus.GrantPutEventsTo(sweepOutbox);
        partnerSim.Grant(dispatchOutbox, "dynamodb:PutItem"); // only for the optional teaching fault

        var streamFailures = new Queue(this, "DispatchStreamDlq", new QueueProps { RetentionPeriod = Duration.Days(14) });
        dispatchOutbox.AddEventSource(new DynamoEventSource(orders, new DynamoEventSourceProps
        {
            StartingPosition = StartingPosition.LATEST,
            BatchSize = 10,
            ReportBatchItemFailures = true,
            RetryAttempts = 10,
            OnFailure = new SqsDlq(streamFailures),
            // { "eventName": ["INSERT"], "dynamodb": { "NewImage": { "pk": { "S": [ { "prefix": "OUTBOX#" } ] } } } }
            Filters =
            [
                FilterCriteria.Filter(new Dictionary<string, object>
                {
                    ["eventName"] = new object[] { "INSERT" },
                    ["dynamodb"] = new Dictionary<string, object>
                    {
                        ["NewImage"] = new Dictionary<string, object>
                        {
                            ["pk"] = new Dictionary<string, object>
                            {
                                ["S"] = new object[] { new Dictionary<string, object> { ["prefix"] = "OUTBOX#" } },
                            },
                        },
                    },
                }),
            ],
        }));
        new Rule(this, "SweepOutboxSchedule", new RuleProps
        {
            Schedule = Schedule.Rate(Duration.Minutes(5)),
            Targets = [new LambdaFunction(sweepOutbox)],
        });

        // ---------------------------------------------------------------- the workflow (Chapter 9)
        var taskNames = new[] { "WarehouseReserve", "RecordOrderState", "CapturePayment", "ResolvePayment", "RequestShipment",
            "RegisterDispatchWait", "VoidAuthorization", "ReleaseStock", "RefundPayment" };
        var tasks = taskNames.ToDictionary(n => n, n => NewFunction(n));
        foreach (var fn in tasks.Values)
        {
            orders.Grant(fn, "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem");
            partnerSim.Grant(fn, "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem");
        }
        // The warehouse allows five requests a second, so the adapter runs at most two copies (Chapter 9).
        ((CfnFunction)tasks["WarehouseReserve"].Node.DefaultChild!).ReservedConcurrentExecutions = 2;

        var workflowLogs = new LogGroup(this, "OrderProcessLogs", new LogGroupProps { Retention = RetentionDays.ONE_WEEK, RemovalPolicy = RemovalPolicy.DESTROY });
        var orderProcess = new StateMachine(this, "OrderProcess", new StateMachineProps
        {
            StateMachineType = StateMachineType.STANDARD,
            DefinitionBody = DefinitionBody.FromFile("workflow/order-process.asl.json"),
            DefinitionSubstitutions = taskNames.ToDictionary(n => n + "Arn", n => tasks[n].FunctionArn),
            Logs = new Amazon.CDK.AWS.StepFunctions.LogOptions { Destination = workflowLogs, Level = LogLevel.ERROR },
        });
        foreach (var fn in tasks.Values) fn.GrantInvoke(orderProcess);

        // RegisterDispatchWait completes the task itself when the notice arrived early. Its
        // permission is a separate policy: the function's default policy would make the
        // state machine and the function depend on each other.
        // states:SendTaskSuccess supports no resource-level permissions (the Service
        // Authorization Reference lists no resource type for it), so the resource must be "*".
        // Access is limited instead by granting it only to the two roles that need it:
        // this function and the DispatchNotice function below.
        new Policy(this, "RegisterDispatchWaitCallback", new PolicyProps
        {
            Roles = [tasks["RegisterDispatchWait"].Role!],
            Statements = [new PolicyStatement(new PolicyStatementProps { Actions = ["states:SendTaskSuccess"], Resources = ["*"] })],
        });

        // ---------------------------------------------------------------- subscribers
        // The order coordinator: OrderReceived only. It starts the workflow.
        var coordinator = Subscribe("OrderCoordinator", "order-coordinator", bus, ["OrderReceived"]);
        orders.Grant(coordinator, "dynamodb:GetItem");
        orderProcess.GrantStartExecution(coordinator);
        orderProcess.GrantExecution(coordinator, "states:DescribeExecution");
        coordinator.AddEnvironment("STATE_MACHINE_ARN", orderProcess.StateMachineArn);

        // The warehouse's dispatch notices (POST /partners/warehouse/dispatch-notices).
        var dispatchNotice = NewFunction("DispatchNotice");
        orders.Grant(dispatchNotice, "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem");
        partnerSim.Grant(dispatchNotice, "dynamodb:GetItem");
        dispatchNotice.AddToRolePolicy(new PolicyStatement(new PolicyStatementProps { Actions = ["states:SendTaskSuccess"], Resources = ["*"] }));

        // ---------------------------------------------------------------- recovery (Chapter 13)
        var findStranded = NewFunction("FindStrandedOrders");
        orders.Grant(findStranded, "dynamodb:Query");
        orderProcess.GrantExecution(findStranded, "states:DescribeExecution");
        findStranded.AddEnvironment("STATE_MACHINE_ARN", orderProcess.StateMachineArn);
        new Rule(this, "FindStrandedOrdersSchedule", new RuleProps { Schedule = Schedule.Rate(Duration.Minutes(5)), Targets = [new LambdaFunction(findStranded)] });

        var reconcile = NewFunction("ReconcileReservations");
        orders.Grant(reconcile, "dynamodb:GetItem");
        partnerSim.Grant(reconcile, "dynamodb:Scan");
        new Rule(this, "ReconcileReservationsSchedule", new RuleProps { Schedule = Schedule.Rate(Duration.Hours(1)), Targets = [new LambdaFunction(reconcile)] });

        // Invoked by a person, never on a schedule: see the README.
        var redrive = NewFunction("RedriveCoordinatorDlq");
        var (coordinatorQueue, coordinatorDlq) = _queues["OrderCoordinator"];
        orders.Grant(redrive, "dynamodb:GetItem");
        coordinatorDlq.GrantConsumeMessages(redrive);
        coordinatorQueue.GrantSendMessages(redrive);
        redrive.AddEnvironment("COORDINATOR_DLQ_URL", coordinatorDlq.QueueUrl);
        redrive.AddEnvironment("COORDINATOR_QUEUE_URL", coordinatorQueue.QueueUrl);

        // Alerts are log lines; a metric filter counts them, and an alarm fires on any (Chapter 12).
        foreach (var (fn, kind) in new[] { (coordinator, "OrderStranded"), (dispatchNotice, "DispatchNoticeAfterTaskClosed"), (dispatchNotice, "DispatchNoticeConflict"),
                     (findStranded, "OrderStranded"), (reconcile, "ReconciliationDifference") })
        {
            var alertId = fn.Node.Id + kind;
            var metric = new MetricFilter(this, alertId + "Filter", new MetricFilterProps
            {
                LogGroup = fn.LogGroup,
                FilterPattern = FilterPattern.AnyTerm("alert=" + kind),
                MetricNamespace = "BrightHome",
                MetricName = kind,
                MetricValue = "1",
            }).Metric(new MetricOptions { Statistic = "Sum", Period = Duration.Minutes(5) });
            new Alarm(this, alertId + "Alarm", new AlarmProps
            {
                Metric = metric,
                Threshold = 1,
                EvaluationPeriods = 1,
                ComparisonOperator = ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                TreatMissingData = TreatMissingData.NOT_BREACHING,
                AlarmDescription = $"BrightHome: {kind}. See the stage README and Chapter 9.",
            });
        }

        // Customer notifications: the events a customer should hear about.
        var notifier = Subscribe("NotifyCustomer", "customer-notifications", bus, ["OrderReceived", "StockUnavailable"]);
        partnerSim.Grant(notifier, "dynamodb:GetItem", "dynamodb:PutItem");
        notifications.Grant(notifier, "dynamodb:GetItem", "dynamodb:UpdateItem");

        // Reporting: every order event.
        var reportingWorker = Subscribe("UpdateReporting", "reporting", bus, detailTypes: null);
        reporting.Grant(reportingWorker, "dynamodb:PutItem", "dynamodb:UpdateItem");

        // ---------------------------------------------------------------- simulated partners
        Seed("WarehouseStockWH778", partnerSim, "WAREHOUSE#STOCK#WH778", ("available", "N", "140"));
        Seed("WarehouseStockWH780", partnerSim, "WAREHOUSE#STOCK#WH780", ("available", "N", "0"));
        Seed("CustomerC2207", partnerSim, "CUSTOMER#C2207", ("email", "S", "mara@example.com"));

        // ---------------------------------------------------------------- the API
        var api = new HttpApi(this, "OrdersApi", new HttpApiProps
        {
            ApiName = "brighthome-stage14",
            DefaultAuthorizer = new HttpIamAuthorizer(), // signed requests only (see README)
        });
        api.AddRoutes(new AddRoutesOptions { Path = "/orders", Methods = [HttpMethod.POST], Integration = new HttpLambdaIntegration("ReceiveOrderIntegration", receiveOrder) });
        api.AddRoutes(new AddRoutesOptions { Path = "/orders/{orderId}", Methods = [HttpMethod.GET], Integration = new HttpLambdaIntegration("GetOrderIntegration", getOrder) });
        api.AddRoutes(new AddRoutesOptions { Path = "/partners/warehouse/dispatch-notices", Methods = [HttpMethod.POST], Integration = new HttpLambdaIntegration("DispatchNoticeIntegration", dispatchNotice) });

        new CfnOutput(this, "ApiUrl", new CfnOutputProps { Value = api.ApiEndpoint });
        new CfnOutput(this, "OrdersTableName", new CfnOutputProps { Value = orders.TableName });
        new CfnOutput(this, "PartnerSimTableName", new CfnOutputProps { Value = partnerSim.TableName });
        new CfnOutput(this, "ReportingTableName", new CfnOutputProps { Value = reporting.TableName });
        new CfnOutput(this, "EventBusName", new CfnOutputProps { Value = bus.EventBusName });
        new CfnOutput(this, "StateMachineArn", new CfnOutputProps { Value = orderProcess.StateMachineArn });
        new CfnOutput(this, "ArchiveName", new CfnOutputProps { Value = archive.ArchiveName });
        new CfnOutput(this, "RedriveFunctionName", new CfnOutputProps { Value = redrive.FunctionName });
    }

    /// <summary>
    /// One subscriber, wired as Chapter 7 describes: a rule on the bus, the subscriber's own
    /// queue (with its own dead-letter queue), a dead-letter queue for events the rule cannot
    /// deliver, and a worker reading the queue with partial batch responses.
    /// </summary>
    private readonly Dictionary<string, (Queue Queue, Queue Dlq)> _queues = [];

    private Function Subscribe(string handler, string name, EventBus bus, string[]? detailTypes, int? maxConcurrency = null)
    {
        var dlq = new Queue(this, handler + "Dlq", new QueueProps { RetentionPeriod = Duration.Days(14) });
        var queue = new Queue(this, handler + "Queue", new QueueProps
        {
            VisibilityTimeout = Duration.Seconds(60),
            RetentionPeriod = Duration.Days(4),
            DeadLetterQueue = new DeadLetterQueue { Queue = dlq, MaxReceiveCount = 5 },
        });
        // Events the bus cannot deliver to the queue land here instead of being dropped
        // after EventBridge's 24 hours of retries (Chapter 7, "Publishing carefully").
        var undeliverable = new Queue(this, handler + "RuleDlq", new QueueProps { RetentionPeriod = Duration.Days(14) });

        new Rule(this, handler + "Rule", new RuleProps
        {
            EventBus = bus,
            RuleName = name,
            EventPattern = new EventPattern { Source = ["brighthome.orders"], DetailType = detailTypes },
            // The SqsQueue target also adds the queue's resource policy: only this rule may send to it.
            Targets = [new SqsQueue(queue, new SqsQueueProps { DeadLetterQueue = undeliverable })],
        });

        _queues[handler] = (queue, dlq);
        var function = NewFunction(handler);
        function.AddEventSource(new SqsEventSource(queue, new SqsEventSourceProps
        {
            BatchSize = 5,
            ReportBatchItemFailures = true,
            MaxConcurrency = maxConcurrency,
        }));
        new CfnOutput(this, handler + "QueueUrl", new CfnOutputProps { Value = queue.QueueUrl });
        return function;
    }

    private Table NewTable(string name, bool stream = false, bool ttl = false) => new(this, name, new TableProps
    {
        PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "pk", Type = AttributeType.STRING },
        BillingMode = BillingMode.PAY_PER_REQUEST,
        RemovalPolicy = RemovalPolicy.DESTROY, // practice-account setting: cdk destroy deletes the data
        Stream = stream ? StreamViewType.NEW_IMAGE : null,
        TimeToLiveAttribute = stream || ttl ? "expiresAt" : null,
    });

    private Function NewFunction(string name) => new(this, name, new FunctionProps
    {
        Runtime = Runtime.DOTNET_10,
        Handler = Handlers + name,
        Code = _code,
        MemorySize = 512,
        Timeout = Duration.Seconds(10),
        Environment = _environment,
        LogGroup = new LogGroup(this, name + "Logs", new LogGroupProps { Retention = RetentionDays.ONE_WEEK, RemovalPolicy = RemovalPolicy.DESTROY }),
    });

    private void Seed(string id, Table table, string pk, params (string Name, string Type, string Value)[] attributes)
    {
        var item = new Dictionary<string, object> { ["pk"] = new Dictionary<string, object> { ["S"] = pk } };
        foreach (var (name, type, value) in attributes) item[name] = new Dictionary<string, object> { [type] = value };
        new AwsCustomResource(this, "Seed" + id, new AwsCustomResourceProps
        {
            OnCreate = new AwsSdkCall
            {
                Service = "DynamoDB",
                Action = "putItem",
                Parameters = new Dictionary<string, object> { ["TableName"] = table.TableName, ["Item"] = item },
                PhysicalResourceId = PhysicalResourceId.Of("seed-" + id),
            },
            Policy = AwsCustomResourcePolicy.FromSdkCalls(new SdkCallsPolicyOptions { Resources = [table.TableArn] }),
            InstallLatestAwsSdk = false,
        });
    }
}
