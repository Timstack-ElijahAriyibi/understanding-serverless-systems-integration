using Amazon.CDK;
using Amazon.CDK.AWS.Apigatewayv2;
using Amazon.CDK.AWS.DynamoDB;
using Amazon.CDK.AWS.Events;
using Amazon.CDK.AWS.Lambda;
using Amazon.CDK.AWS.Lambda.EventSources;
using Amazon.CDK.AWS.Logs;
using Amazon.CDK.AWS.SQS;
using Amazon.CDK.AwsApigatewayv2Authorizers;
using Amazon.CDK.AwsApigatewayv2Integrations;
using Amazon.CDK.CustomResources;
using Constructs;
using HttpMethod = Amazon.CDK.AWS.Apigatewayv2.HttpMethod;
using LambdaFunction = Amazon.CDK.AWS.Events.Targets.LambdaFunction;
using SqsQueue = Amazon.CDK.AWS.Events.Targets.SqsQueue;
using SqsQueueProps = Amazon.CDK.AWS.Events.Targets.SqsQueueProps;

namespace BrightHome.Stage07.Infra;

/// <summary>
/// Chapter 7's design: the dispatcher publishes to an EventBridge bus, and rules copy each
/// event to the queue of every subscriber that asked for it. Each subscriber has its own
/// queue, dead-letter queue, worker and table.
/// </summary>
public sealed class Stage07Stack : Stack
{
    private const string Handlers = "BrightHome.OrderFunctions::BrightHome.OrderFunctions.Functions::";
    private readonly Code _code = Code.FromAsset("build/order-functions");
    private readonly Dictionary<string, string> _environment = [];

    public Stage07Stack(Construct scope, string id, IStackProps props) : base(scope, id, props)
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
        var partnerSim = NewTable("PartnerSim");       // simulated warehouse, customers and email
        var notifications = NewTable("Notifications"); // the notifier's own record
        var reporting = NewTable("Reporting");         // the reporting team's own counters

        // ---------------------------------------------------------------- the event bus
        var bus = new EventBus(this, "OrdersBus", new EventBusProps { EventBusName = "brighthome-orders" });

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

        // ---------------------------------------------------------------- subscribers
        // The order coordinator: OrderReceived only. In this stage it reserves stock.
        var coordinator = Subscribe("OrderCoordinator", "order-coordinator", bus, ["OrderReceived"], maxConcurrency: 2);
        orders.Grant(coordinator, "dynamodb:GetItem", "dynamodb:UpdateItem", "dynamodb:PutItem");
        partnerSim.Grant(coordinator, "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem");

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
            ApiName = "brighthome-stage07",
            DefaultAuthorizer = new HttpIamAuthorizer(), // signed requests only (see README)
        });
        api.AddRoutes(new AddRoutesOptions { Path = "/orders", Methods = [HttpMethod.POST], Integration = new HttpLambdaIntegration("ReceiveOrderIntegration", receiveOrder) });
        api.AddRoutes(new AddRoutesOptions { Path = "/orders/{orderId}", Methods = [HttpMethod.GET], Integration = new HttpLambdaIntegration("GetOrderIntegration", getOrder) });

        new CfnOutput(this, "ApiUrl", new CfnOutputProps { Value = api.ApiEndpoint });
        new CfnOutput(this, "OrdersTableName", new CfnOutputProps { Value = orders.TableName });
        new CfnOutput(this, "PartnerSimTableName", new CfnOutputProps { Value = partnerSim.TableName });
        new CfnOutput(this, "ReportingTableName", new CfnOutputProps { Value = reporting.TableName });
        new CfnOutput(this, "EventBusName", new CfnOutputProps { Value = bus.EventBusName });
    }

    /// <summary>
    /// One subscriber, wired as Chapter 7 describes: a rule on the bus, the subscriber's own
    /// queue (with its own dead-letter queue), a dead-letter queue for events the rule cannot
    /// deliver, and a worker reading the queue with partial batch responses.
    /// </summary>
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

    private Table NewTable(string name, bool stream = false) => new(this, name, new TableProps
    {
        PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "pk", Type = AttributeType.STRING },
        BillingMode = BillingMode.PAY_PER_REQUEST,
        RemovalPolicy = RemovalPolicy.DESTROY, // practice-account setting: cdk destroy deletes the data
        Stream = stream ? StreamViewType.NEW_IMAGE : null,
        TimeToLiveAttribute = stream ? "expiresAt" : null,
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
