using Amazon.CDK;
using Amazon.CDK.AWS.Apigatewayv2;
using Amazon.CDK.AWS.DynamoDB;
using Amazon.CDK.AWS.Lambda;
using Amazon.CDK.AWS.Lambda.EventSources;
using Amazon.CDK.AWS.Logs;
using Amazon.CDK.AWS.SQS;
using Amazon.CDK.AwsApigatewayv2Authorizers;
using Amazon.CDK.AwsApigatewayv2Integrations;
using Amazon.CDK.CustomResources;
using Constructs;
using HttpMethod = Amazon.CDK.AWS.Apigatewayv2.HttpMethod;

namespace BrightHome.Stage05.Infra;

/// <summary>
/// Chapter 5's design: Stage 4 plus a reserve-stock queue with a dead-letter queue, a
/// ReserveStock worker that reads it at a pace the warehouse can sustain, and a
/// simulated warehouse with its own table.
/// </summary>
public sealed class Stage05Stack : Stack
{
    private const string Handlers = "BrightHome.OrderFunctions::BrightHome.OrderFunctions.Functions::";

    public Stage05Stack(Construct scope, string id, IStackProps props) : base(scope, id, props)
    {
        var orders = new Table(this, "Orders", new TableProps
        {
            PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "pk", Type = AttributeType.STRING },
            BillingMode = BillingMode.PAY_PER_REQUEST,
            // Practice-account setting: "cdk destroy" deletes the table and its data.
            RemovalPolicy = RemovalPolicy.DESTROY,
        });

        // The simulated warehouse keeps its own data, apart from BrightHome's.
        var partnerSim = new Table(this, "PartnerSim", new TableProps
        {
            PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "pk", Type = AttributeType.STRING },
            BillingMode = BillingMode.PAY_PER_REQUEST,
            RemovalPolicy = RemovalPolicy.DESTROY,
        });

        // Where messages go after failing five times (Chapter 5, "What a queue does not solve").
        // Kept for 14 days, the maximum, so they outlive their time in the source queue.
        var deadLetters = new Queue(this, "ReserveStockDlq", new QueueProps
        {
            RetentionPeriod = Duration.Days(14),
        });

        var reserveStockQueue = new Queue(this, "ReserveStockQueue", new QueueProps
        {
            // Comfortably longer than the worker's 10-second timeout, so a slow but
            // healthy worker is not overtaken by a second copy of the same message.
            VisibilityTimeout = Duration.Seconds(60),
            RetentionPeriod = Duration.Days(4),
            DeadLetterQueue = new DeadLetterQueue { Queue = deadLetters, MaxReceiveCount = 5 },
        });

        var code = Code.FromAsset("build/order-functions");
        var common = new Dictionary<string, string>
        {
            ["ORDERS_TABLE"] = orders.TableName,
            ["PARTNER_SIM_TABLE"] = partnerSim.TableName,
            ["RESERVE_STOCK_QUEUE_URL"] = reserveStockQueue.QueueUrl,
        };
        // Optional teaching fault: cdk deploy -c fault=crash-after-reserve-once (see README).
        if (Node.TryGetContext("fault") is string fault) common["FAULT_INJECTION"] = fault;

        var receiveOrder = NewFunction("ReceiveOrder", code, common);
        var getOrder = NewFunction("GetOrder", code, common);
        var reserveStock = NewFunction("ReserveStock", code, common);

        // Least privilege (Chapter 11): each function gets only the operations it uses.
        orders.Grant(receiveOrder, "dynamodb:UpdateItem", "dynamodb:PutItem", "dynamodb:GetItem");
        reserveStockQueue.GrantSendMessages(receiveOrder);
        orders.Grant(getOrder, "dynamodb:GetItem");
        orders.Grant(reserveStock, "dynamodb:GetItem", "dynamodb:UpdateItem");
        partnerSim.Grant(reserveStock, "dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem");

        // The worker reads the queue through an event source mapping. Batches of up to
        // five; only failed messages are retried; at most two copies run at once, so the
        // warehouse sees no more than about five requests a second (Chapter 5, "Setting the pace").
        reserveStock.AddEventSource(new SqsEventSource(reserveStockQueue, new SqsEventSourceProps
        {
            BatchSize = 5,
            ReportBatchItemFailures = true,
            MaxConcurrency = 2,
        }));

        // Give the simulated warehouse its starting stock: 140 white lamps, no green ones.
        SeedStock("WH778", 140, partnerSim);
        SeedStock("WH780", 0, partnerSim);

        var api = new HttpApi(this, "OrdersApi", new HttpApiProps
        {
            ApiName = "brighthome-stage05",
            // Every route requires a request signed with AWS credentials (see README).
            DefaultAuthorizer = new HttpIamAuthorizer(),
        });
        api.AddRoutes(new AddRoutesOptions
        {
            Path = "/orders",
            Methods = [HttpMethod.POST],
            Integration = new HttpLambdaIntegration("ReceiveOrderIntegration", receiveOrder),
        });
        api.AddRoutes(new AddRoutesOptions
        {
            Path = "/orders/{orderId}",
            Methods = [HttpMethod.GET],
            Integration = new HttpLambdaIntegration("GetOrderIntegration", getOrder),
        });

        new CfnOutput(this, "ApiUrl", new CfnOutputProps { Value = api.ApiEndpoint });
        new CfnOutput(this, "OrdersTableName", new CfnOutputProps { Value = orders.TableName });
        new CfnOutput(this, "PartnerSimTableName", new CfnOutputProps { Value = partnerSim.TableName });
        new CfnOutput(this, "ReserveStockQueueUrl", new CfnOutputProps { Value = reserveStockQueue.QueueUrl });
        new CfnOutput(this, "ReserveStockDlqUrl", new CfnOutputProps { Value = deadLetters.QueueUrl });
    }

    private Function NewFunction(string name, Code code, Dictionary<string, string> environment) =>
        new(this, name, new FunctionProps
        {
            Runtime = Runtime.DOTNET_10,
            Handler = Handlers + name,
            Code = code,
            MemorySize = 512,
            Timeout = Duration.Seconds(10),
            Environment = environment,
            LogGroup = new LogGroup(this, name + "Logs", new LogGroupProps
            {
                Retention = RetentionDays.ONE_WEEK,
                RemovalPolicy = RemovalPolicy.DESTROY,
            }),
        });

    private void SeedStock(string sku, int units, Table table) =>
        new AwsCustomResource(this, "Seed" + sku, new AwsCustomResourceProps
        {
            OnCreate = new AwsSdkCall
            {
                Service = "DynamoDB",
                Action = "putItem",
                Parameters = new Dictionary<string, object>
                {
                    ["TableName"] = table.TableName,
                    ["Item"] = new Dictionary<string, object>
                    {
                        ["pk"] = new Dictionary<string, object> { ["S"] = "WAREHOUSE#STOCK#" + sku },
                        ["available"] = new Dictionary<string, object> { ["N"] = units.ToString() },
                    },
                },
                PhysicalResourceId = PhysicalResourceId.Of("seed-" + sku),
            },
            Policy = AwsCustomResourcePolicy.FromSdkCalls(new SdkCallsPolicyOptions { Resources = [table.TableArn] }),
            InstallLatestAwsSdk = false,
        });
}
