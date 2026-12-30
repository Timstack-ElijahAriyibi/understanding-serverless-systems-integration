using Amazon.CDK;
using Amazon.CDK.AWS.Apigatewayv2;
using Amazon.CDK.AWS.DynamoDB;
using Amazon.CDK.AWS.Lambda;
using Amazon.CDK.AWS.Logs;
using Amazon.CDK.AwsApigatewayv2Authorizers;
using Amazon.CDK.AwsApigatewayv2Integrations;
using Constructs;
using HttpMethod = Amazon.CDK.AWS.Apigatewayv2.HttpMethod;

namespace BrightHome.Stage04.Infra;

/// <summary>
/// Chapter 4's design: an HTTP API front door, two Lambda functions, and one
/// DynamoDB table that holds orders, submission keys and the order counter.
/// </summary>
public sealed class Stage04Stack : Stack
{
    private const string Handlers = "BrightHome.OrderFunctions::BrightHome.OrderFunctions.Functions::";

    public Stage04Stack(Construct scope, string id, IStackProps props) : base(scope, id, props)
    {
        var orders = new Table(this, "Orders", new TableProps
        {
            PartitionKey = new Amazon.CDK.AWS.DynamoDB.Attribute { Name = "pk", Type = AttributeType.STRING },
            BillingMode = BillingMode.PAY_PER_REQUEST,
            // Practice-account setting: "cdk destroy" deletes the table and its data.
            // A real order table would keep its data and have backups turned on.
            RemovalPolicy = RemovalPolicy.DESTROY,
        });

        // Both functions come from the same published code, built by ./build.sh.
        var code = Code.FromAsset("build/order-functions");

        var receiveOrder = NewFunction("ReceiveOrder", "ReceiveOrder", code, orders);
        var getOrder = NewFunction("GetOrder", "GetOrder", code, orders);

        // Least privilege (Chapter 11): each function gets only the operations it uses.
        // TransactWriteItems with Put items is authorized by dynamodb:PutItem.
        orders.Grant(receiveOrder, "dynamodb:UpdateItem", "dynamodb:PutItem", "dynamodb:GetItem");
        orders.Grant(getOrder, "dynamodb:GetItem");

        var api = new HttpApi(this, "OrdersApi", new HttpApiProps
        {
            ApiName = "brighthome-stage04",
            // Every route requires a request signed with AWS credentials, so the API
            // is not open to the whole internet while you practice (see README).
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
    }

    private Function NewFunction(string id, string handlerMethod, Code code, Table orders)
    {
        var logs = new LogGroup(this, id + "Logs", new LogGroupProps
        {
            Retention = RetentionDays.ONE_WEEK,
            RemovalPolicy = RemovalPolicy.DESTROY,
        });

        return new Function(this, id, new FunctionProps
        {
            Runtime = Runtime.DOTNET_10,
            Handler = Handlers + handlerMethod,
            Code = code,
            MemorySize = 512,
            // Well under the HTTP API's 30-second limit (Chapter 3).
            Timeout = Duration.Seconds(10),
            Environment = new Dictionary<string, string> { ["ORDERS_TABLE"] = orders.TableName },
            LogGroup = logs,
        });
    }
}
