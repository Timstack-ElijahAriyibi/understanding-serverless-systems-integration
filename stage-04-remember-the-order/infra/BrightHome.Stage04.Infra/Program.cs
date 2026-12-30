using Amazon.CDK;
using BrightHome.Stage04.Infra;

var app = new App();

new Stage04Stack(app, "BrightHome-Stage04", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 4: durable, idempotent order acceptance (practice account only)",
});

app.Synth();
