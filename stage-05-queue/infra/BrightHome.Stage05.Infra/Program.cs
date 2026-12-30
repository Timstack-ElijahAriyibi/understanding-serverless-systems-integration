using Amazon.CDK;
using BrightHome.Stage05.Infra;

var app = new App();

new Stage05Stack(app, "BrightHome-Stage05", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 5: a queue between orders and the warehouse (practice account only)",
});

app.Synth();
