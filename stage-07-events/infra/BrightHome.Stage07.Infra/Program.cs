using Amazon.CDK;
using BrightHome.Stage07.Infra;

var app = new App();

new Stage07Stack(app, "BrightHome-Stage07", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 7: tell every team that needs to know (practice account only)",
});

app.Synth();
