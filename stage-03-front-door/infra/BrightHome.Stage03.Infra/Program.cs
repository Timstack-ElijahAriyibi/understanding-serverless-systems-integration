using Amazon.CDK;
using BrightHome.Stage03.Infra;

var app = new App();

new Stage03Stack(app, "BrightHome-Stage03", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 3: a front door and a first function (practice account only)",
});

app.Synth();
