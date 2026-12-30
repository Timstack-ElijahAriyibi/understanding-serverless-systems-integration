# The delivery pipeline (example)

`deliver.yml` is Chapter 14's pipeline, written out in full. It is an **example**: it is not active in this repository, and it has **not been run** against real AWS accounts. It shows the shape of the pipeline:

1. Every change is built, tested and synthesized.
2. Changes to `main` are deployed to a test account.
3. A person approves the production deployment.

## No stored keys: OpenID Connect

Each job asks GitHub for a short-lived identity token. The `aws-actions/configure-aws-credentials` action exchanges it with AWS for temporary credentials for one named role. In AWS, each role's trust policy says which repository and which GitHub environment may assume it. For the production role, the policy would look like this; the account number is a placeholder:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "Federated": "arn:aws:iam::444455556666:oidc-provider/token.actions.githubusercontent.com" },
    "Action": "sts:AssumeRoleWithWebIdentity",
    "Condition": {
      "StringEquals": {
        "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
        "token.actions.githubusercontent.com:sub": "repo:YOUR-ORG/understanding-serverless-systems-integration:environment:production"
      }
    }
  }]
}
```

The role also needs permission to deploy CDK stacks. Usually that means permission to assume the roles that `cdk bootstrap` created in that account. Keep it to that: a deployment role that can do anything else is a role an attacker would like to have.

See GitHub's guide, "Configuring OpenID Connect in Amazon Web Services", and Chapter 14 for why each piece is there.
