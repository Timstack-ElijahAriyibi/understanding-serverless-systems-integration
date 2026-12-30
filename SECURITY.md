# Security

This is a teaching project. Its stages are meant for practice AWS accounts only, and they use teaching stand-ins that are **not** secure for real use, such as the `x-demo-customer-id` header. Each stage README marks these.

If you find a security problem in the code or in the deployment instructions, for example a permission broader than a stage needs, please open an issue. If the problem should not be public, contact the author through the GitHub profile instead.

Never commit AWS credentials. The CI workflow uses none, and the example delivery pipeline in `stage-14-delivery/pipeline` uses OpenID Connect, with no stored keys.
