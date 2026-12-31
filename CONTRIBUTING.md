# Contributing Guidelines

Thank you for your interest in contributing to our project. Whether it's a bug report, new feature, correction, or additional
documentation, we greatly value feedback and contributions from our community.

Please read through this document before submitting any issues or pull requests to ensure we have all the necessary
information to effectively respond to your bug report or contribution.


## Reporting Bugs/Feature Requests

We welcome you to use the GitHub issue tracker to report bugs or suggest features.

When filing an issue, please check existing open, or recently closed, issues to make sure somebody else hasn't already
reported the issue. Please try to include as much information as you can. Details like these are incredibly useful:

* A reproducible test case or series of steps
* The version of our code being used
* Any modifications you've made relevant to the bug
* Anything unusual about your environment or deployment


## Contributing via Pull Requests
Contributions via pull requests are much appreciated. Before sending us a pull request, please ensure that:

1. You are working against the latest source on the *main* branch.
2. You check existing open, and recently merged, pull requests to make sure someone else hasn't addressed the problem already.
3. You open an issue to discuss any significant work - we would hate for your time to be wasted.

To send us a pull request, please:

1. Fork the repository.
2. Modify the source; please focus on the specific change you are contributing. If you also reformat all the code, it will be hard for us to focus on your change.
3. Ensure local tests pass. See [Integration Tests](#integration-tests) for the opt-in integration tests.
4. Commit to your fork using clear commit messages.
5. Send us a pull request, answering any default questions in the pull request interface.
6. Pay attention to any automated CI failures reported in the pull request, and stay involved in the conversation.

GitHub provides additional document on [forking a repository](https://help.github.com/articles/fork-a-repo/) and
[creating a pull request](https://help.github.com/articles/creating-a-pull-request/).


## Integration Tests
Integration tests are opt-in and do not run as part of `./mvnw clean install`. They create and delete real S3 buckets, Access Grants locations and grants in your AWS account, which incurs costs. They don't create or change any IAM roles or policies.

**Do not run the integration tests against a production or shared account.** Use a dedicated test account.

Prerequisites: JDK 8 or later, and AWS credentials that can assume the test role.

1. In `default.properties`, set `accountId`, `region` and `cross_region`. Use regions that are enabled for the account. Teardown always tries to delete the Access Grants instance in both regions, and the delete succeeds whenever the instance is empty. So pick regions that either have no Access Grants instance, or have an instance with locations the tests don't own.
2. Create the IAM role named by `IamRoleName` in `default.properties` (default `aws-s3-access-grants-sdk-plugin-integration-role`), and attach the trust and permissions policies from [Example IAM policies](#example-iam-policies) to it yourself. The tests run as this role, use it as the IAM role of the Access Grants locations, and grant it access.
3. Add an AWS profile that assumes this role, for example in `~/.aws/config`:

   ```
   [profile aws-test-account]
   role_arn = arn:aws:iam::<ACCOUNT_ID>:role/aws-s3-access-grants-sdk-plugin-integration-role
   source_profile = <a profile with credentials in this account>
   ```

   The default `credentialsProfile` in `default.properties` is `aws-test-account`, so no change is needed if you use that name. Otherwise set `credentialsProfile` to your profile name. Also export the profile with `export AWS_PROFILE=aws-test-account`. The test `call_s3_with_plugin_invalid_default_credentials_provider_request_failure` builds its S3 client without a credentials provider, so it uses the SDK's default credential chain.
4. Run the tests:

```./mvnw verify -Pintegration-tests```

**Do not commit your edits to `default.properties`.** It is tracked in git, so your account id would be pushed. Revert it (`git checkout default.properties`) or review `git diff` before committing.

To have git block commits with a non-empty `accountId`, enable the repo's pre-commit hook once per clone: `git config core.hooksPath .githooks`. This setting replaces any hooks you have in `.git/hooks` for this clone.

### Example IAM policies

Replace `<ACCOUNT_ID>` with your account id. The examples assume the default role name.

Trust policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "access-grants.s3.amazonaws.com",
        "AWS": "arn:aws:iam::<ACCOUNT_ID>:root"
      },
      "Action": ["sts:AssumeRole", "sts:SetSourceIdentity", "sts:SetContext"]
    }
  ]
}
```

Permissions policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "TestBuckets",
      "Effect": "Allow",
      "Action": ["s3:CreateBucket", "s3:DeleteBucket", "s3:ListBucket"],
      "Resource": "arn:aws:s3:::access-grants-sdk-*",
      "Condition": {"StringEquals": {"aws:ResourceAccount": "<ACCOUNT_ID>"}}
    },
    {
      "Sid": "TestObjects",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::access-grants-sdk-*/*",
      "Condition": {"StringEquals": {"aws:ResourceAccount": "<ACCOUNT_ID>"}}
    },
    {
      "Sid": "AccessGrants",
      "Effect": "Allow",
      "Action": [
        "s3:CreateAccessGrantsInstance",
        "s3:GetAccessGrantsInstance",
        "s3:DeleteAccessGrantsInstance",
        "s3:CreateAccessGrantsLocation",
        "s3:ListAccessGrantsLocations",
        "s3:DeleteAccessGrantsLocation",
        "s3:CreateAccessGrant",
        "s3:GetAccessGrant",
        "s3:ListAccessGrants",
        "s3:DeleteAccessGrant",
        "s3:GetDataAccess",
        "s3:GetAccessGrantsInstanceForPrefix"
      ],
      "Resource": "arn:aws:s3:*:<ACCOUNT_ID>:access-grants/default*"
    },
    {
      "Sid": "PassRoleToAccessGrants",
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::<ACCOUNT_ID>:role/aws-s3-access-grants-sdk-plugin-integration-role",
      "Condition": {"StringEquals": {"iam:PassedToService": "access-grants.s3.amazonaws.com"}}
    },
    {
      "Sid": "Metrics",
      "Effect": "Allow",
      "Action": "cloudwatch:PutMetricData",
      "Resource": "*",
      "Condition": {"StringEquals": {"cloudwatch:namespace": "S3AccessGrantsPlugin"}}
    }
  ]
}
```

## Finding contributions to work on
Looking at the existing issues is a great way to find something to contribute on. As our projects, by default, use the default GitHub issue labels (enhancement/bug/duplicate/help wanted/invalid/question/wontfix), looking at any 'help wanted' issues is a great place to start.


## Code of Conduct
This project has adopted the [Amazon Open Source Code of Conduct](https://aws.github.io/code-of-conduct).
For more information see the [Code of Conduct FAQ](https://aws.github.io/code-of-conduct-faq) or contact
opensource-codeofconduct@amazon.com with any additional questions or comments.


## Security issue notifications
If you discover a potential security issue in this project we ask that you notify AWS/Amazon Security via our [vulnerability reporting page](http://aws.amazon.com/security/vulnerability-reporting/). Please do **not** create a public github issue.


## Licensing

See the [LICENSE](LICENSE) file for our project's licensing. We will ask you to confirm the licensing of your contribution.
