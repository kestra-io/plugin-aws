# How to use the AWS plugin

Authenticate with task-level credentials or let the default credentials provider chain discover them from the environment.

## Authentication

All tasks must be authenticated for the AWS Platform.

You can either set up the credentials in the task or let the [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) search for credentials.

To set up the credentials in the task, you can use:
- The `accessKeyId` and `secretKeyId` properties for using the static credential provider
- The `sessionToken` property in conjunction with `accessKeyId` and `secretKeyId` for temporal credentials
- Or the `stsRoleArn`, `stsRoleExternalId` and `stsRoleSessionName` properties for STS assume role credentials

When defining credentials in the task, it is best practice to use [secrets](https://kestra.io/docs/concepts/secret).

The [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) looks for credentials in this order:
- **Java System Properties** - `aws.accessKeyId` and `aws.secretAccessKey`
- **Environment Variables** - `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
- Web Identity Token credentials from system properties or environment variables
- Credential profiles file at the default location (`~/.aws/credentials`)
- Amazon EC2 container service credentials via `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`
- Instance profile credentials from the Amazon EC2 metadata service

## Common properties

Set `region` on each task. Most tasks also accept `endpointOverride` for connecting to custom or locally hosted endpoints such as LocalStack.

Use `proxy` to route the AWS calls through an HTTP proxy with optional Basic authentication. It is used only when `address` is set and `port` is then required; `type` must be `HTTP`. When a proxy is set, the JVM proxy properties and the `HTTP_PROXY` / `NO_PROXY` environment variables are ignored. `cli.AwsCLI` exports it as `HTTPS_PROXY` / `https_proxy` and `HTTP_PROXY` / `http_proxy`; a pair that `env` already sets in either case is kept. It also exports `NO_PROXY` / `no_proxy` with only the EC2 instance metadata endpoints (`169.254.169.254,fd00:ec2::254`), unless `env` sets either of them, so an inherited worker value cannot bypass the proxy while instance-role credentials are still fetched directly.

## Tasks

Tasks span the most commonly used AWS services. The `s3` package covers uploads, downloads, copies, deletions, and file-arrival triggers. For messaging and streaming, `sqs` and `sns` handle queue consumption and publishing (and `sqs` can purge a queue or dead-letter queue in one call) while `kinesis` covers high-throughput record streaming; both SQS and Kinesis offer a polling `Trigger` (one execution per batch) and a `RealtimeTrigger` (one execution per record) — use `Trigger` for controlled throughput and `RealtimeTrigger` for low-latency processing.

For data and compute, `athena` queries S3 data with SQL, `glue` manages ETL jobs, `emr` runs Spark and Hadoop workloads, and `lambda` invokes serverless functions. `dynamodb` covers key-value reads and writes, `cloudwatch` pushes and queries custom metrics (with a metric-based `Trigger`), and `eventbridge` publishes events to an event bus. For infrastructure and authentication, `cloudformation` creates and deletes stacks, and `ecr` and `auth` mint short-lived tokens (ECR registry auth and EKS cluster auth respectively). Use `cli.AwsCLI` for any operation not covered by a dedicated task.

For AI workloads, `bedrock` provides direct access to Amazon Bedrock foundation models: `InvokeModel` sends raw payloads to any model, `Converse` and `ConverseStream` use the unified Converse API for model-agnostic multi-turn chat, and `ListFoundationModels` discovers available models in your region.

For FHIR healthcare workloads, `healthlake` integrates with Amazon HealthLake: `CreateDatastore`, `DescribeDatastore`, `ListDatastores`, and `DeleteDatastore` manage FHIR R4 data stores, while `StartImportJob`, `DescribeImportJob`, `StartExportJob`, and `DescribeExportJob` orchestrate bulk FHIR data movement from and to S3. A `Trigger` fires flows when import or export jobs reach a terminal state.

For managed Kafka workloads, `msk` integrates with Amazon MSK: `CreateCluster`, `DescribeCluster`, `ListClusters`, and `DeleteCluster` manage cluster lifecycle, `GetBootstrapBrokers` retrieves broker connection strings to pass directly to `plugin-kafka` tasks, and a `Trigger` fires flows when a cluster reaches a target state such as `ACTIVE`.

For FinOps workloads, `billing` reads AWS Cost Explorer and AWS Budgets: `GetCostAndUsage` returns cost and usage grouped by service, account or tag, `GetCostForecast` forecasts future spend, and `GetAnomalies` lists the anomalies detected by Cost Anomaly Detection, while `DescribeBudgets` and `DescribeBudget` return budgets with their actual and forecasted spend. `BudgetThresholdTrigger` starts a flow once per budget period when a budget's actual or forecasted spend crosses a percentage of its limit, and `AnomalyTrigger` starts a flow with the cost anomalies it has not reported yet. Cost Explorer is a paid API ($0.01 per request), so keep `maxPages` low; the Budgets API is free.

For security workloads, `guardduty` works with Amazon GuardDuty findings: `List` and `Get` read them, `Archive` moves them out of the active queue or back into it, `UpdateFeedback` marks them as useful or not, and `ListDetectors` returns the detector ID of a region. A `Trigger` starts a flow on new or updated findings.

## Inventory resources with Resource Explorer

`resource.Fetch` lists the resources of an account with AWS Resource Explorer and writes one Ion record per resource to internal storage. The region needs an aggregator index and a user-owned default view that includes tags, or a `viewArn`.

Exact `includeTypes` such as `s3:bucket` are sent to Resource Explorer, globs are applied by the task. Default resources (service-linked roles, AWS managed policies and KMS aliases, default RDS parameter and option groups) are written as ID-only rows with `excluded: true` unless `includeDefaults` is `true`.
