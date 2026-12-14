# How to use the AWS Resources plugin

The `resource` sub-plugin lists the resources of an AWS account with AWS Resource Explorer and writes one Ion record per resource, with the same fields as the GCP and Azure resource tasks.

## Prerequisites

In the region you query, Resource Explorer needs:

- an **aggregator index**, so the view sees the resources of every region
- a **user-owned view** that includes tags: views owned by Resource Explorer return no tags

Pass the view with `viewArn`, or make it the default view of the region. The task checks these before listing and fails with the missing prerequisite.

## Authentication

The task inherits the standard `plugin-aws` authentication. Store credentials as [secrets](https://kestra.io/docs/concepts/secret).

```yaml
- id: fetch
  type: io.kestra.plugin.aws.resource.Fetch
  region: us-east-1
  accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
  secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
```

The IAM identity needs `resource-explorer-2:GetIndex`, `resource-explorer-2:GetDefaultView`, `resource-explorer-2:GetView` and `resource-explorer-2:Search`. To add endpoints to RDS and Redshift resources it also needs `rds:DescribeDBInstances`, `rds:DescribeDBClusters` and `redshift:DescribeClusters`. Without them a warning is logged and the resources are kept without endpoints.

## Output

- `uri`: Ion file, one record per resource
- `size`, `truncated`, `complete`, `schemaVersion`
- `scopes`: status of the view

When `complete` is `false`, a resource missing from the file may still exist. Resources removed by a filter stay in the file as ID-only rows with `excluded: true`.
