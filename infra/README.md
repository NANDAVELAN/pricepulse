# Infrastructure as code (Terraform)

This folder describes PricePulse's AWS resources as code. It covers the two price sync queues,
the role that lets GitHub deploy the price sync Lambda, and the chat's read-only role; everything else was made by hand in the console and is listed in [context.md](../context.md).

| File | What it is |
|---|---|
| `main.tf` | The two SQS queues, with their real settings |
| `github_deploy.tf` | The role that GitHub Actions uses to deploy the price sync Lambda, without stored AWS keys |
| `chat_role.tf` | The role that runs the SQL written by the chat. It can only query Redshift |
| `.terraform.lock.hcl` | The exact AWS provider version, so every computer uses the same one |
| `terraform.tfstate` | Terraform's record of what it manages. It holds account details, so git ignores it and it stays on this computer |

## Use it

Install Terraform, run `aws login`, then:

```powershell
cd infra
terraform init     # downloads the AWS provider, once
terraform plan     # shows what would change. It should say "No changes"
terraform apply    # makes the changes. Run it only after reading the plan
```

## How the queues were brought in

They already existed, so Terraform was told to take them over instead of creating new ones:

```powershell
terraform import aws_sqs_queue.price_sync     <URL of pricepulse-price-sync-q>
terraform import aws_sqs_queue.price_sync_dlq <URL of pricepulse-price-sync-dlq>
```

`aws sqs get-queue-url --queue-name <name>` prints each URL. A plan with no changes afterwards proved the code matched.

## Limits

- The state is local. On a new computer, run the two imports again. A team would keep it in an S3 bucket instead.
- CI only checks that the code is valid (`fmt`, `validate`). It has no AWS access, so it never runs `plan` or `apply`.
