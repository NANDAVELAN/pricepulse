# Hosted console

How the Store Console runs on AWS, and how to operate it. It was deployed on 2026-12-15 in `us-east-1` with the AWS CLI. The site is at https://d2f8h0r4qi6ge7.cloudfront.net. Account IDs and resource IDs are left out because this repo is public; the commands below look them up.

## How it fits together

```mermaid
flowchart LR
    B[Browser] -->|1. username and password| C[Cognito user pool]
    C -->|2. access token| B
    B -->|3. HTTPS + token| CF[CloudFront]
    CF -->|HTTP, port 80| N
    subgraph EC2 server
        N[nginx] -->|page files| D[dist/]
        N -->|/api/| F[FastAPI on 127.0.0.1:8000]
    end
    F --> R[(Redshift)]
    F --> FH[Firehose]
    F --> S[(S3 status files)]
    F -->|LLM keys| P[SSM Parameter Store]
```

- **Login:** `LoginGate.jsx` sends the username and password straight to Cognito over HTTPS. The token is kept for that browser tab and lasts 12 hours.
- **Token check:** `backend/auth.py` runs on every API route except `/api/health`. It checks the signature, issuer, expiry, token type and app client, and answers 401 if any is wrong.
- **Users get no AWS access.** Only the server's role can reach Redshift, so a login allows what the app allows and nothing more.
- **Local use has no login:** with `COGNITO_USER_POOL_ID` and `COGNITO_CLIENT_ID` both empty, the check is off. Never host the app that way.

## Resources

All are tagged `Project=pricepulse`.

| Name | Type | Notes |
|---|---|---|
| `pricepulse-app` | EC2 t4g.micro, Amazon Linux 2023, 8 GB gp3 | App in `/opt/pricepulse`, service `pricepulse`, settings in `/etc/pricepulse.env` |
| `pricepulse-app-ec2-role` | IAM role and instance profile | Permissions below |
| `pricepulse-app-sg` | Security group | Port 80 from CloudFront's managed prefix list, `com.amazonaws.global.cloudfront.origin-facing`. No SSH |
| `pricepulse-users` | Cognito user pool, Lite tier | No self sign-up; app client `pricepulse-console` has no secret |
| "PricePulse Store Console" | CloudFront distribution | HTTP redirects to HTTPS; caching is off |
| `deploy/pricepulse-app.tar.gz` | File in `nandy-pricepulse-bronze` | The latest app package |

### Permissions of the server's role

| Allowed | On |
|---|---|
| Run Redshift Data API statements, and read the results of its own or cancel them (`redshift-data:CancelStatement`) | `pricepulse-wg` workgroup |
| Put records | `pricepulse-pos-bills-stream` |
| List | `nandy-pricepulse-bronze` (without it, S3 reports a missing status file as AccessDenied) |
| Read objects | `pricepulse/*` and the app package in that bucket |
| Write objects | `pricepulse/price_sync/latest/*`, for Undo |
| Read parameters | `/pricepulse/*` in Parameter Store |
| Switch to `pricepulse-chat-role`, allowed by that role's trust policy | The chat's SQL only, see below |
| `AmazonSSMManagedInstanceCore` | Shell and deploys through Session Manager |

IAM alone is not enough: Redshift also needs these grants, which were run once.

```sql
GRANT USAGE ON SCHEMA gold TO "IAMR:pricepulse-app-ec2-role";
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO "IAMR:pricepulse-app-ec2-role";
GRANT INSERT ON gold.gold_fact_price_changes TO "IAMR:pricepulse-app-ec2-role";
```

`ALL TABLES` covers only tables that exist at that moment. Run the `SELECT` grant again after adding a table.

### The chat's own login

SQL written by the chat's LLM does not run as the server's role. For that SQL only, the app switches to `pricepulse-chat-role` ([infra/chat_role.tf](../infra/chat_role.tf)), which can read but not write, and cannot read `customer_name`. The setting `CHAT_ROLE_ARN` holds the role's ARN: in `/etc/pricepulse.env` on the server, and in `store-console/backend/.env` locally. `terraform output chat_role_arn`, run in `infra`, prints it. If it is empty or the role cannot be used, the chat's queries fail; they never use the server's role instead.

```sql
CREATE USER "IAMR:pricepulse-chat-role" PASSWORD DISABLE;
GRANT USAGE ON SCHEMA gold TO "IAMR:pricepulse-chat-role";
GRANT SELECT ON
  gold.gold_dim_stores, gold.gold_dim_products, gold.gold_dim_suppliers, gold.gold_dim_date, gold.gold_dim_promotions,
  gold.gold_fact_orders, gold.gold_fact_sales, gold.gold_fact_payments, gold.gold_fact_inventory, gold.gold_fact_competitor,
  gold.gold_fact_price_changes, gold.gold_fact_returns, gold.gold_fact_pos_bills, gold.gold_fact_pos_bill_lines
TO "IAMR:pricepulse-chat-role";
-- Every column except customer_name
GRANT SELECT (customer_sk, customer_id, city, country, customer_segment, loyalty_tier, signup_date, is_active)
ON gold.gold_dim_customers TO "IAMR:pricepulse-chat-role";
-- By default every user may create tables in the public schema
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
```

Never grant this role `ALL TABLES`: that would include customer names. After adding a table that the chat should read, grant that table by name.

## Price sync stays on the local PC

**Sync prices** does not work on the hosted site and answers "Price sync is not set up". spencers.in refuses requests from AWS, so the crawl runs only in the local app, which sends the prices to SQS. `PRICE_SYNC_QUEUE_URL` is empty on the server on purpose. The hosted site shows the result of a local sync, because both read the same status file and tables.

## Everyday tasks

Run these in PowerShell from the project root, after `aws login`.

**Show the site address**

```powershell
aws cloudfront list-distributions --query "DistributionList.Items[?Comment=='PricePulse Store Console'].DomainName" --output text
```

**See what costs money, stop it, start it again**

```powershell
.\deploy\pricepulse-cost.ps1 status
.\deploy\pricepulse-cost.ps1 stop -WhatIf
.\deploy\pricepulse-cost.ps1 stop
.\deploy\pricepulse-cost.ps1 start
```

`-WhatIf` shows what would happen and changes nothing. [Saving credits](#saving-credits) explains what each action covers. Always start the server this way, not from the AWS Console: it gets a new address each time, and the script points CloudFront at it. The site address stays the same.

**Deploy the current checkout.** This builds the frontend, uploads the package without any `.env` file, replaces the app and checks its health. Run `npm ci` in `store-console/frontend` first on a new checkout.

```powershell
.\deploy\redeploy.ps1
```

The version before it stays in `/opt/pricepulse/previous`. To go back, open a shell (below) and run:

```bash
cd /opt/pricepulse && sudo mkdir bad && sudo mv backend dist bad/ && sudo mv previous/* . && sudo systemctl restart pricepulse
```

**Set or reset a password.** Cognito requires at least 8 characters with upper and lower case, a number and a symbol.

```powershell
$pool = aws cognito-idp list-user-pools --region us-east-1 --max-results 20 --query "UserPools[?Name=='pricepulse-users'].Id" --output text
$password = Read-Host "New password"
aws cognito-idp admin-set-user-password --region us-east-1 --user-pool-id $pool --username <username> --password $password --permanent
```

**Add a user,** then set their password as above.

```powershell
aws cognito-idp admin-create-user --region us-east-1 --user-pool-id $pool --username <username> --message-action SUPPRESS
```

**Add the chat keys.** The server reads them from Parameter Store each time the app starts and never writes them to disk.

```powershell
aws ssm put-parameter --region us-east-1 --name /pricepulse/HF_TOKEN --type SecureString --value (Read-Host "Key") --overwrite
```

Do the same for `/pricepulse/OPENROUTER_API_KEY`, then run `.\deploy\redeploy.ps1` or restart the service.

**Open a shell on the server:** AWS Console → EC2 → `pricepulse-app` → Connect → Session Manager.

## Cost

Estimates for `us-east-1` in December 2026, without free-tier credits for EC2:

| Part | Running all month | Stopped |
|---|---|---|
| Server | about $6 | $0 |
| Public IPv4 address | about $3.70 | $0 |
| 8 GB disk | about $0.65 | about $0.65 |
| Cognito | $0 up to 10,000 users a month | $0 |
| CloudFront | $0 up to 1 TB and 10 million requests a month | $0 |

Redshift is extra: every page view can wake it, and it bills $0.375 per RPU-hour while it is active. Check the [Cognito](https://aws.amazon.com/cognito/pricing/) and [CloudFront](https://aws.amazon.com/cloudfront/pricing/) pages for current prices.

### Saving credits

`deploy/pricepulse-cost.ps1` has five commands:

| Command | What it does | Saves |
|---|---|---|
| `status` | Shows the project's parts, their cost and any running job. Changes nothing | – |
| `stop` | Stops the server | About $0.32 a day ($10 a month) while stopped |
| `start` | Starts the server and points CloudFront at its new address | – |
| `glue-off` | Deletes the two VPC endpoints | About $0.48 a day ($14.60 a month) while deleted |
| `glue-on` | Creates them again, before a Silver to Gold run | – |

POS bills load through a Lambda, which needs neither the server nor the endpoints.

| Part | When it costs money | What `stop` does |
|---|---|---|
| Server | Every hour it runs | Stops it. The site is offline until `start` |
| Redshift Serverless | While something queries it | Nothing to stop: it pauses by itself. With the server off, the hosted site no longer wakes it |
| Glue jobs, Step Functions | While a job runs | Warns about a running job but never stops it, because that could leave tables half written |
| Firehose, SQS, SNS, Lambda | Per use, close to $0 | Leaves them alone. Turning off a Lambda's queue trigger would save nothing and stop price syncs or bill loads. Each bill load wakes Redshift, about $0.05 |
| Two VPC endpoints, `glue` and `sts` | **Every hour, about $14.60 a month together** | Leaves them alone. Use `glue-off` to delete them and `glue-on` to create them again |

The VPC endpoints cost more than the running server, but are needed only while the Silver to Gold Glue job runs, because it uses the Redshift connection. To run it:

```powershell
.\deploy\pricepulse-cost.ps1 glue-on
```

Wait for "Ready", run the job, and when it has finished:

```powershell
.\deploy\pricepulse-cost.ps1 glue-off
```

`glue-off` refuses to run while a Glue job or state machine is running. `glue-on` reads the subnet and security group from the Glue connection `pricepulse-redshift-conn`, so do not delete that connection. The endpoints hold no data, and they are the only thing the script ever deletes.

Redshift also has its own endpoint in the VPC, which AWS manages; `status` leaves it out. `status` checks only this project's own parts; look at AWS Billing for anything else in the account.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| 504 or 502 from CloudFront | The server is stopped, or was started without the script. Run `.\deploy\pricepulse-cost.ps1 start` |
| 502 from nginx | The app is not running. In a shell: `sudo journalctl -u pricepulse -n 50` |
| "This user has no permanent password yet" | Set one with the command above |
| Sent back to the login page | The token ended after 12 hours. Sign in again |
| "The database could not run this query" | The reason is in the app log. `permission denied` there means that a Redshift grant is missing, often for a new table |
| "The database took too long to answer" | The query passed its time limit and was cancelled. Redshift may still be waking up: try again. If the log says "Could not cancel", the role lacks `redshift-data:CancelStatement` |
| "Can't reach AWS" | Look in the app log. The message suggests `aws login`, but on the server the cause is the role's permissions or Redshift |
| Chat gives only simple answers | No LLM keys in Parameter Store, or the app has not restarted since they were added |
| Chat says it cannot query the data | `CHAT_ROLE_ARN` is empty, or the role cannot be used; the app log has the reason. For one new table only, its grant to the chat's login is missing |
| Silver to Gold fails to connect or times out | The VPC endpoints are deleted. Run `.\deploy\pricepulse-cost.ps1 glue-on`, then run the job again |
| A new bill does not show after 2 minutes | Refresh the page. If it is still missing, look in the log of the Lambda `pricepulse-pos-loader` and in the queue `pricepulse-pos-load-dlq` |

## Known limits

- CloudFront reaches the server over plain HTTP. Browsers always use HTTPS, but a login token is not encrypted on that last step. Fixing it needs a domain and a certificate on the server.
- Every user can do everything in the app, including creating bills and undoing a price sync.
- A signed-out or removed user's token keeps working until it expires, up to 12 hours.
- The server is a single machine with no backup copy. It holds no data, so it can be rebuilt.
