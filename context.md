# PricePulse context

Background for anyone, human or AI assistant, picking up this project. The [README](README.md) covers setup. AWS facts were checked on 2026-12-14; the POS bill and price sync flows were updated on 2026-12-15.

## Current state

| Part | Status |
|---|---|
| Batch pipeline (Bronze → Silver → Gold → Redshift) | Working, run by hand |
| Streaming path (Firehose → S3 → SQS → Lambda → Redshift and Gold S3) | Working, loads by itself; tested live on 2026-12-15: a real bill was in Redshift after 72 seconds, and the same bill sent twice counted once |
| Console checkout in AWS mode | Working; sends each bill to Firehose |
| Price sync (Sync prices button → SQS → Lambda) | Working; a normal sync, a duplicate message and a final failure were tested live |
| Undo of a price sync | Working; tested live on 2026-12-15: a sync changed 44 of 50 prices, Undo restored all of them, and a second Undo was refused |
| Price model (`ml/`) | Used by every price sync; retrained by hand |
| Hosted console (EC2, CloudFront, Cognito) | Deployed on 2026-12-15, and redeployed that day with POS bills in the overview, sales and stock; see [docs/deployment.md](docs/deployment.md). **Sync prices** is off there |
| Infrastructure as code | Terraform covers only the two price sync queues and the GitHub deploy role ([infra/](infra/README.md)); everything else was created in the AWS Console or with the AWS CLI |

## Architecture

The batch pipeline is in the [README diagram](README.md#architecture). The two flows that start in the console are:

```text
POS bills

  Bill button -> FastAPI app
    -> Firehose  pricepulse-pos-bills-stream
    -> S3        nandy-pricepulse-bronze/pricepulse/streaming/pos_bills/ingest_date=YYYY-MM-DD/
    -> SQS       pricepulse-pos-load-q   (S3 sends one message per new file)
    |              after 3 failed tries -> pricepulse-pos-load-dlq
    |                                        -> CloudWatch alarm -> SNS pricepulse-pipeline-alerts
    -> Lambda    pricepulse-pos-loader
         -> Redshift  gold_fact_pos_bills, gold_fact_pos_bill_lines
         -> Gold S3   the same two tables, one Parquet file per day, written by Redshift UNLOAD

Competitor price sync

  Sync prices button -> FastAPI app, which crawls spencers.in from the local PC
    -> SQS       pricepulse-price-sync-q
    |              after 3 failed tries -> pricepulse-price-sync-dlq
    |                                        -> CloudWatch alarm -> SNS pricepulse-pipeline-alerts
    -> Lambda    pricepulse-price-sync
         -> Redshift  gold_fact_competitor, gold_fact_price_changes
         -> S3        status files under pricepulse/price_sync/, which the app polls
         -> SNS       pricepulse-price-sync-events -> email
```

### AWS resources

| Name | Type | Purpose |
|---|---|---|
| `nandy-pricepulse-bronze`, `-silver`, `-gold` | S3 buckets | Data lake. Bronze also holds the price sync status files |
| `pricepulse-pos-bills-stream` | Firehose stream (Direct PUT) | Writes bills to Bronze as JSON Lines, under `ingest_date=` (UTC) |
| `pricepulse-pos-load-q` | SQS queue (Standard) | One message per new bill file, from the S3 event notification on Bronze. Visibility timeout 360 s, retention 4 days, 3 tries |
| `pricepulse-pos-load-dlq` | SQS dead-letter queue | Keeps messages that failed 3 times, for 14 days |
| `pricepulse-pos-loader` | Lambda | Loads bills into Redshift and Gold S3, one row per `event_id`. SQS trigger: batch size 10, at most 2 at once |
| `pricepulse-pos-loader-role` | IAM role | Permissions of that Lambda; see [Gotchas](#gotchas) |
| `pricepulse-pos-load-dlq-not-empty` | CloudWatch alarm | Fires when a bill file reaches the dead-letter queue |
| `pricepulse-price-sync-q` | SQS queue (Standard) | Holds one message per sync. Visibility timeout 360 s, retention 1 hour, 3 tries |
| `pricepulse-price-sync-dlq` | SQS dead-letter queue | Keeps messages that failed 3 times, for 14 days |
| `pricepulse-price-sync` | Lambda | Sets the new prices. SQS trigger: batch size 1, at most 2 at once |
| `pricepulse-price-sync-role` | IAM role | Permissions of that Lambda; see [Gotchas](#gotchas) |
| `pricepulse-price-sync-events` | SNS topic | Emails the result of each sync: prices synced or sync failed |
| `pricepulse-price-sync-dlq-not-empty` | CloudWatch alarm | Fires when a message reaches the dead-letter queue |
| `pricepulse-pipeline-alerts` | SNS topic | Emails the owner about failures |

The hosted console has its own resources, listed in [docs/deployment.md](docs/deployment.md#resources).

Not listed: Redshift Serverless, which Glue reaches through a JDBC connection, and the batch pipeline's two Glue jobs and its state machine. Account IDs and full ARNs are kept in the owner's local notes.

## How the batch jobs protect the data

Both jobs build and check every table first, and write only if all checks pass. **They assume that every source file is a full extract**, not just the new rows: a row that is missing from a file counts as deleted.

| Job | Check | If it fails |
|---|---|---|
| Bronze to Silver | Wrong number of columns, bad number, date or true/false value, negative amount, missing ID, missing amount, fact date outside 2024 to 2027, margin below -999.99% | The row goes to `_rejects/<table>/` in Silver with its reasons |
| Bronze to Silver | Rejected rows: none for products, stores, suppliers and promotions; at most 1% for other tables | The job stops |
| Both | A table with no rows | The job stops |
| Silver to Gold | Each key is present and unique; row counts and the main totals equal Silver | The job stops |
| Silver to Gold | Unknown IDs: no product with an unknown supplier; at most 1% per key in a fact table | The job stops. Below the limit the row loads with an empty key |
| Silver to Gold | At most 10% of a table would be deleted (for products and stores: become inactive) | The job stops. Redshift checks the same limit again, in the transaction that loads the table |

Guest checkouts (`customer_sk = -1`) and returns with no product still load. Each run logs the rows read, written, rejected and deduplicated.

These job arguments change a limit for one run:

| Argument | Job | Default |
|---|---|---|
| `--max_reject_pct`, `--max_reject_pct_reference` | Bronze to Silver | 1, 0 |
| `--max_unknown_pct`, `--max_unknown_pct_reference` | Silver to Gold | 1, 0 |
| `--allow_large_delete true` | Both | false |

**If a job dies while it writes**, the table it was writing can be empty or incomplete, and the tables after it are still from the run before. S3 cannot swap a whole folder at once. Run the same job again: it rebuilds everything. Do not start Silver to Gold after a failed Bronze to Silver run. Each Redshift table changes in one transaction, so it is either old or new, never half.

## How checkout works in AWS mode

`AwsStoreService.create_bill` in `store-console/backend/services/aws_service.py`:

1. Returns 503 if `FIREHOSE_STREAM_NAME` is empty.
2. Reads current stock, prices, costs and tax rates of active products from Redshift, skipping the cache.
3. Builds the bill with `billing.py`, which mock mode also uses. Returns 400 for an unknown product or too little stock.
4. Sends a `POS_BILL_COMPLETED` event to Firehose (`PosBillCompletedEvent` in `models.py`). Returns 502 if that fails, and the cart is kept.

The loader Lambda reads these field names directly, so a change to the event model needs a matching change in `lambda_functions/pricepulse-pos-loader/lambda_function.py`.

## How a bill is loaded

1. Firehose writes a file to Bronze at most 60 seconds after the bill. S3 sends a message for it to `pricepulse-pos-load-q`.
2. The Lambda reads the file and checks every value, because the SQL is built as text. A bad bill, or a store or product that is not in the warehouse, fails only that file's message.
3. In one Redshift transaction it locks `gold_fact_pos_bills`, deletes any earlier copy of the same `event_id`, inserts the bill and its lines, and runs `UNLOAD` to rewrite the touched days in Gold S3.
4. It adds new days to the Glue catalog, so Athena can read them.
5. The console reloads its screens 90 seconds after a bill.

If a load fails, Redshift undoes its table changes, but S3 files already deleted or written stay that way until a retry rewrites the day. To load a Bronze file again, copy it onto itself or invoke the Lambda with its key; repeats are safe.

## How a price sync works

1. `price_sync.py` saves a RUNNING status file to S3 and answers the browser, which then polls it every 5 seconds.
2. `price_crawler.py` reads the 50 product pages from spencers.in, one every 4 seconds. `product_links.csv` maps our products to theirs.
3. The app puts the prices in one message on `pricepulse-price-sync-q`. The button returns 503 before the crawl if `PRICE_SYNC_QUEUE_URL` is empty.
4. SQS starts the `pricepulse-price-sync` Lambda with that message. It picks the price with the most profit, at most 5% above the competitor, and never moves a price more than 5% from the start of the day (IST) or below cost plus 5%.
5. The Lambda adds rows to `gold_fact_competitor` (`WEB-<sync_id>-…`) and `gold_fact_price_changes` (`SYNC-<sync_id>-…`).
6. It marks the status DONE in `latest/<store>.json` and `runs/<sync_id>.json`, then sends the email.

The current price in a store is its latest `SYNC-` or `UNDO-` price change, else the product's `list_price`. Inventory and billing both use it. A product whose price cannot be read keeps its price.

### When something goes wrong

| Case | What happens |
|---|---|
| Temporary error, such as Redshift being unreachable | SQS tries again. The status becomes FAILED only on try 3; the message then moves to the dead-letter queue and the alarm fires |
| No usable prices in the message | FAILED at once, because a retry cannot fix it |
| The same message arrives twice | Skipped if that sync has already finished |
| A newer sync has started for the store | The older message is skipped |
| The Lambda stops after writing to Redshift but before saving DONE | The retry finds the earlier write by its statement name, `price-sync-<sync_id>`, and reuses the saved items. Nothing is written twice and Undo still works |
| The email cannot be sent | Logged only; the sync still succeeds |
| The sync never finishes | The app shows it as failed after 25 minutes (`STUCK_AFTER`): 9 for the crawl, up to 13 for three tries, plus a margin |

### The price model

`ml/train_price_model.py` learns from Redshift how much each product's weekly units fall when its price rises. It writes `price_model.json` next to the Lambda; merge it to `main` to use it.

- It trains on 42 weeks and is checked on the latest 10. Forecast error there: 47.8%, against 52.8% for a simple average.
- It learns only from `COMPLETED` orders, like the sales screens. About 40% of the simulated orders are cancelled or refunded.
- Estimated profit in those 10 weeks, compared with matching the competitor: +6% with the 5% cap, +11% without it. The cap exists because, alone, the model ignores the competitor and prices near the highest level it has seen.
- With the cap, that profit is about the same as never changing the list price. The data is simulated, so treat these as a check of the method, not a forecast.
- Weeks without a sale have no recorded price. The training corrects for this; without it, customers look less price-sensitive than they are.
- There is no MRP in the data, so the Lambda cannot check that a price stays below it.

## Decisions and why

- **GitHub deploys the price sync Lambda** when its folder changes on `main` and the backend tests pass. It signs in with a short-lived token, so no AWS keys are stored, and its role can change only that Lambda. To roll back, revert the commit. The POS loader, the Glue jobs and the hosted console are still deployed by hand.
- **The crawl runs in the app, not in Lambda.** spencers.in answers 403 to requests from AWS. Any 403 or 429 stops the sync and changes nothing.
- **The hosted console never crawls.** `PRICE_SYNC_QUEUE_URL` is empty on the server, so the button stops before the crawl.
- **Cognito users get no AWS access.** They can only call the app, and the server's role reads Redshift. A stolen login cannot reach the data directly.
- **The login check covers the whole app, not single routes** (`dependencies` in `main.py`), so a new route is protected by default. Only `/api/health` is open.
- **A queue sits between the app and the Lambda.** The message is kept until the Lambda finishes, so a short failure is retried without crawling again.
- **Dates in fact tables are Indian dates, and times are UTC.** Older price sync rows still have the UTC date, which is one day early for changes made between 00:00 and 05:30.
- **The chat cannot read customer names,** because the question and the query results go to an LLM provider outside the project. Its SQL is checked as text first, and then runs with its own Redshift login, which has no write grants and no grant on `customer_name`.
- **Undo adds reverse rows** instead of deleting, so the price history stays complete.
- **The product names are real; the costs, stock, customers and sales are simulated.**
- **One bill calculation.** Both modes share `billing.py` so totals cannot drift apart.
- **One `event_id` per cart.** The browser makes the ID and reuses it when a failed bill is retried. The loader uses it as its merge key, so a retry or a repeated delivery does not create a second bill. It must be a UUID.
- **Server clock only.** Bill times never come from the browser.
- **GST per line.** Each line is taxed at the product's `tax_rate`, after its share of the discount. `computeBillPreview` in `billing.js` repeats the same steps for the screen, so change both together.
- **Unknown returned products stay empty.** The source names only the order, so `gold_fact_returns.product_sk` is filled only for single-product orders.
- **Batch jobs replace whole tables in S3** (`static` overwrite). In Redshift they replace their own rows and delete the ones that are gone from the source, but never the rows of the price sync (`SYNC-`, `UNDO-` and `WEB-` IDs), which are only in Redshift. The POS loader replaces only the days it touched.
- **Products and stores are never deleted.** If one is gone from the source, it becomes inactive, so old sales keep its name and the console stops selling it.
- **An unknown ID is not a guest.** `customer_sk = -1` is always a guest checkout and `promotion_sk = 0` always means no promotion. An empty key means that the ID was not found.
- **POS bills have no Silver copy.** Every value is checked in the Lambda, and Bronze keeps the original files.
- **Invoice suffix**, such as `INV-S001-000124-9F3A1C`. The number comes from counting `gold_fact_orders`, which POS bills never enter, so it does not advance. The suffix keeps each invoice unique.
- **Separate POS tables.** Bills go to `gold_fact_pos_bills` and `gold_fact_pos_bill_lines`, not the batch fact tables, because a batch run would delete them there. `AwsStoreService` adds both together for sales, and subtracts bills made after the latest stock count from the stock.

## Gotchas

- **Two things are called `.env`:** the Python virtual environment at the project root, and the settings file in `store-console/backend/`.
- **A Glue job needs the Redshift connection attached** under Job details → Connections. Naming it in the script is not enough; without it the job fails with "The connection attempt failed".
- **Each bill sent to Firehose must end with a newline.** Firehose joins bills into one file, and the loader reads one bill per line.
- **Empty Cognito settings turn the login off.** That is meant for local use; a hosted app must have both `COGNITO_USER_POOL_ID` and `COGNITO_CLIENT_ID`.
- **Start the hosted server with `deploy/pricepulse-cost.ps1 start`.** Its address changes on every start, and CloudFront must be told the new one.
- **Silver to Gold needs two VPC endpoints** (`glue` and `sts`), which cost about $14.60 a month. Run `deploy/pricepulse-cost.ps1 glue-on` before that job and `glue-off` after. The POS loader does not need them.
- **A new `gold` table needs a Redshift grant** for the hosted app's role; see [docs/deployment.md](docs/deployment.md#permissions-of-the-servers-role).
- **Setting a bucket notification replaces the whole configuration.** Read the current one on `nandy-pricepulse-bronze` first, or the POS loader stops getting files.
- **The POS loader's role** needs `s3:GetObject` on the bill files, the Redshift Data API on the workgroup, its queue, and `glue:GetTable` and `glue:BatchCreatePartition` on the two Gold tables. Its Redshift user, `IAMR:pricepulse-pos-loader-role`, needs SELECT on the store and product tables and SELECT, INSERT, DELETE on the two POS tables. The Gold files are written by Redshift's own role, named in `REDSHIFT_ROLE_ARN`.
- **`UNLOAD` needs `PARALLEL OFF`.** Without it, Redshift writes one tiny file per row.
- **The price sync Lambda needs `SYNC_TOPIC_ARN`** to send emails. If it is empty, syncs work but no email is sent.
- **`MAX_TRIES` in the Lambda must match Maximum receives on the queue** (both 3). Otherwise a sync is marked FAILED while SQS is still retrying, or only by the app's 25-minute limit.
- **Do not resend a message from the dead-letter queue.** Its sync is normally already marked FAILED, so the Lambda skips it. Press **Sync prices** again instead.
- **The Lambda's role needs more than queue access.** Its inline policy `pricepulse-price-sync-sqs-sns` allows: receive, delete and read attributes on the queue; `sns:Publish` on the topic; `s3:GetObject` on `price_sync/latest/*`; `s3:ListBucket` on the bucket; and `redshift-data:ListStatements`. Without `s3:ListBucket`, S3 reports a missing status file as AccessDenied instead of not found, and the sync fails.
- **Some source files have a space before `.csv`,** such as `order_lines .csv`. The job stops if it finds two files for one table.

## Rules for changes

- Never commit `store-console/backend/.env` or AWS account details. `PROJECT_STATE.md` is a local-only file for those.
- Add new settings to `config.py` and `.env.example`.
- Run the backend tests and the frontend build before pushing.
