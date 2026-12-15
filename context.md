# PricePulse context

Background for anyone, human or AI assistant, picking up this project. The [README](README.md) covers setup. AWS facts were checked on 2026-12-14; the POS bill and price sync flows were updated on 2026-12-15.

## Current state

| Part | Status |
|---|---|
| Batch pipeline (Bronze → Silver → Gold → Redshift) | Working, run by hand |
| Streaming path (Firehose → S3 → Glue → Redshift) | Working, loader run by hand; checked on 2026-12-14 with real bills, including one sent twice |
| Console checkout in AWS mode | Working; sends each bill to Firehose |
| Price sync (Sync prices button → SQS → Lambda) | Working; a normal sync, a duplicate message and a final failure were tested live |
| Undo of a price sync | Working; tested live on 2026-12-15: a sync changed 44 of 50 prices, Undo restored all of them, and a second Undo was refused |
| Price model (`ml/`) | Used by every price sync; retrained by hand |
| 15-minute schedule for the POS loader | Exists but **disabled** on purpose: each run costs money even with no new bills |
| Hosted console (EC2, CloudFront, Cognito) | Deployed on 2026-12-15; see [docs/deployment.md](docs/deployment.md). **Sync prices** is off there |
| Infrastructure as code | None; everything was created in the AWS Console or with the AWS CLI |

## Architecture

The batch pipeline is in the [README diagram](README.md#architecture). The two flows that start in the console are:

```text
POS bills

  Bill button -> FastAPI app
    -> Firehose  pricepulse-pos-bills-stream
    -> S3        nandy-pricepulse-bronze/pricepulse/streaming/pos_bills/ingest_date=YYYY-MM-DD/
    -> Glue job  pricepulse-pos-stream-to-redshift   (run by Step Functions)
    -> Redshift  gold_fact_pos_bills, gold_fact_pos_bill_lines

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
| `pricepulse-pos-stream-to-redshift` | Glue job | Loads new bill files into Redshift, one row per `event_id` |
| `pricepulse-pos-microbatch` | Step Functions state machine | Runs the POS Glue job |
| `pricepulse-pos-every-15-min` | EventBridge schedule | Would start the state machine every 15 minutes; **disabled** |
| `pricepulse-price-sync-q` | SQS queue (Standard) | Holds one message per sync. Visibility timeout 360 s, retention 1 hour, 3 tries |
| `pricepulse-price-sync-dlq` | SQS dead-letter queue | Keeps messages that failed 3 times, for 14 days |
| `pricepulse-price-sync` | Lambda | Sets the new prices. SQS trigger: batch size 1, at most 2 at once |
| `pricepulse-price-sync-role` | IAM role | Permissions of that Lambda; see [Gotchas](#gotchas) |
| `pricepulse-price-sync-events` | SNS topic | Emails the result of each sync: prices synced or sync failed |
| `pricepulse-price-sync-dlq-not-empty` | CloudWatch alarm | Fires when a message reaches the dead-letter queue |
| `pricepulse-pipeline-alerts` | SNS topic | Emails the owner about failures |

The hosted console has its own resources, listed in [docs/deployment.md](docs/deployment.md#resources).

Not listed: Redshift Serverless, which Glue reaches through a JDBC connection, and the batch pipeline's two Glue jobs and its state machine. Account IDs and full ARNs are kept in the owner's local notes.

## How checkout works in AWS mode

`AwsStoreService.create_bill` in `store-console/backend/services/aws_service.py`:

1. Returns 503 if `FIREHOSE_STREAM_NAME` is empty.
2. Reads current stock, prices, costs and tax rates of active products from Redshift, skipping the cache.
3. Builds the bill with `billing.py`, which mock mode also uses. Returns 400 for an unknown product or too little stock.
4. Sends a `POS_BILL_COMPLETED` event to Firehose (`PosBillCompletedEvent` in `models.py`). Returns 502 if that fails, and the cart is kept.

The Glue loader reads these field names directly, so a change to the event model needs a matching change in `glue_scripts/pricepulse-pos-stream-to-redshift.py`.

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

`ml/train_price_model.py` learns from Redshift how much each product's weekly units fall when its price rises. It writes `price_model.json` next to the Lambda; redeploy the Lambda to use it.

- It trains on 42 weeks and is checked on the latest 10. Forecast error there: 45.5%, against 51.7% for a simple average.
- Estimated profit in those 10 weeks, compared with matching the competitor: +6% with the 5% cap, +12% without it. The cap exists because, alone, the model ignores the competitor and prices near the highest level it has seen.
- With the cap, that profit is about the same as never changing the list price. The data is simulated, so treat these as a check of the method, not a forecast.
- Weeks without a sale have no recorded price. The training corrects for this; without it, customers look less price-sensitive than they are.
- There is no MRP in the data, so the Lambda cannot check that a price stays below it.

## Decisions and why

- **The crawl runs in the app, not in Lambda.** spencers.in answers 403 to requests from AWS. Any 403 or 429 stops the sync and changes nothing.
- **The hosted console never crawls.** `PRICE_SYNC_QUEUE_URL` is empty on the server, so the button stops before the crawl.
- **Cognito users get no AWS access.** They can only call the app, and the server's role reads Redshift. A stolen login cannot reach the data directly.
- **The login check covers the whole app, not single routes** (`dependencies` in `main.py`), so a new route is protected by default. Only `/api/health` is open.
- **A queue sits between the app and the Lambda.** The message is kept until the Lambda finishes, so a short failure is retried without crawling again.
- **Undo adds reverse rows** instead of deleting, so the price history stays complete.
- **The product names are real; the costs, stock, customers and sales are simulated.**
- **One bill calculation.** Both modes share `billing.py` so totals cannot drift apart.
- **One `event_id` per cart.** The browser makes the ID and reuses it when a failed bill is retried. The loader uses it as its merge key, so a retry or a repeated delivery does not create a second bill. It must be a UUID.
- **Server clock only.** Bill times never come from the browser.
- **GST per line.** Each line is taxed at the product's `tax_rate`, after its share of the discount. `computeBillPreview` in `billing.js` repeats the same steps for the screen, so change both together.
- **Unknown returned products stay empty.** The source names only the order, so `gold_fact_returns.product_sk` is filled only for single-product orders.
- **Batch jobs replace whole tables** (`static` overwrite). The POS loader must stay `dynamic`, because it writes only the days it touched.
- **Invoice suffix**, such as `INV-S001-000124-9F3A1C`. The number comes from counting `gold_fact_orders`, which POS bills never enter, so it does not advance. The suffix keeps each invoice unique.
- **Separate POS tables.** Bills go to `gold_fact_pos_bills` and `gold_fact_pos_bill_lines`, not the batch fact tables, because a batch run replaces those. `AwsStoreService` adds both together for sales, and subtracts bills made after the latest stock count from the stock.

## Gotchas

- **Two things are called `.env`:** the Python virtual environment at the project root, and the settings file in `store-console/backend/`.
- **A Glue job needs the Redshift connection attached** under Job details → Connections. Naming it in the script is not enough; without it the job fails with "The connection attempt failed".
- **Each bill sent to Firehose must end with a newline.** Firehose joins bills into one file, and the Glue loader reads one bill per line.
- **Empty Cognito settings turn the login off.** That is meant for local use; a hosted app must have both `COGNITO_USER_POOL_ID` and `COGNITO_CLIENT_ID`.
- **Start the hosted server with `deploy/pricepulse-cost.ps1 start`.** Its address changes on every start, and CloudFront must be told the new one.
- **Silver to Gold and the POS loader need two VPC endpoints** (`glue` and `sts`), which bill every hour. Run `deploy/pricepulse-cost.ps1 glue-on` before those jobs and `glue-off` after. The 15-minute schedule needs them all the time.
- **A new `gold` table needs a Redshift grant** for the hosted app's role; see [docs/deployment.md](docs/deployment.md#permissions-of-the-servers-role).
- **The POS loader depends on its job bookmark** to read only new files.
- **The price sync Lambda needs `SYNC_TOPIC_ARN`** to send emails. If it is empty, syncs work but no email is sent.
- **`MAX_TRIES` in the Lambda must match Maximum receives on the queue** (both 3). Otherwise a sync is marked FAILED while SQS is still retrying, or only by the app's 25-minute limit.
- **Do not resend a message from the dead-letter queue.** Its sync is normally already marked FAILED, so the Lambda skips it. Press **Sync prices** again instead.
- **The Lambda's role needs more than queue access.** Its inline policy `pricepulse-price-sync-sqs-sns` allows: receive, delete and read attributes on the queue; `sns:Publish` on the topic; `s3:GetObject` on `price_sync/latest/*`; `s3:ListBucket` on the bucket; and `redshift-data:ListStatements`. Without `s3:ListBucket`, S3 reports a missing status file as AccessDenied instead of not found, and the sync fails.
- **Some source files have a space before `.csv`,** such as `order_lines .csv`. The job stops if it finds two files for one table.

## Open work

1. Enable the 15-minute schedule if the loader should run by itself.
2. Load POS bills as they arrive, so sales and stock are up to date without running the Glue job.
3. Add automated tests for the Glue scripts.

## Rules for changes

- Never commit `store-console/backend/.env` or AWS account details. `PROJECT_STATE.md` is a local-only file for those.
- Add new settings to `config.py` and `.env.example`.
- Run the backend tests and the frontend build before pushing.
