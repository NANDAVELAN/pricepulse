# PricePulse context

Background for anyone, human or AI assistant, picking up this project. The [README](README.md) covers setup. AWS facts were checked on 2026-12-14.

## Current state

| Part | Status |
|---|---|
| Batch pipeline (Bronze → Silver → Gold → Redshift) | Working, run by hand |
| Streaming path (SNS → SQS → Lambda → S3 → Glue → Redshift) | Built; the loader has succeeded with test bills |
| Console checkout in AWS mode | Code done and tested against fake AWS clients; not yet tried against the real topic |
| 15-minute schedule for the POS loader | Exists but **disabled** |
| Infrastructure as code | None; everything was created in the AWS Console |

## AWS services used

| Purpose | Service |
|---|---|
| Data lake | Three S3 buckets: Bronze, Silver and Gold |
| Transformations | Three Glue jobs, matching the files in `glue_scripts/` |
| Warehouse | Redshift Serverless, reached from Glue through a JDBC connection |
| Bill events | SNS topic → SQS queue, with a dead-letter queue after 5 tries |
| Bill writer | Lambda that saves each bill to Bronze; code in `lambda_functions/` |
| Orchestration | Step Functions: one for batch, one for POS bills |
| Schedule | EventBridge Scheduler |
| Failure alerts | A separate SNS topic that emails the owner |

Exact resource names are kept in the owner's local notes.

## How checkout works in AWS mode

`AwsStoreService.create_bill` in `store-console/backend/services/aws_service.py`:

1. Returns 503 if `SNS_TOPIC_ARN` is empty.
2. Reads current stock, prices, costs and tax rates of active products from Redshift, skipping the cache.
3. Builds the bill with `billing.py`, which mock mode also uses. Returns 400 for an unknown product or too little stock.
4. Publishes a `POS_BILL_COMPLETED` event (`PosBillCompletedEvent` in `models.py`). Returns 502 if that fails, and the cart is kept.

The Glue loader reads these field names directly, so a change to the event model needs a matching change in `glue_scripts/pricepulse-pos-stream-to-redshift.py`.

## Decisions and why

- **One bill calculation.** Both modes share `billing.py` so totals cannot drift apart.
- **One `event_id` per cart.** The browser makes the ID and reuses it when a failed bill is retried. The loader uses it as its merge key, so a retry or a repeated delivery does not create a second bill. It must be a UUID, because the Lambda uses it as a file name.
- **Server clock only.** Bill times never come from the browser.
- **GST per line.** Each line is taxed at the product's `tax_rate`, after its share of the discount. `computeBillPreview` in `billing.js` repeats the same steps for the screen, so change both together.
- **Unknown returned products stay empty.** The source names only the order, so `gold_fact_returns.product_sk` is filled only for single-product orders.
- **Batch jobs replace whole tables** (`static` overwrite). The POS loader must stay `dynamic`, because it writes only the days it touched.
- **Invoice suffix**, such as `INV-S001-000124-9F3A1C`. The number comes from counting `gold_fact_orders`, which POS bills never enter, so it does not advance. The suffix keeps each invoice unique.
- **`low_stock_count` has two meanings.** On the SNS message it counts low or out-of-stock items in that bill, so alerts can filter on it. In the API response it is the store-wide count.
- **Separate POS tables.** Bills go to `gold_fact_pos_bills` and `gold_fact_pos_bill_lines`, not the batch fact tables.

## Gotchas

- **Two things are called `.env`:** the Python virtual environment at the project root, and the settings file in `store-console/backend/`.
- **A Glue job needs the Redshift connection attached** under Job details → Connections. Naming it in the script is not enough; without it the job fails with "The connection attempt failed".
- **SNS raw message delivery must stay on** for the queue, so it receives the plain bill JSON without an SNS wrapper.
- **The POS loader depends on its job bookmark** to read only new files.
- **Some source files have a space before `.csv`,** such as `order_lines .csv`. The job stops if it finds two files for one table.

## Open work

1. Make one real bill in AWS mode and follow it through to Redshift.
2. Enable the 15-minute schedule when the loader should run by itself.
3. Include POS bills in the console's sales and stock figures.
4. Add automated tests for the Glue scripts.

## Rules for changes

- Never commit `store-console/backend/.env` or AWS account details. `PROJECT_STATE.md` is a local-only file for those.
- Add new settings to `config.py` and `.env.example`.
- Run the backend tests and the frontend build before pushing.
