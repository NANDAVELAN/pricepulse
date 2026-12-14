# PricePulse context

Background for anyone, human or AI assistant, picking up this project. The [README](README.md) covers setup. AWS facts were checked on 2026-12-14.

## Current state

| Part | Status |
|---|---|
| Batch pipeline (Bronze → Silver → Gold → Redshift) | Working, run by hand |
| Streaming path (SNS → SQS → Lambda → S3 → Glue → Redshift) | Built; the loader has succeeded with test bills |
| Console checkout in AWS mode | Code done and tested against fake AWS clients; not yet tried against the real topic |
| Price sync (Sync prices button, Undo) | Working; tested on one store |
| Price model (`ml/`) | Used by every price sync; retrained by hand |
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
| Price setter | Lambda that applies the price rules after a sync; code in `lambda_functions/` |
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

## How a price sync works

1. `price_sync.py` saves a RUNNING status file to S3 and answers the browser, which then polls it every 5 seconds.
2. `price_crawler.py` reads the 50 product pages from spencers.in, one every 4 seconds. `product_links.csv` maps our products to theirs.
3. The app sends the prices to the `pricepulse-price-sync` Lambda. It picks the price with the most profit, at most 5% above the competitor, and never moves a price more than 5% from the start of the day (IST) or below cost plus 5%.
4. The Lambda adds rows to `gold_fact_competitor` (`WEB-…`) and `gold_fact_price_changes` (`SYNC-…`), then marks the status DONE.

The current price in a store is its latest `SYNC-` or `UNDO-` price change, else the product's `list_price`. Inventory and billing both use it. A product whose price cannot be read keeps its price.

### The price model

`ml/train_price_model.py` learns from Redshift how much each product's weekly units fall when its price rises. It writes `price_model.json` next to the Lambda; redeploy the Lambda to use it.

- It trains on 42 weeks and is checked on the latest 10. Forecast error there: 45.5%, against 51.7% for a simple average.
- Estimated profit in those 10 weeks, compared with matching the competitor: +6% with the 5% cap, +12% without it. The cap exists because, alone, the model ignores the competitor and prices near the highest level it has seen.
- With the cap, that profit is about the same as never changing the list price. The data is simulated, so treat these as a check of the method, not a forecast.
- Weeks without a sale have no recorded price. The training corrects for this; without it, customers look less price-sensitive than they are.
- There is no MRP in the data, so the Lambda cannot check that a price stays below it.

## Decisions and why

- **The crawl runs in the app, not in Lambda.** spencers.in answers 403 to requests from AWS. Any 403 or 429 stops the sync and changes nothing.
- **Undo adds reverse rows** instead of deleting, so the price history stays complete.
- **The product names are real; the costs, stock, customers and sales are simulated.**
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
