# PricePulse

A retail pricing and sales analytics project on AWS. Store data moves through a Bronze → Silver → Gold data lake on S3 into a Redshift warehouse, and a web console lets store staff see sales, check stock, bill customers and ask questions in plain English.

**Live demo:** https://d2f8h0r4qi6ge7.cloudfront.net (needs a login, with no public sign-up, and may be offline to save AWS credits). To try the console without an account, [run it locally](#run-it-locally) in mock mode.

**The problem:** a grocery store has to react to competitor prices without giving away its margin, and to do that it needs its sales, stock and price data in one place. PricePulse puts that data in a warehouse, then uses it to suggest a better price for each product, apply it within safe limits, and undo it if needed.

This is a learning project. The products and competitor prices are real; the costs, stock, customers and sales history are simulated.

**Stack:** AWS Glue (PySpark), S3, Redshift Serverless, Firehose, SQS, SNS, Lambda, Step Functions, EC2, CloudFront, Cognito, FastAPI, React and Vite.

## What it does

- **Store Console:** overview, inventory, sales and billing screens for each store.
- **POS billing:** calculates discount, GST at each product's own rate and round-off, then publishes each completed bill as an event.
- **Batch pipeline:** cleans 12 source datasets (about 700,000 rows) and loads a Redshift warehouse.
- **Data:** 50 real grocery products with real names, brands and pack sizes. Their costs, stock, customers and sales history are simulated.
- **Streaming pipeline:** carries POS bills from the till to Redshift and the Gold lake, 1 to 2 minutes after each sale.
- **Price sync:** press **Sync prices** to read competitor prices from spencers.in and reprice the selected store with a small sales model. A queue retries a failed sync, and an email reports the result. Undo reverses the last sync.
- **Chat:** turns a question into read-only SQL through Amazon Bedrock, with Hugging Face and OpenRouter as fallbacks.

## Architecture

This is what is built today:

```mermaid
flowchart LR
    subgraph Batch
        CSV[12 source CSVs] --> B[(S3 Bronze)]
        B -->|Glue: Bronze to Silver| S[(S3 Silver)]
        S -->|Glue: Silver to Gold| G[(S3 Gold)]
        G --> R[(Redshift Serverless)]
    end
    subgraph Streaming
        API[FastAPI backend] -->|bill event| FH[Amazon Data Firehose]
        FH --> BS[(S3 Bronze: JSON bills)]
        BS -->|new file event| PQ[SQS queue]
        PQ --> PB[Lambda: POS loader]
        PB --> R
        R -->|UNLOAD, per day| G
        PQ -->|after 3 failed tries| PDLQ[Dead-letter queue]
    end
    subgraph Price sync
        WEB[spencers.in] -->|crawl on button press| API
        API -->|competitor prices| Q[SQS queue]
        Q --> PL[Lambda: model + price limits]
        Q -->|after 3 failed tries| DLQ[Dead-letter queue]
        PL --> R
        PL -->|result| SNS[SNS email]
    end
    USER[Store staff] -->|HTTPS and Cognito login when hosted| UI
    UI[React console] <--> API
    API <-->|question to SQL| LLM[LLM: Bedrock, Hugging Face or OpenRouter]
    R -->|Redshift Data API| API
```

Step Functions runs the two batch Glue jobs. They reject bad rows with a reason, and stop before writing if too many are bad; see [context.md](context.md#how-the-batch-jobs-protect-the-data). POS bills have no Silver copy: the loader Lambda writes Redshift, and Redshift writes the Gold files. [context.md](context.md#architecture) lists each AWS resource and explains both flows step by step. The [POS route page](diagrams/kinesis_firehose_route.html) explains the bill flow in plain words. A [larger diagram](diagrams/pipeline2.png) shows the same flows with resource names; edit [its HTML source](diagrams/pipeline2.html) to change it.

### The parts, end to end

1. **Data lake.** Glue (PySpark) jobs clean 12 source files into Silver, then build Gold tables and load them into Redshift.
2. **Warehouse.** The `gold` schema is a galaxy schema: 6 dimension tables shared by 7 batch fact tables (orders, sales, payments, returns, inventory, competitor prices and price changes), plus 2 tables for POS bills. See [redshift_schema.md](redshift_schema.md).
3. **POS bills.** Pressing **Bill** sends an event to Firehose, which writes JSON Lines to S3. Each new file sends a message through SQS to a Lambda, which loads the bills into Redshift and rewrites that day in Gold S3. There is one row per `event_id`, so a repeated event does not create a second bill.
4. **Price sync.** The app collects competitor prices and sends them through SQS to a Lambda, which decides the new prices. See [below](#how-the-dynamic-pricing-works).
5. **Chat.** An LLM turns a question into SQL. The backend accepts only a single `SELECT` without system tables, limits the rows, and runs it on Redshift. If no LLM answers, the app replies with prepared answers from live data.
6. **Hosting.** The console runs on an EC2 server behind CloudFront, with a Cognito login. See [docs/deployment.md](docs/deployment.md).

### Original vision

![Original PricePulse AWS architecture blueprint](pipeline1.png)

This blueprint is the project's starting point, not a picture of what is deployed. For example, it shows Kinesis and Flink where this version uses Firehose, SQS and a Lambda. The price model runs inside a Lambda instead of SageMaker. QuickSight and API Gateway are not built. Bedrock only answers chat questions, and only when `BEDROCK_MODEL_ID` is set.

## How the dynamic pricing works

Pressing **Sync prices** reprices one store. A small model finds the most profitable price for each product, and fixed rules keep the result safe.

**1. Learn how customers react to price** ([ml/train_price_model.py](ml/train_price_model.py), run by hand)

The model is a pair of Poisson regressions, trained on weekly sales per product and store from Redshift. Only completed orders count, because cancelled and refunded ones are not real demand. One predicts how many bills contain the product, the other how many units each of those bills has. They use:

- the product's price compared with its list price
- its price compared with the competitor's
- how many orders the store had that week

The result is one number per product, its **price elasticity**: how many percent sales change when the price rises 1%. Across the 50 products it averages -3.6 and ranges from -1.9 to -4.5. Products with little evidence are pulled towards the average. The numbers are saved in `price_model.json`, which ships with the Lambda.

**2. Find the best price** ([lambda_function.py](lambda_functions/pricepulse-price-sync/lambda_function.py))

For elasticity `e` below -1, profit is highest at `cost × e / (e + 1)`. The result is kept between 86% and 108% of the list price, the range the model has seen.

**3. Apply the limits**

| Limit | Rule |
|---|---|
| Minimum margin | Never below cost plus 5% |
| Daily limit | Never more than 5% away from the price at the start of the day |
| Competitor cap | Never aim for more than 5% above the competitor |

If they conflict, the minimum margin wins, then the daily limit, then the competitor cap. A product with no competitor price keeps its current price. Each change is stored with its reason, and **Undo** reverses the whole sync.

**Example:** a product costs ₹70, sells at its list price of ₹100 and has an elasticity of -3.5. The best price is 70 × -3.5 / -2.5 = ₹98.

| Competitor price | New price | Why |
|---|---|---|
| ₹100 | ₹98.00 | Best profit price |
| ₹90 | ₹95.00 | The cap asks for ₹94.50, but the daily limit stops at ₹95 |

### How good is it?

It was checked on the latest 10 weeks, which it never trained on.

| Forecast | Error in weekly units |
|---|---|
| Simple average | 52.8% |
| Model without price | 50.1% |
| Model | **47.8%** |

Estimated profit in those weeks is 6% higher than simply matching the competitor, but **about the same as never changing the list price**. The sales are simulated, so this tests the method and does not forecast real profit.

### What it does not do

- It does not use stock levels, promotions or product expiry. The warehouse has stock and promotion data, but the model does not read it.
- It does not retrain itself. Retraining is a manual step; merging the new `price_model.json` to `main` deploys it.
- Nothing reprices on its own. A person has to press the button.
- It runs in a Lambda. SageMaker appears only in the original vision.

[context.md](context.md#how-a-price-sync-works) covers retries, failures and the reasons behind these choices.

## Run it locally

You need Python 3.11+ and Node.js 20+. Mock mode needs no AWS account or API keys.

**1. Set up (Windows PowerShell, from the project root)**

```powershell
python -m venv .env
.\.env\Scripts\python.exe -m pip install -r store-console\backend\requirements.txt
Copy-Item store-console\backend\.env.example store-console\backend\.env
```

The launchers expect the virtual environment to be a folder named `.env` in the project root. The settings file is a different `.env`, inside `store-console/backend`.

**2. Start**

```powershell
.\start.ps1 -Mode mock
```

In Git Bash on Windows, use `./start.sh --mode mock`.

**3. Open** http://127.0.0.1:5173. The API docs are at http://127.0.0.1:8000/docs.

### Use live AWS data

1. Deploy the AWS resources in the architecture above. Terraform in [infra/](infra/README.md) covers only the two price sync queues and the role for automatic deploys; create the rest by hand.
2. In `store-console/backend/.env`, set `DATA_MODE=aws`, `FIREHOSE_STREAM_NAME` (for billing) and `PRICE_SYNC_QUEUE_URL` (for price sync). For chat, also set `BEDROCK_MODEL_ID` (uses your AWS login), `HF_TOKEN` or `OPENROUTER_API_KEY`.
3. Run `.\start.ps1`. It opens `aws login` if your session has expired.

In AWS mode, pressing **Bill** sends a real bill to Firehose, and **Sync prices** changes real prices in Redshift. A sync takes about 4 minutes; keep the app running until it finishes.

## Deploy

The console can also run on AWS: an EC2 server behind CloudFront (HTTPS), with a Cognito login. After the one-time setup, deploy the current checkout with:

```powershell
.\deploy\redeploy.ps1
```

To save credits, stop the server when you are not using it. That saves about $10 a month:

```powershell
.\deploy\pricepulse-cost.ps1 status
.\deploy\pricepulse-cost.ps1 stop
.\deploy\pricepulse-cost.ps1 start
```

The Silver to Gold Glue job needs two VPC endpoints that cost about $14.60 a month. Create them only while you run it:

```powershell
.\deploy\pricepulse-cost.ps1 glue-on
.\deploy\pricepulse-cost.ps1 glue-off
```

[docs/deployment.md](docs/deployment.md) covers the setup, permissions, costs, starting and stopping, passwords and troubleshooting. **Sync prices** works only in the local app.

## Tests

```powershell
cd store-console
..\.env\Scripts\python.exe -m pytest backend\tests
cd frontend
npm run build
```

The two Glue jobs have their own tests, which run them on small CSVs with the Spark version of Glue 6.0. They need Docker, but no Java or PySpark on your computer. From the project root:

```powershell
docker build -t pricepulse-glue-tests glue_scripts/tests
docker run --rm -v "${PWD}:/repo:ro" pricepulse-glue-tests
```

All tests use fake AWS clients, so they never contact AWS. GitHub Actions runs them on every push.

## Project layout

| Path | Contents |
|---|---|
| `glue_scripts/` | The two batch Glue jobs and their tests |
| `lambda_functions/` | Two Lambdas: one sets prices after a sync, one loads POS bills |
| `ml/` | Trains the price model from Redshift (`pip install -r ml/requirements.txt`, then `python ml/train_price_model.py`) |
| `deploy/` | Scripts that redeploy the hosted console, and show, stop and start what costs money |
| `infra/` | Terraform for the two price sync queues and the GitHub deploy role |
| `.github/workflows/` | The tests that run on every push, and the automatic deploy of the price sync Lambda |
| `docs/deployment.md` | How the hosted console works and how to run it |
| `store-console/backend/` | FastAPI app, with mock and AWS modes |
| `store-console/frontend/` | React console |
| `raw_bronze_schema_profile.md` | Profile of the 12 source datasets |
| `redshift_schema.md` | Warehouse tables, keys and DDL |
| `context.md` | Design decisions and gotchas |
| `PricePulse_Store_Console.html` | Original single-file design prototype |

The source CSVs are not in the repo.

## Known limits

- A new bill reaches the sales and stock figures after 1 to 2 minutes. Until then the last items can be oversold.
- The local console has no login, so keep it on your own machine. The hosted one needs a Cognito login, and every user can do everything in it.

