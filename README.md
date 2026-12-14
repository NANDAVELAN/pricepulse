# PricePulse

A retail pricing and sales analytics project on AWS. Store data moves through a Bronze → Silver → Gold data lake into Redshift, and a web console lets store staff see sales, check stock, bill customers and ask questions in plain English.

**Stack:** AWS Glue (PySpark), S3, Redshift Serverless, Firehose, SQS, SNS, Lambda, Step Functions, EC2, CloudFront, Cognito, FastAPI, React and Vite.

## What it does

- **Store Console:** overview, inventory, sales and billing screens for each store.
- **POS billing:** calculates discount, GST at each product's own rate and round-off, then publishes each completed bill as an event.
- **Batch pipeline:** cleans 12 source datasets (about 700,000 rows) and loads a Redshift warehouse.
- **Data:** 50 real grocery products with real names, brands and pack sizes. Their costs, stock, customers and sales history are simulated.
- **Streaming pipeline:** carries POS bills from the till to Redshift in small batches.
- **Price sync:** press **Sync prices** to read competitor prices from spencers.in and reprice the selected store with a small sales model. A queue retries a failed sync, and an email reports the result. Undo reverses the last sync.
- **Chat:** turns a question into read-only SQL through Hugging Face, with OpenRouter as the fallback.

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
        BS -->|Glue: POS stream to Redshift| R
    end
    subgraph Price sync
        WEB[spencers.in] -->|crawl on button press| API
        API -->|competitor prices| Q[SQS queue]
        Q --> PL[Lambda: model + price limits]
        Q -->|after 3 failed tries| DLQ[Dead-letter queue]
        PL --> R
        PL -->|result| SNS[SNS email]
    end
    UI[React console] <--> API
    R -->|Redshift Data API| API
```

Step Functions runs the Glue jobs. The POS loader also writes Silver and Gold copies of each bill to S3. [context.md](context.md#architecture) lists each AWS resource and explains both flows step by step. A [larger diagram](diagrams/pipeline2.png) shows the same flows with resource names; edit [its HTML source](diagrams/pipeline2.html) to change it.

### Original vision

![Original PricePulse AWS architecture blueprint](pipeline1.png)

This blueprint is the project's starting point, not a picture of what is deployed. For example, it shows Kinesis and Flink where this version uses Firehose and a Glue batch job. The price model runs inside a Lambda instead of SageMaker. QuickSight, Bedrock and API Gateway are not built.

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

1. Deploy the AWS resources in the architecture above. This repo has no infrastructure-as-code, so they must be created by hand.
2. In `store-console/backend/.env`, set `DATA_MODE=aws`, `FIREHOSE_STREAM_NAME` (for billing) and `PRICE_SYNC_QUEUE_URL` (for price sync). For chat, also set `HF_TOKEN` or `OPENROUTER_API_KEY`.
3. Run `.\start.ps1`. It opens `aws login` if your session has expired.

In AWS mode, pressing **Bill** sends a real bill to Firehose, and **Sync prices** changes real prices in Redshift. A sync takes about 4 minutes; keep the app running until it finishes.

## Deploy

The console can also run on AWS: an EC2 server behind CloudFront (HTTPS), with a Cognito login. After the one-time setup, deploy the current checkout with:

```powershell
.\deploy\redeploy.ps1
```

[docs/deployment.md](docs/deployment.md) covers the setup, permissions, costs, starting and stopping, passwords and troubleshooting. **Sync prices** works only in the local app.

## Tests

```powershell
cd store-console
..\.env\Scripts\python.exe -m pytest backend\tests
cd frontend
npm run build
```

The tests use fake AWS clients, so they never contact AWS. The Glue scripts have no automated tests.

## Project layout

| Path | Contents |
|---|---|
| `glue_scripts/` | The three Glue jobs: two batch, one for POS bills |
| `lambda_functions/` | One Lambda, which sets prices after a sync |
| `ml/` | Trains the price model from Redshift (`pip install -r ml/requirements.txt`, then `python ml/train_price_model.py`) |
| `deploy/` | Scripts that redeploy the hosted console and start its server |
| `docs/deployment.md` | How the hosted console works and how to run it |
| `store-console/backend/` | FastAPI app, with mock and AWS modes |
| `store-console/frontend/` | React console |
| `raw_bronze_schema_profile.md` | Profile of the 12 source datasets |
| `redshift_schema.md` | Warehouse tables, keys and DDL |
| `context.md` | Design decisions, gotchas and open work |
| `PricePulse_Store_Console.html` | Original single-file design prototype |

The source CSVs are not in the repo.

## Known limits

- POS bills load into their own Redshift tables. The console's sales and stock figures do not include them yet, so an item can be oversold.
- The local console has no login, so keep it on your own machine. The hosted one needs a Cognito login, and every user can do everything in it.

