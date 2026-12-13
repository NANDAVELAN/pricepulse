# PricePulse

A retail pricing and sales analytics project on AWS. Store data moves through a Bronze → Silver → Gold data lake into Redshift, and a web console lets store staff see sales, check stock, bill customers and ask questions in plain English.

**Stack:** AWS Glue (PySpark), S3, Redshift Serverless, SNS, SQS, Lambda, Step Functions, FastAPI, React and Vite.

## What it does

- **Store Console:** overview, inventory, sales and billing screens for each store.
- **POS billing:** calculates discount, 5% GST and round-off, then publishes each completed bill as an event.
- **Batch pipeline:** cleans 12 source datasets (about 700,000 rows) and loads a Redshift warehouse.
- **Streaming pipeline:** carries POS bills from the till to Redshift in small batches.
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
        API[FastAPI backend] -->|bill event| SNS[SNS topic]
        SNS --> SQS[SQS queue + dead-letter queue]
        SQS --> L[Lambda writer]
        L --> BS[(S3 Bronze: JSON bills)]
        BS -->|Glue: POS stream to Redshift| R
    end
    UI[React console] <--> API
    R -->|Redshift Data API| API
```

Step Functions runs the Glue jobs. The POS loader also writes Silver and Gold copies of each bill to S3.

### Original vision

![Original PricePulse AWS architecture blueprint](pipeline1.png)

This blueprint is the project's starting point, not a picture of what is deployed. For example, it shows Kinesis and Flink where this version uses SNS, SQS and Lambda. QuickSight, SageMaker, Bedrock and API Gateway are not built.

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
2. In `store-console/backend/.env`, set `DATA_MODE=aws` and `SNS_TOPIC_ARN`. For chat, also set `HF_TOKEN` or `OPENROUTER_API_KEY`.
3. Run `.\start.ps1`. It opens `aws login` if your session has expired.

In AWS mode, pressing **Bill** publishes a real message to SNS.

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
| `store-console/backend/` | FastAPI app, with mock and AWS modes |
| `store-console/frontend/` | React console |
| `raw_bronze_schema_profile.md` | Profile of the 12 source datasets |
| `redshift_schema.md` | Warehouse tables, keys and DDL |
| `context.md` | Design decisions, gotchas and open work |
| `PricePulse_Store_Console.html` | Original single-file design prototype |

The source CSVs are not in the repo.

## Known limits

- POS bills load into their own Redshift tables. The console's sales and stock figures do not include them yet, so an item can be oversold.
- The console has no login. Run it on your own machine only.

## Credits

PricePulse began as a fork of [joeljohnjobinse/pricepulse](https://github.com/joeljohnjobinse/pricepulse). The original idea and the blueprint image above come from that project. The pipelines and Store Console here were built separately.
