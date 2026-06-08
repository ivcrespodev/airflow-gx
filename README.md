# Trip Duration Model Pipeline

Data pipelines for training, evaluating, and conditionally deploying linear regression models to predict ride trip duration. Built with Apache Airflow and Great Expectations.

## Overview

This project implements three Airflow DAGs (one per vendor) that automate an ML workflow:

1. **Data Quality** — validates that the `passenger_count` column is between 1 and 6 using Great Expectations (`GXValidateDataFrameOperator`)
2. **Train & Evaluate** — trains a linear regression model (`scipy.stats.linregress`) to predict trip duration from distance, then computes RMSE on test data
3. **Conditional Deployment** — uses `BranchPythonOperator` to deploy the model if RMSE < 500, or send a notification otherwise

The three vendors (Alitran, Easy Destiny, ToMyPlaceAI) each have their own dataset, and their DAGs are generated dynamically from a single Jinja2 template.

## Project Structure

```
├── .gitignore
├── .env.example
├── Dockerfile
├── README.md
├── docker-compose.yaml
├── requirements.txt
├── data/
│   └── work_zone/data_science_project/datasets/
│       ├── alitran/           (train.parquet, test.parquet)
│       ├── easy_destiny/      (train.parquet, test.parquet)
│       └── to_my_place_ai/    (train.parquet, test.parquet)
└── src/
    ├── dags/
    │   └── .gitkeep           (generated DAGs go here)
    └── templates/
        ├── dag_configs/
        │   ├── config_alitran.json
        │   ├── config_easy_destiny.json
        │   └── config_to_my_place_ai.json
        ├── generate_dags.py
        └── template.py
```

> **Note:** The `src/dags/` directory is populated by running `generate_dags.py`. Generated files are not tracked in Git.

## Prerequisites

- **Apache Airflow** (tested with Google Cloud Composer or local dockerized deployment)
- **AWS S3 buckets** — a *Raw Data Bucket* for datasets and a *DAGs Bucket* for DAG files
- **Python packages** (installed in the Airflow environment):
  - `apache-airflow`
  - `great-expectations`
  - `great-expectations-provider`
  - `numpy`, `pandas`, `scipy`
  - `pendulum`
  - `jinja2`
  - `pyarrow` (for parquet files)
  - `boto3` (AWS SDK)
  - `s3fs` (required for `pd.read_parquet()` with S3 URIs)

## AWS IAM Permissions

The Airflow environment needs the following IAM permissions to access S3:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::<RAW-DATA-BUCKET>",
        "arn:aws:s3:::<RAW-DATA-BUCKET>/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::<DAGS-BUCKET>",
        "arn:aws:s3:::<DAGS-BUCKET>/*"
      ]
    }
  ]
}
```

Replace `<RAW-DATA-BUCKET>` and `<DAGS-BUCKET>` with your actual bucket names. If using Google Cloud Composer, these permissions should be attached to the service account via Workload Identity.

## Local Development (Docker)

### Prerequisites

- Docker and Docker Compose installed
- AWS credentials with access to your S3 bucket

### Step 1: Configure Environment Variables

Copy the example environment file and fill in your AWS credentials:

```bash
cp .env.example .env
```

Edit `.env` with your actual values:

| Variable | Description |
|----------|-------------|
| `AWS_ACCESS_KEY_ID` | AWS access key |
| `AWS_SECRET_ACCESS_KEY` | AWS secret key |
| `AWS_DEFAULT_REGION` | AWS region (defaults to `us-east-1`) |
| `AWS_BUCKET_NAME` | Name of your S3 Raw Data Bucket |

### Step 2: Upload Datasets to S3

The DAGs read parquet files from S3 at runtime. Upload the local datasets before starting Airflow:

```bash
cd data
aws s3 sync work_zone s3://<RAW-DATA-BUCKET>/work_zone/
cd ..
```

Replace `<RAW-DATA-BUCKET>` with the value you set in `AWS_BUCKET_NAME`.

### Step 3: Start Airflow

```bash
docker compose up --build
```

This will:
1. Build a custom Airflow image with all dependencies
2. Start PostgreSQL as the metadata database
3. **Generate the DAGs from the Jinja2 template** (hydration step)
4. Initialize the Airflow database, create an admin user, and set the `bucket_name` Variable
5. Start the Airflow webserver (http://localhost:8080) and scheduler

### Step 4: Enable the DAGs

In the Airflow UI, enable the three DAGs. They are scheduled to run daily (`@daily`).

Credentials: `admin` / `admin`

To stop and clean up:

```bash
docker compose down -v
```

> **Important:** The `airflow-init` service runs `generate_dags.py` before starting Airflow. This ensures the DAGs exist in `src/dags/` before the scheduler reads them. Do not start Airflow without running this step first.

## Manual Setup (Cloud Composer / Existing Airflow)

### 1. Generate DAGs (Required Before Starting Airflow)

The DAGs in `src/dags/` are **generated files** — they do not exist in the repository. You must generate them before Airflow can read them:

```bash
cd src/templates
python3 generate_dags.py
cd ../..
```

This produces three DAG files in `src/dags/`:
- `model_trip_duration_alitran.py`
- `model_trip_duration_easy_destiny.py`
- `model_trip_duration_to_my_place_ai.py`

### 2. Dataset Preparation

Upload the data to your S3 Raw Data Bucket:

```bash
cd data
aws s3 sync work_zone s3://<RAW-DATA-BUCKET>/work_zone/
cd ..
```

### 3. Airflow Configuration

Create the following Airflow Variables in the UI (Admin → Variables):

| Key | Value | Description |
|-----|-------|-------------|
| `bucket_name` | `<RAW-DATA-BUCKET>` | Name of your S3 Raw Data Bucket |
| `datasets_base` | `work_zone/data_science_project/datasets` | Base path inside the bucket where datasets are stored (optional, defaults to this value if not set) |

### 4. Upload DAGs to Airflow

Sync the generated DAGs to your DAGs Bucket:

```bash
aws s3 sync src/dags s3://<DAGS-BUCKET>/dags
```

### 5. Run

In the Airflow UI, enable the three DAGs. They are scheduled to run daily (`@daily`).

Expected outcomes:
- **model_trip_duration_alitran** — model fails the performance threshold → notification sent
- **model_trip_duration_easy_destiny** — model meets the threshold → deployed
- **model_trip_duration_to_my_place_ai** — data fails the Great Expectations quality check → downstream tasks skipped, `end` still runs

> **Note:** The `end` task uses `trigger_rule="all_done"`, so it always executes regardless of upstream failures or skips. This ensures the DAG completes cleanly in all scenarios.

## DAG Workflow

```
start → data_quality → train_and_evaluate → is_deployable → [deploy, notify] → end
```

| Task | Description |
|------|-------------|
| `start` | Empty task, marks the beginning |
| `data_quality` | Validates `passenger_count` is between 1 and 6 using Great Expectations |
| `train_and_evaluate` | Trains a linear regression model, returns RMSE |
| `is_deployable` | Branches based on RMSE (< 500 → deploy, else → notify) |
| `deploy` | Simulates model deployment |
| `notify` | Sends a notification about low performance |
| `end` | Empty task, always runs regardless of upstream result (`all_done`) |

## Adding a New Vendor

1. Add a dataset folder under `data/work_zone/data_science_project/datasets/<NEW_VENDOR>/` with `train.parquet` and `test.parquet`
2. Create `src/templates/dag_configs/config_<new_vendor>.json`:
   ```json
   {
     "dag_name": "model_trip_duration_<new_vendor>",
     "vendor_name": "<new_vendor>"
   }
   ```
3. Re-run the DAG generator:
   ```bash
   cd src/templates
   python3 generate_dags.py
   cd ../..
   ```
4. Upload the new dataset to S3:
   ```bash
   cd data
   aws s3 sync work_zone/<NEW_VENDOR> s3://<RAW-DATA-BUCKET>/work_zone/data_science_project/datasets/<NEW_VENDOR>/
   cd ..
   ```
5. Upload the new DAG to your DAGs Bucket (or restart Docker if running locally)
