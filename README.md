# Banking Fraud Detection Data Pipeline

A Databricks pipeline for card transactions that is **deliberately given bad data and proves it can handle it**.

It loads monthly files, cleans and masks them, sends bad rows to quarantine with a reason, and raises fraud alerts from versioned rules.

> **About the data:** the transactions are synthetic. They come from the Sparkov [Credit Card Transactions Fraud Detection Dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection) on Kaggle. The bad rows were added on purpose by this project. No real customers or cards are involved.

## Architecture

```mermaid
flowchart LR
    K[Kaggle CSV files] --> G[Bad-data generator]
    G -->|monthly files| L[(landing volume)]
    G -->|counts of bad rows| O[(ops: logs and test results)]
    L -->|Auto Loader| B[(bronze: raw rows)]
    B -->|validate, mask, MERGE| S[(silver: clean rows)]
    B -->|bad rows and reason| Q[(silver: quarantine)]
    Q -.->|repaired rows sent as a new file| L
    S --> A[(gold: fraud alerts)]
    R[(gold: versioned rules)] --> A
    S --> C[(gold: customers, merchants, daily summary)]
    A --> D[Dashboard]
    C --> D
    O --> D
```

**Tools:** Databricks Free Edition (serverless), PySpark, SQL, Delta Lake, Unity Catalog, Auto Loader, Structured Streaming, Lakeflow Jobs, GitHub Actions.

## Results

### Bad data

| Problem added | Rows added | Rows caught |
|---|---|---|
| Missing card number | 5,663 | 5,663 |
| Missing amount | 5,460 | 5,460 |
| Negative amount | 7,370 | 7,370 |
| Duplicate rows | 18,542 | 18,542 |

The counts match for every file. Also tested:

- **Late files:** 7,839 rows arrived in separate late files, and all were loaded.
- **New column:** the Bronze load stops once when an unknown column appears, and the job retry then loads the file.
- **Rerun:** sending all 1.87 million Bronze rows through Silver again added 0 rows.
- **Repair:** 516 quarantined rows were repaired and sent through the pipeline again. All 516 reached Silver.

### Fraud rules

Limits were chosen on January 2019 to June 2020, then tested on July to December 2020.

| Rules | Transactions flagged | Precision | Recall |
|---|---|---|---|
| Version 1: four starting guesses | 12,049 | 9.0% | 54.5% |
| Version 2: amount of 650 or more, 22:00 to 03:59 | 1,377 | 57.0% | 39.3% |

Version 2 raises far fewer false alarms but catches less fraud. The rules never read `is_fraud`. It is stored in a separate table and used only to choose and test limits.

### Speed

| Measure | Result |
|---|---|
| Load one new month | 52 seconds |
| Reload all 26 files | 72 seconds |
| File arrival to first alert (5 one-day files) | 56 to 65 seconds |

The alert time includes starting the job, which was launched as soon as each file landed. With the daily schedule, a file could wait up to a day before that. The incremental load saves only 20 seconds here because much of the time appears to be fixed start-up work.

### Dashboard

![Dashboard with headline numbers, monthly transactions, bad rows handled and rule quality](docs/dashboard.png)

*Joined from three screenshots of the same page.*

### Scheduled job

![Two successful runs of the daily job, with all five tasks green](docs/job.png)

## Limitations

- In this synthetic data, fraud happens mostly at night, and every card with fewer than 20 transactions is entirely fraud. The first pattern helps the version 2 rule, so its results would probably be weaker on real data. The second was not used as a rule.
- The pipeline runs in small batches. It is not real-time.
- The generator creates only the problems listed above. Real files can be wrong in other ways.
- Card numbers are hashed with a secret salt, and names, streets and full birth dates are removed. This is masking, not full anonymity.
- Bronze keeps the original rows, so with real data access to it would have to be restricted.

## Run it yourself

1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account and import the `notebooks` folder.
2. Run `01_setup`. Upload `fraudTrain.csv` and `fraudTest.csv` to `/Volumes/fraud_pipeline/landing/card_files/source`, then run `02_prepare_data`.
3. Create a secret scope named `fraud_pipeline` with a key named `card_salt` that holds a long random value.
4. Run `03_bad_data_generator` with the months to release, for example `2019_01,2019_02`.
5. Run `05_bronze`, `06_silver`, `11_streaming_alerts`, `07_gold` and `12_quality_gate`, or create the job from `jobs/fraud_pipeline_daily.json` after setting your notebook path.
6. To repeat the alert timing, give `13_measure_alert_time` the ID of a job that runs `05_bronze`, `06_silver` and `11_streaming_alerts` with `prefix` set to `stream_` and `folder` set to `stream_incoming`.
7. Import `dashboard/fraud_pipeline.lvdash.json` as a dashboard. Some of its charts need the results from `08`, `09` and `10`.

| Notebook | Purpose |
|---|---|
| `01_setup` | Catalog, schemas and volumes |
| `02_prepare_data`, `03_bad_data_generator` | Monthly batches, and bad rows with logged counts |
| `04_explore_data` | Checks on the original data |
| `05_bronze`, `06_silver`, `07_gold` | The main pipeline |
| `08_choose_rules`, `09_evaluate_rules` | Choose and test the rule limits |
| `10_reliability_tests` | Rerun, repair, added-vs-caught and speed tests |
| `11_streaming_alerts`, `13_measure_alert_time` | Alerts for new rows, and the time from file to alert |
| `12_quality_gate` | Fails the job if the tables do not add up |

## Tests

GitHub Actions runs the tests on every push. They check the validation reasons, the masking, the bad-data generator, and that the alert code never uses the fraud answers.

```
pip install -r requirements-dev.txt
pytest
```

Running them locally needs Java 17.
