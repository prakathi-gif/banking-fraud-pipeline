# Banking Fraud Detection Data Pipeline

**A Databricks pipeline that is deliberately given bad data, and proves it can handle it.**

It loads monthly card transaction files, cleans and masks them, sends bad rows to quarantine with a reason, and raises fraud alerts from versioned rules.

`Databricks` `PySpark` `SQL` `Delta Lake` `Unity Catalog` `Auto Loader` `Structured Streaming` `Lakeflow Jobs` `GitHub Actions`

> **The data is synthetic.** It comes from the [Sparkov credit card dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection) on Kaggle, and this project added the bad rows on purpose. No real customers or cards are involved.

## Key results

| What was tested | Result |
|---|---|
| Rows loaded | 1.87 million, from 26 files |
| Invalid rows added / caught | 18,493 / **18,493** |
| Duplicate rows added / removed | 18,542 / **18,542** |
| Rows added when all the data was replayed | **0** |
| Fraud rule precision on later months | **49.0%**, up from 9.0% |
| Fraud rule recall on later months | **55.6%**, up from 54.5% |
| File arrival to first alert, with the job starting by itself | Under 2 minutes |

![Dashboard with headline numbers, monthly transactions, bad rows handled, rule quality and the latest alerts](docs/dashboard.png)

*Joined from four screenshots of the same page. One transaction can raise more than one alert.*

## Architecture

```mermaid
flowchart LR
    K[Kaggle CSV files] --> G[Bad-data generator]
    G -->|monthly files| L[(Landing: files)]
    G -->|counts of bad rows| O[(Ops: logs and test results)]
    L -->|Auto Loader| B[(Bronze: raw rows)]
    B -->|validate, mask, MERGE| S[(Silver: clean rows)]
    B -->|bad rows and reason| Q[(Silver: quarantine)]
    Q -.->|repaired rows sent as a new file| L
    S --> A[(Gold: fraud alerts)]
    R[(Gold: versioned rules)] --> A
    S --> C[(Gold: customers, merchants, daily summary)]
    A --> D[Dashboard]
    C --> D
    O --> D
```

| Layer | What happens |
|---|---|
| **Landing** | Monthly files arrive, some with bad rows, late rows or a new column |
| **Bronze** | Auto Loader loads only new files and keeps every row as it arrived, with the file name and load time |
| **Silver** | Rows are checked and masked. Good rows are merged in, and bad rows go to quarantine with the reason |
| **Gold** | Customer and merchant tables, a daily summary, and alerts that record which rule version raised them |

A Lakeflow job starts by itself when a file arrives, runs these steps in order, and ends with a quality check that fails the run if the tables do not add up.

![Two successful runs of the job, with all five tasks green](docs/job.png)

*Taken when the job was named `fraud_pipeline_daily`, before the file trigger was added.*

## Handling bad data

The generator logs exactly how many rows it damages, so the pipeline can be checked against known numbers. The counts match for every file.

| Problem | Rows added | What the pipeline did |
|---|---|---|
| Missing card number | 5,663 | Quarantined all 5,663 |
| Missing amount | 5,460 | Quarantined all 5,460 |
| Negative amount | 7,370 | Quarantined all 7,370 |
| Duplicate row | 18,542 | Removed all 18,542 extra copies |
| Late rows | 7,839 | Loaded all 7,839 |
| New column | 6 files | Added the column and loaded the files |

### Problems it was not designed for

A second test used seven problems the pipeline had never been run against, about 150 rows of each.

| Problem | Caught at first | Caught after the fix |
|---|---|---|
| Text in the amount | 152 of 152 | 152 of 152 |
| Zero amount | 154 of 154 | 154 of 154 |
| Broken date | 143 of 143 | 143 of 143 |
| Missing transaction ID | 158 of 158 | 158 of 158 |
| Date in the future | **0 of 153** | 153 of 153 |
| Card number too short | **0 of 163** | 163 of 163 |
| Same ID sent again with a different amount | **0 of 135** | 135 of 135 |

The test found three gaps, and each now has its own check. All 48,943 good rows in the test still loaded, and replaying all the real data rejected no row that had passed before.

**Repairing rows:** 516 quarantined rows were corrected and sent through the pipeline as a new file. All 516 reached Silver, and that month then had the same number of rows as the original data.

## Fraud rules

Limits were chosen on January 2019 to June 2020, then tested on July to December 2020.

| Rules | Transactions flagged | Fraud caught (of 1,997) | Precision | Recall |
|---|---|---|---|---|
| Version 1: four starting guesses | 12,049 | 1,089 | 9.0% | 54.5% |
| Version 2: 650 or more, between 22:00 and 03:59 | 1,377 | 785 | 57.0% | 39.3% |
| **Version 3: version 2, plus a limit for each category** | 2,266 | 1,111 | **49.0%** | **55.6%** |

- **Why version 3:** a single limit of 650 misses fraud in categories where normal amounts are small, such as groceries. The new rule flags a night transaction of at least 300 that is also at least 1.35 times the level 95% of that category stayed under in the previous month.
- **The trade-off:** version 3 catches 326 more frauds than version 2, for 563 more false alarms.
- **How rules were chosen:** every combination was tested on the earlier months, and the best F1 score won.
- **No cheating:** the rules never read `is_fraud`. It sits in a separate table, used only to choose and test limits.
- **One caution:** the idea for version 3 came after seeing version 2's test results. Its limits still came only from the earlier months.

## Design decisions

| Decision | Reason |
|---|---|
| MERGE on `trans_num` | The same transaction can arrive twice, even in different files. The ID was first confirmed to be unique in the source data |
| Quarantine instead of deleting | Bad rows can be explained, repaired and replayed |
| Rules in a versioned table | A limit can change without changing code, and old alerts can still be explained |
| Salted hash for card numbers | A customer's history still links together without showing the card number |
| Averages that only look backwards | A rule must not use information from the future |
| Conflicting copies go to quarantine | An exact copy can be skipped safely. The same ID with a different amount needs a person to look at it |
| AvailableNow streaming | Processes what is new and then stops, which suits files that arrive in batches |

## A problem worth sharing

From July 2020 the files had a column the pipeline had never seen, and the Bronze job failed. Auto Loader stops on purpose in this case, so that it can save the new schema.

My first version caught the error and restarted the stream. That loaded the data, but Databricks still marked the task as failed. I removed that code and let the job retry the task instead. In a repeat test, the first attempt stopped at the new column, and the second loaded all 86,719 rows once.

## Speed

| Measure | Time |
|---|---|
| Load one new month | 52 seconds |
| Reload all 26 files | 72 seconds |
| File arrival to first alert, five small files | 104 to 114 seconds |

The incremental load saves only 20 seconds, because much of the time appears to be fixed start-up work. The alert time covers noticing the file, starting the job and running it. When the job was started directly instead of by the file trigger, alerts took 56 to 65 seconds.

## Limitations

- **Synthetic data:** fraud here happens mostly at night, and both active rules depend on that. Results on real data would probably be weaker. The scores do not depend on another odd pattern, cards with under 20 transactions that are 100% fraud: without those cards, version 3 still has 46.7% precision and 54.9% recall.
- **Missed fraud:** the rules still miss about 4 in 10 frauds, and about half of the flagged transactions are false alarms.
- **Small batches, not real-time:** alerts take almost two minutes, not milliseconds.
- **Bad data nobody has thought of:** 11 kinds of bad values and copies have been tested, but real files can always be wrong in new ways.
- **Raw data is kept:** Bronze holds the original rows so that they can be reprocessed. Only the owner has been given access, but a real bank would also need audit logs and a deletion policy.

## Run it yourself

1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account and import the `notebooks` folder.
2. Run `01_setup`, then create the folder `/Volumes/fraud_pipeline/landing/card_files/source` and upload `fraudTrain.csv` and `fraudTest.csv` to it.
3. Run `02_prepare_data`.
4. Create a secret scope named `fraud_pipeline` with a key named `card_salt` that holds a long random value.
5. Run `03_bad_data_generator` with the months to release, for example `2019_01,2019_02`.
6. Run `05_bronze`, `06_silver`, `07_gold`, `11_streaming_alerts` and `12_quality_gate`. To make this automatic, create the job from `jobs/fraud_pipeline.json` after setting your notebook path.
7. Import `dashboard/fraud_pipeline.lvdash.json`. Some charts need the results of notebooks `08`, `09` and `10`.

<details>
<summary><b>What each notebook does</b></summary>

| Notebook | Purpose |
|---|---|
| `01_setup` | Creates the catalog, schemas and volumes |
| `02_prepare_data` | Splits the source data into monthly batches |
| `03_bad_data_generator` | Adds bad rows and logs how many |
| `04_explore_data` | Checks the original data |
| `05_bronze` | Loads new files |
| `06_silver` | Cleans, masks, quarantines and merges |
| `07_gold` | Builds the business tables and alerts |
| `08_choose_rules` | Chooses rule limits on the earlier months |
| `09_evaluate_rules` | Tests the rules on the later months |
| `10_reliability_tests` | Runs the rerun, repair and speed tests |
| `11_streaming_alerts` | Raises alerts for new rows |
| `12_quality_gate` | Fails the job if the tables do not add up |
| `13_measure_alert_time` | Times file arrival to alert. Needs a job with a file arrival trigger on `stream_incoming` that runs `05`, `06` and `11` with `prefix` set to `stream_`, and `folder` set to `stream_incoming` for `05` |
| `14_unfamiliar_bad_data` | Tests seven problems the main generator does not create |

</details>

## Tests

The 39 tests check the validation reasons, the masking, the bad-data generator, and that the alert code never uses the fraud answers. GitHub Actions is set up to run them on every push. To run them locally, you need Java 17:

```
pip install -r requirements-dev.txt
pytest
```
