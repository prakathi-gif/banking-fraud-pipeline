# Project Steps: Banking Fraud Detection Data Pipeline

The transaction data is synthetic (Sparkov, from Kaggle), and bad rows are added on purpose to test the pipeline.

---

## Step 1: Create the catalog, schemas and volumes

**Notebook:** `notebooks/01_setup.sql`

### Problem we are solving
The pipeline needs an organised place for raw files, for tables at each stage of cleaning, and for its own bookkeeping. Without that, raw and clean data get mixed up and nobody can tell which table to trust.

### How we solve it
One catalog, `fraud_pipeline`, with one schema per stage:

| Schema | Purpose |
|---|---|
| `landing` | Raw files as they arrive |
| `bronze` | Raw rows loaded into Delta |
| `silver` | Clean, validated, masked rows, plus quarantine |
| `gold` | Customer and merchant tables, summaries, fraud alerts |
| `ops` | Checkpoints, logs, test results |

Two volumes hold files: `landing.card_files` and `ops.checkpoints`.

### What we use and why
- **Unity Catalog:** gives every object a clear `catalog.schema.object` name and one place to manage access.
- **Managed volumes:** Databricks looks after the storage location, so no cloud storage setup is needed.
- **`IF NOT EXISTS`:** the script can be rerun without failing or replacing anything.

### Alternatives, and why not them
- **One schema for everything:** simpler, but raw and clean tables would sit side by side and be easy to confuse.
- **DBFS paths:** access is limited on serverless compute, and Databricks recommends volumes instead.
- **External volumes:** these need our own cloud storage, which adds setup this project does not need.
- **Creating everything by clicking in the UI:** works, but cannot be reviewed, repeated or stored in Git.

### Difficulty faced, why it happened, how we fixed it
No difficulties reported in this step.

### Possible risks (did not happen)
- `CREATE CATALOG` can fail if the workspace has no default storage location. The fallback would be creating the catalog in the UI.
- Free Edition stops compute if the usage quota is exceeded.

### Result
- Catalog created with all 5 schemas (7 listed, including the automatic `default` and `information_schema`).
- 2 volumes created, both `MANAGED`.
- A test file was written, read and deleted in both volumes.

### Interview questions on this step
1. Why put raw CSV files in a volume instead of loading them directly into a table? How does a volume differ from a table?
2. What are the three levels of a Unity Catalog name?
3. What does idempotent mean, and how is this script idempotent?
4. What is the difference between a managed and an external volume?
5. Why separate bronze, silver and gold?

---

## Step 2: Prepare batches and build the bad-data generator

**Notebooks:** `notebooks/02_prepare_data.py`, `notebooks/03_bad_data_generator.py`

### Problem we are solving
The Kaggle data arrives as two large, clean files. A real pipeline receives files over time, and some contain bad rows. To prove the pipeline handles bad data, we must know exactly how many bad rows went in.

### How we solve it
1. Upload the two original files to `card_files/source` and never change them.
2. Split them into one batch per month in `card_files/clean_batches`.
3. For each month, damage a small share of rows, write one file to `card_files/incoming`, and log the counts in `ops.bad_data_log`.

| Issue | Planned share | Expected result |
|---|---|---|
| Missing card number | about 0.3% | Quarantine |
| Missing amount | about 0.3% | Quarantine |
| Negative amount | about 0.4% | Quarantine |
| Duplicate row | about 1% | Remove the extra copy |
| Late rows | about 5% of 2019-06 and 2020-03 | Load normally |
| New column `channel` | files from 2020-07 on | Load normally |

### What we use and why
- **PySpark:** reads, splits and changes the files in a few lines.
- **A hash of `trans_num` to choose rows:** a rerun damages exactly the same rows.
- **At most one issue per row:** each bad row is counted once, so added and caught can be compared exactly.
- **Write to a temporary folder, then move:** the pipeline should not see a half-written file.
- **All columns read as text:** types are converted in Silver, where bad values can be caught.

### Alternatives, and why not them
- **Random selection:** a different result on each run would make tests hard to repeat.
- **Daily batches:** closer to a real bank, but about 730 files would use more of the Free Edition quota.
- **Using the data as it is:** nothing would test the error handling.

### Difficulty faced, why it happened, how we fixed it
No errors reported in this step.

### Possible risks (did not happen)
- `coalesce(1)` writes through one worker. It is fine at this size but would be slow on much larger data.
- If the original data already had these problems, the counts would not match. The notebook checks for this and stops if so.

### Result
- Uploaded 1,852,394 rows (1,296,675 + 555,719) with 23 columns.
- Split into 24 monthly batches: 1,852,394 rows before and after.
- Released `card_2019_01.csv` with 53,029 rows. Logged and found counts match for every issue:

| Issue | Logged | Found |
|---|---|---|
| Missing card number | 171 | 171 |
| Missing amount | 151 | 151 |
| Negative amount | 194 | 194 |
| Duplicate | 504 | 504 |

- Late files and the new column were released and tested later, in step 6.

### Interview questions on this step
1. Why choose the damaged rows with a hash instead of at random?
2. Why does each row get at most one issue?
3. Why write to a temporary folder before moving the file?
4. What does `coalesce(1)` do, and when is it a bad idea?
5. Why keep `source`, `clean_batches` and `incoming` separate?

---

## Step 3: Explore the data

**Notebook:** `notebooks/04_explore_data.py`

### Problem we are solving
Cleaning rules, MERGE keys and fraud rules all depend on facts about the data. Guessing them leads to wrong results that are hard to notice later.

### How we solve it
Read the clean batches (before any bad rows were added) and check missing values, unique IDs, fraud count, customer history and oddities. This step only reads data.

### What we use and why
- **PySpark aggregations:** one pass over the data answers several questions.
- **`try_cast` and `try_to_timestamp`:** a bad value becomes NULL and can be counted, instead of stopping the notebook.
- **Exact distinct count for `trans_num`:** an approximate count cannot prove that a key is unique.

### Alternatives, and why not them
- **Pandas on a laptop:** possible at this size, but the rest of the pipeline runs on Spark.
- **Approximate counts everywhere:** faster, but not exact. Here the estimate for cards was 970 and the exact count was 999.

### Difficulty faced, why it happened, how we fixed it
No errors reported in this step. The surprises in the data are listed under Result.

### Possible risks
- Some cards have very few transactions (minimum 6), so rules based on past behaviour may not work for them.
- Very short card histories may be linked to how the synthetic data was made. To be checked in step 7, in case it makes a rule look too good.

### Result
| Check | Finding | What we do about it |
|---|---|---|
| Unique ID | 1,852,394 rows and 1,852,394 different `trans_num` | Use `trans_num` as the MERGE key |
| Conversions | 0 bad timestamps, 0 bad amounts in the original data | Any found later were added by the generator |
| Fraud | 9,651 rows, about 0.52% | Report precision and recall, not accuracy |
| Customers | 999 cards, median 1,471 transactions and 617 active days | Enough history for most cards |
| Missing day | No transactions on 2020-02-29 | Note it; not a pipeline fault |
| Merchant names | All 1,852,394 start with `fraud_`, including 1,842,743 normal ones | Remove the prefix in Silver; never use it in a rule |
| `unix_time` | 7 years behind `trans_date_trans_time` in the 3 rows sampled | Use `trans_date_trans_time` only |

### Interview questions on this step
1. Fraud is about 0.5% of rows. Why is accuracy a misleading measure?
2. How did you prove that `trans_num` is a safe MERGE key?
3. What did you find in the data that could have misled you?
4. When is an approximate distinct count acceptable?

---

## Step 4: Bronze, loading only new files

**Notebook:** `notebooks/05_bronze.py`

### Problem we are solving
New files keep arriving. Each must be loaded once: missing a file loses data, and loading it twice creates duplicates.

### How we solve it
Auto Loader watches `card_files/incoming` and adds new files to `bronze.transactions`. Every row is kept as it arrived, including bad rows. Each row also stores `source_file`, `file_arrived_at` and `loaded_at`.

### What we use and why
- **Auto Loader:** remembers which files it has loaded, so we do not write that logic ourselves.
- **Checkpoint in a volume:** this is where that memory is stored, so it survives between runs.
- **`availableNow` trigger:** loads everything waiting, then stops. It suits serverless, where continuous triggers are not supported.
- **All columns as text:** a badly formatted value cannot break the load.
- **Schema evolution (`addNewColumns`):** a new column is added to the table instead of being lost.

### Alternatives, and why not them
- **`spark.read` on the whole folder:** reads every file again on each run.
- **`COPY INTO`:** also skips loaded files and is simpler, but Auto Loader fits the streaming part of step 11 better.
- **Cleaning during the load:** if a rule turned out to be wrong, the original row would not be in any table.

### Difficulty faced, why it happened, how we fixed it
No errors reported in this step.

### Possible risks
- Auto Loader stops once when a new column appears and must be restarted. This happened later, in step 6, when the 2020-07 file arrived. See the difficulty recorded there.
- Deleting the checkpoint would make Auto Loader load every file again.
- Bronze holds unmasked personal data, so in a real bank access to it would be restricted.

### Result
| Test | Rows before | Rows added |
|---|---|---|
| Load January | 0 | 53,029 |
| Load again with no new file | 53,029 | 0 |
| Load after February arrived | 53,029 | 50,403 |

- January kept its row count and its original load time when February was loaded.
- Rows in Bronze: 103,432 from 2 files, with 0 rescued rows.

### Interview questions on this step
1. Why keep bad rows in Bronze instead of removing them?
2. How does Auto Loader know which files are new?
3. What happens if the checkpoint is deleted?
4. When would you choose `COPY INTO` instead of Auto Loader?
5. What happens when a file arrives with a new column?

---

## Step 5: Silver, cleaning, masking, quarantine and MERGE

**Notebook:** `notebooks/06_silver.py`

### Problem we are solving
Bronze contains bad rows, duplicates and unmasked personal data. Fraud rules built on it would give wrong answers and expose customers.

### How we solve it
1. Read only the Bronze rows not processed before.
2. Convert types and list every reason a row is bad.
3. Send bad rows to `silver.quarantine` with the reason.
4. Mask good rows and MERGE them into `silver.transactions` on `trans_num`.
5. Store `is_fraud` in a separate table, `silver.fraud_labels`.

| Personal data | What Silver keeps |
|---|---|
| Card number | A salted SHA-256 hash and the last 4 digits |
| Name, street, job, gender | Nothing |
| Date of birth | Birth year |
| Home location | City, state, and the distance to the merchant |

### What we use and why
- **MERGE that only inserts new keys:** a transaction does not change after it happens, so a repeated `trans_num` is skipped.
- **Structured Streaming with `foreachBatch`:** the checkpoint remembers which Bronze rows are done, and `foreachBatch` lets us run MERGE.
- **Salted hash, with the salt in a Databricks secret:** the same card always gets the same ID, so history still works. Without a salt, someone could hash every possible card number and compare.
- **Quarantine table:** bad rows are kept and explained, so they can be fixed and replayed.
- **Separate label table:** the fraud rules cannot use `is_fraud` by accident.

### Alternatives, and why not them
- **Dropping bad rows:** simple, but nobody would know what was lost or why.
- **`dropDuplicates` only:** removes copies inside one load, but not a copy that arrives in a later file.
- **Random IDs for cards:** these hide the number too, but need a protected lookup table to keep the same ID for each card.
- **Lakeflow pipeline expectations:** a good built-in option for data checks. We wrote the checks ourselves to control the quarantine table and to learn how it works.

### Difficulty faced, why it happened, how we fixed it
No errors occurred in this step.

### Possible risks
- If the salt is lost or changed, new card IDs will not match old ones.
- Quarantine, labels and Silver are written one after another, not in a single transaction. If a run fails halfway, the rerun finishes the work because each MERGE skips existing keys.
- Hashing is masking, not full anonymity. City, birth year and last 4 digits together could still narrow down a person.

### Result
Input: 103,432 Bronze rows from January and February 2019.

| Outcome | Rows |
|---|---|
| Quarantined | 995 |
| Duplicate copies skipped | 1,041 |
| Inserted into Silver | 101,396 |

- Quarantine matches the generator log for all three issues in both files.
- **Replay test:** all 103,432 rows were sent through again, and 0 rows were added.
- 101,396 rows have 101,396 different `trans_num` values, and none is also in quarantine.
- 922 card numbers in Bronze became 922 card IDs, so no two cards were mixed up.

### Interview questions on this step
1. How do you stop duplicates when the same transaction arrives in two different files?
2. Why add a salt before hashing a card number?
3. Why quarantine bad rows instead of dropping them?
4. Why is `is_fraud` in its own table?
5. What happens if the job fails halfway through?

---

## Step 6: Load all months and build Gold

**Notebook:** `notebooks/07_gold.py`

### Problem we are solving
Silver has clean transactions, but the business needs answers: who are the customers, which merchants are busy, and which transactions look suspicious. Each alert must also be explainable later, even after the rules change.

### How we solve it
1. Release the other 22 months and the 2 late files in three stages, loading Bronze and Silver after each.
2. Work out facts about each transaction, such as the card's average amount over the previous 30 days.
3. Compare those facts with the active rules in `gold.fraud_rules`.
4. MERGE alerts into `gold.fraud_alerts`, each with its rule ID and rule version.
5. Rebuild `gold.customers`, `gold.merchants` and `gold.daily_summary`.

| Rule (version 1) | Raises an alert when |
|---|---|
| R1 high_amount | Amount is 1,000 or more |
| R2 unusual_for_card | Amount is at least 5 times the card's 30-day average, and at least 100 |
| R3 many_in_one_hour | 4 or more transactions on the card within one hour |
| R4 large_at_night | Amount is 500 or more between 22:00 and 03:59 |

Version 1 limits are starting guesses. Step 7 sets better ones.

### What we use and why
- **Rules in a table with versions:** a limit can change without changing code, and old alerts still show which rule raised them.
- **Window functions that only look backwards:** a rule must use only what was known at that moment.
- **MERGE for alerts:** a rerun does not raise the same alert twice.
- **Full rebuild for the business tables:** simple, and it includes late rows correctly.

### Alternatives, and why not them
- **Limits written in the code:** old alerts could not be explained after a change.
- **Updating the business tables incrementally:** faster on large data, but late rows make it more complex. A full rebuild took seconds here.
- **A machine learning model:** outside the scope of this project, and harder to explain than rules.

### Difficulties faced, why they happened, how we fixed them
**1. The Bronze job failed when the new column arrived**
- **Error:** `[UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_FILE] Encountered unknown fields during parsing: [channel]`, then `Some streams terminated before this command could finish!`
- **Why:** Auto Loader stops on purpose when it meets a new column, so that it can save the new schema. Our code caught the error and restarted, and that restart did load the 530,884 rows. Databricks still marked the cell as failed, because a stream inside it had stopped with an error.
- **What happened next:** the automatic retry ran and added 0 rows, so nothing was loaded twice.
- **Fix:** removed our restart code. A job retry handles this case instead. The explicit retry setting will be added and tested in step 10.

**2. The first Gold run failed**
- **Error:** `[PARSE_SYNTAX_ERROR] Syntax error at or near 'VALUES'. SQLSTATE: 42601`
- **Why:** in a MERGE, `INSERT` needs the column names before `VALUES`, and they were missing.
- **Fix:** added the column names and reran.

### Possible risks
- The 30-day average includes earlier fraud on the same card, which can hide later fraud.
- If late rows change a card's history, alerts already raised are kept as they were.
- The features table is rebuilt in full on each run, which would be slow on much larger data.

### Result
**All 26 files loaded**

| Check | Rows |
|---|---|
| Rows in Bronze | 1,870,936 |
| Quarantined | 18,493 |
| Duplicate copies skipped | 18,542 |
| Rows in Silver | 1,833,901 |

| Issue | Logged | Caught | Files that did not match |
|---|---|---|---|
| Missing card number | 5,663 | 5,663 | 0 |
| Missing amount | 5,460 | 5,460 | 0 |
| Negative amount | 7,370 | 7,370 | 0 |
| Duplicate | 18,542 | 18,542 | Total compared, not per file |

- **Late rows:** all 7,839 reached Silver. The June 2019 late file came in a separate, later load. The March 2020 late file was in the same load as the months around it.
- **New column:** `channel` is filled for all 520,370 Silver rows from July to December 2020, and empty for earlier rows.

**Alerts, version 1**

| Rule | Alerts |
|---|---|
| R1 | 5,469 |
| R2 | 35,655 |
| R3 | 6,129 |
| R4 | 7,617 |
| Total | 54,870 alerts on 42,247 transactions |

- Running Gold a second time added 0 alerts.
- Customers (999), merchants (700) and the daily summary all add up to the 1,833,901 Silver rows.
- The 30-day average was recalculated a different way for 200 transactions, and all 200 matched.
- Whether these alerts are any good is not known yet. Step 7 measures that.

### Interview questions on this step
1. Why keep fraud rules in a versioned table?
2. What is data leakage, and how do you avoid it when calculating averages?
3. A new column appears in a file. What happens in your pipeline?
4. How do late rows affect your Gold tables?
5. Why rebuild some tables in full but MERGE others?

---

## Step 7: Choose the rules on earlier data, test them on later data

**Notebooks:** `notebooks/08_choose_rules.py`, `notebooks/09_evaluate_rules.py`

### Problem we are solving
Version 1 limits were guesses. We need better limits, and an honest measure of how the rules work on data they have not seen.

### How we solve it
1. Split by time: January 2019 to June 2020 for choosing limits, July to December 2020 for testing.
2. Try many limits for each rule on the earlier period and keep the best F1 score.
3. Test every combination of those rules, again on the earlier period.
4. Save the winner as version 2, switch version 1 off, and rebuild the alerts.
5. Measure both versions on the later period, once.

### What we use and why
- **Split by time, not at random:** a real rule is always used on future transactions.
- **Precision and recall:** fraud is about 0.5% of rows, so accuracy would look excellent even with no fraud caught.
- **F1 score:** one number that balances precision and recall. We chose it before looking at any results.
- **Labels read only in these two notebooks:** the rules themselves never use `is_fraud`.

### Alternatives, and why not them
- **Choosing the limits that score best on the test months:** the score would look better but would no longer be a fair test.
- **Choosing by recall only:** flagging everything would win.
- **Choosing by cost:** the best method for a real bank, but we have no real figures for the cost of a missed fraud or a false alarm.

### Difficulty faced, why it happened, how we fixed it
No errors occurred. The main finding was that three of the four rules did not help:
- **R2** worked best with a minimum amount of 700, so every transaction it flagged was already flagged by R1.
- **R3** had only 10.8% precision and 5.5% recall on the earlier period.
- **R1** added some recall, but lowered precision too much. F1 fell from 0.493 for R4 alone to 0.411 for R1 with R4.

So version 2 has one rule: **R4, amount of 650 or more between 22:00 and 03:59**.

### Result
**On the later months (July to December 2020, 1,997 frauds)**

| Rules | Flagged | Fraud caught | Precision | Recall |
|---|---|---|---|---|
| Version 1, all four rules | 12,049 | 1,089 | 9.0% | 54.5% |
| Version 2, R4 only | 1,377 | 785 | 57.0% | 39.3% |

- Version 2 raises far fewer false alarms (592 instead of 10,960) but catches less fraud (785 instead of 1,089).
- On the earlier months, version 2 had 66.2% precision and 39.3% recall. The drop in precision is expected on unseen data. Fraud was also rarer in the later months.
- Frauds in rows that were quarantined are not included in these figures.

**Is anything too good to be true?**

| Pattern | Transactions | Fraud | Share |
|---|---|---|---|
| Cards with under 20 transactions | 898 | 898 | 100% |
| Night, 22:00 to 03:59 | 430,618 | 8,093 | 1.9% |
| All other hours | 1,403,283 | 1,470 | 0.1% |
| Amount above 1,400 | 2,185 | 0 | 0% |

- Every transaction on a short-history card is fraud. This comes from how the synthetic data was made, so we do not use it as a rule.
- Fraud in this data happens mostly at night. R4 depends on that pattern, so its results would probably be weaker on real bank data.

### Possible risks
- The same cards appear in both periods, so the test shows how the rules work at a later time, not on new customers.
- One rule is easy for a fraudster to avoid, for example by staying under 650 or acting in the daytime.

### Interview questions on this step
1. Explain precision and recall using your own numbers.
2. Why split by time instead of at random?
3. Version 2 catches less fraud than version 1. Why might a bank still prefer it?
4. Why did you end up with only one rule?
5. What looked too good to be true, and what did you do about it?
