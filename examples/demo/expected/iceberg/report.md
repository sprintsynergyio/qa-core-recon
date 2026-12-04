# Reconciliation Report

## Result

Status: Match

Tool: qa-core-recon
Version: 0.3.0
Spec Hash: 6971e91ee97ad8ce100cc3639919952ff8cb9b7c0552e33356090327f14d6766

## Row Counts

Source: 200
Target: 200

## Checks

### Row Count

Status: Match

Source rows: 200. Target rows: 200.

Grouped by `txn_date`.

Groups, in sorted order:

- `txn_date`=`2024-03-01`. Source rows: 40. Target rows: 40. Match.
- `txn_date`=`2024-03-02`. Source rows: 40. Target rows: 40. Match.
- `txn_date`=`2024-03-03`. Source rows: 40. Target rows: 40. Match.
- `txn_date`=`2024-03-04`. Source rows: 40. Target rows: 40. Match.
- `txn_date`=`2024-03-05`. Source rows: 40. Target rows: 40. Match.

### Amount Sum

Status: Match

Column `amount`, scale 2. Source sum: 110517.18. Target sum: 110517.18. Difference: 0.00. Tolerance: 0. Match.

Groups, in sorted order:

- `txn_date`=`2024-03-01`. Source sum: 24088.22. Target sum: 24088.22. Difference: 0.00. Match.
- `txn_date`=`2024-03-02`. Source sum: 27138.71. Target sum: 27138.71. Difference: 0.00. Match.
- `txn_date`=`2024-03-03`. Source sum: 19067.29. Target sum: 19067.29. Difference: 0.00. Match.
- `txn_date`=`2024-03-04`. Source sum: 18979.63. Target sum: 18979.63. Difference: 0.00. Match.
- `txn_date`=`2024-03-05`. Source sum: 21243.33. Target sum: 21243.33. Difference: 0.00. Match.

### Null Keys

Status: Match

Source rows with a null key: 0.
Target rows with a null key: 0.

### Duplicate Keys

Status: Match

Example limit: 20.

Source duplicate keys: 0.

Target duplicate keys: 0.

### Key Diff

Status: Match

Compared columns, in hash order: `account_id`, `amount`, `currency`, `txn_date`, `txn_type`.

Rows with a null in any key column are excluded.
Counts are by distinct key value.
When a key is duplicated, the row with the smallest row hash is used.

Example limit: 20.

Missing keys: 0.

Extra keys: 0.

Changed keys: 0.

### Changed Columns

Status: Match

Example limit: 20.

Each count is the number of distinct keys whose value differs. Examples are listed in sorted order. When a key is duplicated, the compared row is the one with the smallest row hash.

No compared column differs.

### Schema

Status: Match

Source columns: `txn_id`, `account_id`, `txn_type`, `amount`, `currency`, `txn_date`.
Target columns: `txn_id`, `account_id`, `txn_type`, `amount`, `currency`, `txn_date`.

Columns only on the source: none.
Columns only on the target: none.
Type changes: none.

Aligned types are a string on one side and a typed column on the other. They are not a mismatch.

Aligned types, in sorted order:

- `amount`, source type `string`, target type `decimal(38,2)`. Both nullable.
