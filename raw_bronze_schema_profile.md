# PricePulse Raw Bronze Dataset Schema & Data Profile Report

- **Workspace Root:** `c:/PROJECTS/pricepulse`
- **Total CSV Datasets Profiled:** 12 *(excluding accidental duplicate `bronze/order_lines .csv`)*
- **Total Rows Across All Datasets:** 698,719
- **Total Size on Disk:** 73.73 MB (77,314,040 bytes)
- **Encoding & Structure:** All 12 files are `utf-8-sig` encoded, comma-delimited, with `0` malformed rows and `0` exact full-row duplicates within any single file.

## 1. Dataset Inventory Summary

| # | Relative Path | File Size | Rows | Columns | Primary Key Candidate(s) | Filename / Ingestion Notes |
|---:|---|---:|---:|---:|---|---|
| 1 | `bronze/competitor_prices.csv` | 10.98 MB | 100,000 | 10 | `observation_id` | Clean |
| 2 | `bronze/customers .csv` | 1.92 MB | 25,000 | 8 | `customer_id`, `email` | Trailing space before `.csv` |
| 3 | `bronze/inventory_snapshots.csv` | 4.34 MB | 50,000 | 8 | `snapshot_id` | Clean |
| 4 | `bronze/order_lines.csv` | 29.30 MB | 299,921 | 11 | `order_line_id` | Clean |
| 5 | `bronze/orders .csv` | 14.31 MB | 100,000 | 14 | `order_id` | Trailing space before `.csv` |
| 6 | `bronze/payments.csv` | 10.63 MB | 100,000 | 9 | `payment_id`, `order_id`, `provider_reference` | Clean |
| 7 | `bronze/price_changes.csv` | 17.38 KB | 195 | 7 | `price_change_id`, `effective_timestamp` | Clean |
| 8 | `bronze/products .csv` | 254.81 KB | 2,000 | 13 | `product_id`, `sku`, `product_name` | Trailing space before `.csv` |
| 9 | `bronze/promotions.csv` | 17.06 KB | 250 | 8 | `promotion_id`, `promotion_name` | Clean |
| 10 | `bronze/returns.csv` | 1.96 MB | 21,028 | 7 | `return_id`, `order_id` | Clean |
| 11 | `bronze/stores.csv` | 2.07 KB | 25 | 8 | `store_id`, `store_name`, `opened_date` | Clean |
| 12 | `bronze/suppliers.csv` | 11.83 KB | 300 | 6 | `supplier_id`, `supplier_name` | Clean |

## 2. Cross-File Candidate Keys & Foreign Key Relationships

### 2.1 Entity & Key Map

| Entity / Dataset | Primary Key (Unique, Non-Null) | Alternate Unique Columns | Foreign Keys | Referential Integrity Status |
|---|---|---|---|---|
| `bronze/stores.csv` | `store_id` (25) | `store_name`, `opened_date` | — | Parent dimension for 4 tables |
| `bronze/suppliers.csv` | `supplier_id` (300) | `supplier_name` | — | Parent dimension for `products .csv` |
| `bronze/products .csv` | `product_id` (2,000) | `sku`, `product_name` | `supplier_id` -> `suppliers.csv` | 100% match (300/300 suppliers) |
| `bronze/customers .csv` | `customer_id` (25,000) | `email` | — | Parent dimension for `orders .csv`, `returns.csv` |
| `bronze/promotions.csv` | `promotion_id` (250) | `promotion_name` | — | Parent dimension for `orders .csv`, `order_lines.csv` |
| `bronze/orders .csv` | `order_id` (100,000) | — | `customer_id` -> `customers .csv` (12.03% null)<br>`store_id` -> `stores.csv`<br>`promotion_id` -> `promotions.csv` (81.97% null) | 0 orphan FKs for non-null rows |
| `bronze/order_lines.csv` | `order_line_id` (299,921) | — | `order_id` -> `orders .csv`<br>`product_id` -> `products .csv`<br>`promotion_id` -> `promotions.csv` (81.93% null) | 0 orphan FKs; 100% of 100,000 orders covered |
| `bronze/payments.csv` | `payment_id` (100,000) | `order_id`, `provider_reference` | `order_id` -> `orders .csv` (1:1) | 0 orphan FKs; 100% of 100,000 orders covered |
| `bronze/returns.csv` | `return_id` (21,028) | `order_id` | `order_id` -> `orders .csv`<br>`customer_id` -> `customers .csv` (12.09% null) | 0 orphan FKs |
| `bronze/inventory_snapshots.csv` | `snapshot_id` (50,000) | — | `store_id` -> `stores.csv`<br>`product_id` -> `products .csv` | 0 orphan FKs |
| `bronze/competitor_prices.csv` | `observation_id` (100,000) | — | `product_id` -> `products .csv`<br>`store_id` -> `stores.csv`<br>*(degenerate dim `competitor_id`)* | 0 orphan FKs |
| `bronze/price_changes.csv` | `price_change_id` (195) | `effective_timestamp` | `product_id` -> `products .csv` (187/2,000)<br>`store_id` -> `stores.csv` (25/25) | 0 orphan FKs |

## 3. Major Data Quality Flags for Bronze-to-Silver Glue PySpark

1. **HIGH — Filenames with Trailing Spaces:** Three files contain a trailing space before `.csv`: `bronze/customers .csv`, `bronze/orders .csv`, and `bronze/products .csv`. Glue jobs reading exact S3 keys must either match these exact names or normalize keys during Bronze landing.
2. **HIGH — `orders .csv` Total Amount Reconciliation Mismatch:** In `40,121` of `100,000` orders (`40.12%` — every order where `shipping_amount > 0`), `total_amount` equals `subtotal + tax_amount` and **excludes** `shipping_amount` (difference > `0.02`). Meanwhile `payments.csv.amount` matches `orders .csv.total_amount`. Silver should flag or recompute `expected_total_amount = subtotal + tax_amount + shipping_amount` and document the discrepancy.
3. **MEDIUM — `inventory_snapshots.csv` Negative Available-to-Promise Stock:** In `1,672` of `50,000` snapshots (`3.34%`), `reserved_qty > on_hand_qty`, yielding negative net available stock (`on_hand_qty - reserved_qty < 0`). Silver should clamp or flag these oversold/backordered snapshots.
4. **MEDIUM — Nullable Foreign Keys (Guest Checkouts & Unpromoted Orders):** `customer_id` is empty (`""`) in `12,031` rows (`12.03%`) of `orders .csv` and `2,542` rows (`12.09%`) of `returns.csv`. `promotion_id` is empty in `81.97%` of `orders .csv` and `81.93%` of `order_lines.csv`. Silver must convert empty strings `""` to proper SQL `NULL` and use `LEFT JOIN` (or a surrogate `UNKNOWN` customer key) in Gold.
5. **LOW — Sentinel String `"NONE"` & Schema Naming Inconsistency:** `customers .csv` uses literal `"NONE"` in `loyalty_tier` for `4,993` rows (`19.97%`); decide whether to standardize `"NONE"` to `NULL` or keep as an explicit tier. Also, `suppliers.csv` names its boolean flag `active`, whereas `customers .csv`, `products .csv`, and `stores.csv` use `is_active`.
6. **CLEAN — Headers, Types, Dates & Formatting:** All column headers across all 12 datasets are already clean `snake_case` (no leading/trailing spaces or special characters). All timestamps use consistent ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SS.ffffff+00:00`), all dates use `YYYY-MM-DD`, and all numeric/currency columns are clean numeric values without currency symbols or thousands separators.

## 4. Detailed Per-File Schema & Data Profiles

### 4.1 `bronze/competitor_prices.csv`

- **Relative Path:** `bronze/competitor_prices.csv`
- **File Size:** 10.98 MB (11,514,699 bytes)
- **Total Rows:** 100,000 | **Column Count:** 10
- **SHA-256:** `a8951dab54c23b89922036e49ab89deb82dce8fd8ff1b46a6f18da16fa87936b`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `observation_id` | Clean `snake_case` | string | 0 (0.00%) | 100,000 | `CP_0F44E3006189`, `CP_29AB7F551B5E`, `CP_05693A213EEE`, `CP_41027141C208` |
| 2 | `competitor_id` | Clean `snake_case` | string | 0 (0.00%) | 20 | `COMP007`, `COMP009`, `COMP004`, `COMP006` |
| 3 | `competitor_name` | Clean `snake_case` | string | 0 (0.00%) | 20 | `Competitor 18`, `Competitor 17`, `Competitor 07`, `Competitor 05` |
| 4 | `product_id` | Clean `snake_case` | string | 0 (0.00%) | 2,000 | `PRD001037`, `PRD000674`, `PRD001207`, `PRD001709` |
| 5 | `store_id` | Clean `snake_case` | string | 0 (0.00%) | 25 | `ST0023`, `ST0010`, `ST0009`, `ST0024` |
| 6 | `observed_at` | Clean `snake_case` | timestamp | 0 (0.00%) | 8,784 | `2026-08-25T00:56:09.424336+00:00`, `2026-03-17T15:56:09.424336+00:00`, `2026-10-23T23:56:09.424336+00:00`, `2026-06-12T00:56:09.424336+00:00` |
| 7 | `competitor_price` | Clean `snake_case` | decimal/float | 0 (0.00%) | 17,949 | `3.42`, `82.36`, `93.43`, `14.24` |
| 8 | `currency` | Clean `snake_case` | string | 0 (0.00%) | 1 | `INR` |
| 9 | `availability` | Clean `snake_case` | string | 0 (0.00%) | 3 | `UNKNOWN`, `IN_STOCK`, `OUT_OF_STOCK` |
| 10 | `source` | Clean `snake_case` | string | 0 (0.00%) | 4 | `CSV`, `WEB_FEED`, `API`, `MANUAL` |

#### Candidate Keys & Relationships
- **Primary Key:** `observation_id` (100,000 unique, 0 nulls)
- **Foreign Keys:** `product_id` -> `products .csv`, `store_id` -> `stores.csv`
- **Degenerate Dimension:** `competitor_id` (20 distinct) pairs 1:1 with `competitor_name` (20 distinct)

#### Data Quality Flags for Silver Layer
- `competitor_price` ranges from `0.41` to `194.59` (0 negative, 0 zero).
- `observed_at` spans `2025-11-02` to `2026-11-03` in uniform ISO-8601 UTC format.
- `currency` is constant (`INR` across all 100,000 rows).
- `availability` contains `UNKNOWN` alongside `IN_STOCK` / `OUT_OF_STOCK` — handle `UNKNOWN` explicitly in Silver.

### 4.2 `bronze/customers .csv`

- **Relative Path:** `bronze/customers .csv`
- **File Size:** 1.92 MB (2,013,930 bytes)
- **Total Rows:** 25,000 | **Column Count:** 8
- **SHA-256:** `fb46339d1bf5ef6dbd8dae60d8527bd804a806c927a9f8f65520e8b10f4f9e7b`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `customer_id` | Clean `snake_case` | string | 0 (0.00%) | 25,000 | `CUS0000001`, `CUS0000002`, `CUS0000003`, `CUS0000004` |
| 2 | `customer_segment` | Clean `snake_case` | string | 0 (0.00%) | 4 | `LOYALTY`, `WHOLESALE`, `RETAIL`, `EMPLOYEE` |
| 3 | `city` | Clean `snake_case` | string | 0 (0.00%) | 9 | `Hyderabad`, `Mumbai`, `Delhi`, `Kochi` |
| 4 | `country` | Clean `snake_case` | string | 0 (0.00%) | 2 | `IN`, `AE` |
| 5 | `signup_date` | Clean `snake_case` | date | 0 (0.00%) | 2,500 | `2025-06-09`, `2023-07-14`, `2021-06-14`, `2020-02-21` |
| 6 | `loyalty_tier` | 4,993 literal `'NONE'` values | string | 0 (0.00%) | 4 | `PLATINUM`, `NONE`, `GOLD`, `BRONZE` |
| 7 | `email` | Clean `snake_case` | string | 0 (0.00%) | 25,000 | `customer1@example.test`, `customer2@example.test`, `customer3@example.test`, `customer4@example.test` |
| 8 | `is_active` | Clean `snake_case` | boolean | 0 (0.00%) | 2 | `true`, `false` |

#### Candidate Keys & Relationships
- **Primary Key:** `customer_id` (25,000 unique, 0 nulls)
- **Alternate Unique Key:** `email` (25,000 unique, 0 nulls)

#### Data Quality Flags for Silver Layer
- **Filename Issue:** Trailing space in filename (`customers .csv`).
- `loyalty_tier` has `4,993` rows (`19.97%`) with literal string `"NONE"` (treat as no-tier sentinel or normalize to `NULL`).
- `email` values are synthetic test addresses (`customer1@example.test`, etc.).

### 4.3 `bronze/inventory_snapshots.csv`

- **Relative Path:** `bronze/inventory_snapshots.csv`
- **File Size:** 4.34 MB (4,552,464 bytes)
- **Total Rows:** 50,000 | **Column Count:** 8
- **SHA-256:** `aec650b244366d666cb5df453485642be40341c488cd6ccef812837cca1523be`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `snapshot_id` | Clean `snake_case` | string | 0 (0.00%) | 50,000 | `INV_CD5E8DD59DB3`, `INV_5C9D516AD81F`, `INV_95916DF3F58F`, `INV_8B69A3A593A6` |
| 2 | `snapshot_timestamp` | Clean `snake_case` | timestamp | 0 (0.00%) | 49,976 | `2025-07-27T10:09:45.424336+00:00`, `2026-03-06T17:56:06.424336+00:00`, `2025-01-31T22:02:04.424336+00:00`, `2026-01-28T03:24:06.424336+00:00` |
| 3 | `store_id` | Clean `snake_case` | string | 0 (0.00%) | 25 | `ST0011`, `ST0016`, `ST0009`, `ST0025` |
| 4 | `product_id` | Clean `snake_case` | string | 0 (0.00%) | 2,000 | `PRD000322`, `PRD001205`, `PRD000198`, `PRD000269` |
| 5 | `on_hand_qty` | Clean `snake_case` | integer | 0 (0.00%) | 301 | `24`, `227`, `102`, `110` |
| 6 | `reserved_qty` | Clean `snake_case` | integer | 0 (0.00%) | 21 | `20`, `13`, `12`, `0` |
| 7 | `reorder_point` | Clean `snake_case` | integer | 0 (0.00%) | 46 | `14`, `26`, `34`, `25` |
| 8 | `source_system` | Clean `snake_case` | string | 0 (0.00%) | 1 | `ERP_INVENTORY` |

#### Candidate Keys & Relationships
- **Primary Key:** `snapshot_id` (50,000 unique, 0 nulls)
- **Foreign Keys:** `store_id` -> `stores.csv`, `product_id` -> `products .csv`

#### Data Quality Flags for Silver Layer
- **Business Logic Anomaly:** `1,672` rows (`3.34%`) have `reserved_qty > on_hand_qty` (negative available inventory).
- `on_hand_qty` has `160` zero-stock rows (min `0`, max `300`); `reserved_qty` has `2,453` zero rows (max `20`).
- `source_system` is constant (`ERP_INVENTORY`).

### 4.4 `bronze/order_lines.csv`

- **Relative Path:** `bronze/order_lines.csv`
- **File Size:** 29.30 MB (30,720,824 bytes)
- **Total Rows:** 299,921 | **Column Count:** 11
- **SHA-256:** `0dcb06030a3977d4a6c849eabb43b000d2b6d1a6680b3f6896986fc431226b64`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `order_line_id` | Clean `snake_case` | string | 0 (0.00%) | 299,921 | `ORD000000001-L01`, `ORD000000001-L02`, `ORD000000001-L03`, `ORD000000001-L04` |
| 2 | `order_id` | Clean `snake_case` | string | 0 (0.00%) | 100,000 | `ORD000000001`, `ORD000000002`, `ORD000000003`, `ORD000000004` |
| 3 | `product_id` | Clean `snake_case` | string | 0 (0.00%) | 2,000 | `PRD001750`, `PRD000752`, `PRD001380`, `PRD001909` |
| 4 | `line_number` | Clean `snake_case` | integer | 0 (0.00%) | 5 | `1`, `2`, `3`, `4` |
| 5 | `quantity` | Clean `snake_case` | integer | 0 (0.00%) | 6 | `6`, `5`, `3`, `2` |
| 6 | `unit_price` | Clean `snake_case` | decimal/float | 0 (0.00%) | 16,000 | `136.53`, `25.05`, `116.06`, `108.82` |
| 7 | `discount_amount` | Clean `snake_case` | decimal/float | 0 (0.00%) | 11,776 | `40.96`, `18.79`, `29.02`, `32.65` |
| 8 | `line_amount` | Clean `snake_case` | decimal/float | 0 (0.00%) | 63,803 | `778.22`, `106.46`, `551.28`, `293.81` |
| 9 | `currency` | Clean `snake_case` | string | 0 (0.00%) | 1 | `INR` |
| 10 | `promotion_id` | Clean `snake_case` | string | 245,737 (81.93%) | 250 | `PROMO00022`, `PROMO00070`, `PROMO00242`, `PROMO00059` |
| 11 | `source_updated_at` | Clean `snake_case` | timestamp | 0 (0.00%) | 99,920 | `2025-05-18T05:35:53.424336+00:00`, `2025-07-27T10:09:45.424336+00:00`, `2026-08-26T17:25:26.424336+00:00`, `2026-03-06T17:56:06.424336+00:00` |

#### Candidate Keys & Relationships
- **Primary Key:** `order_line_id` (299,921 unique, 0 nulls)
- **Foreign Keys:** `order_id` -> `orders .csv`, `product_id` -> `products .csv`, `promotion_id` -> `promotions.csv` (nullable)

#### Data Quality Flags for Silver Layer
- `promotion_id` is empty (`""`) in `245,737` rows (`81.93%`) — convert empty strings to `NULL`.
- `discount_amount` is `0` in `119,827` rows (`39.95%`); `line_amount` reconciles cleanly (`quantity * unit_price - discount_amount`) with 0 mismatches.

### 4.5 `bronze/orders .csv`

- **Relative Path:** `bronze/orders .csv`
- **File Size:** 14.31 MB (15,008,978 bytes)
- **Total Rows:** 100,000 | **Column Count:** 14
- **SHA-256:** `bf0075978040e0d7fc4e060f575d54ee2a09b25d51ff87ee969d03643fd09a9a`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `order_id` | Clean `snake_case` | string | 0 (0.00%) | 100,000 | `ORD000000001`, `ORD000000002`, `ORD000000003`, `ORD000000004` |
| 2 | `customer_id` | Clean `snake_case` | string | 12,031 (12.03%) | 24,269 | `CUS0002114`, `CUS0003490`, `CUS0019871`, `CUS0009291` |
| 3 | `store_id` | Clean `snake_case` | string | 0 (0.00%) | 25 | `ST0021`, `ST0011`, `ST0008`, `ST0016` |
| 4 | `order_timestamp` | Clean `snake_case` | timestamp | 0 (0.00%) | 99,920 | `2025-05-18T05:35:53.424336+00:00`, `2025-07-27T10:09:45.424336+00:00`, `2026-08-26T17:25:26.424336+00:00`, `2026-03-06T17:56:06.424336+00:00` |
| 5 | `order_status` | Clean `snake_case` | string | 0 (0.00%) | 3 | `COMPLETED`, `REFUNDED`, `CANCELLED` |
| 6 | `channel` | Clean `snake_case` | string | 0 (0.00%) | 3 | `MOBILE`, `POS`, `WEB` |
| 7 | `currency` | Clean `snake_case` | string | 0 (0.00%) | 1 | `INR` |
| 8 | `subtotal` | Clean `snake_case` | decimal/float | 0 (0.00%) | 74,235 | `1729.77`, `615.13`, `26.45`, `174.96` |
| 9 | `tax_amount` | Clean `snake_case` | decimal/float | 0 (0.00%) | 10,510 | `86.49`, `30.76`, `1.32`, `8.75` |
| 10 | `shipping_amount` | Clean `snake_case` | integer | 0 (0.00%) | 3 | `0`, `40`, `80` |
| 11 | `total_amount` | Clean `snake_case` | decimal/float | 0 (0.00%) | 74,472 | `1816.26`, `645.89`, `27.77`, `183.71` |
| 12 | `promotion_id` | Clean `snake_case` | string | 81,965 (81.97%) | 250 | `PROMO00022`, `PROMO00070`, `PROMO00242`, `PROMO00059` |
| 13 | `source_system` | Clean `snake_case` | string | 0 (0.00%) | 3 | `POS_V1`, `MOBILE_APP`, `WEB_STORE` |
| 14 | `updated_at` | Clean `snake_case` | timestamp | 0 (0.00%) | 99,930 | `2025-05-18T09:12:53.424336+00:00`, `2025-07-27T13:33:45.424336+00:00`, `2026-08-26T17:34:26.424336+00:00`, `2026-03-06T21:38:06.424336+00:00` |

#### Candidate Keys & Relationships
- **Primary Key:** `order_id` (100,000 unique, 0 nulls)
- **Foreign Keys:** `customer_id` -> `customers .csv` (nullable), `store_id` -> `stores.csv`, `promotion_id` -> `promotions.csv` (nullable)

#### Data Quality Flags for Silver Layer
- **Filename Issue:** Trailing space in filename (`orders .csv`).
- **CRITICAL Total Amount Mismatch:** `40,121` rows (`40.12%`, all rows where `shipping_amount > 0`) have `total_amount == subtotal + tax_amount` (shipping excluded from `total_amount`).
- `customer_id` is empty (`""`) in `12,031` rows (`12.03%`) — guest/anonymous orders; convert `""` to `NULL`.
- `promotion_id` is empty (`""`) in `81,965` rows (`81.97%`) — convert `""` to `NULL`.
- `shipping_amount` is integer-only (`0`, `40`, `80`) — cast to `DecimalType(10, 2)` in Silver to match other monetary columns.

### 4.6 `bronze/payments.csv`

- **Relative Path:** `bronze/payments.csv`
- **File Size:** 10.63 MB (11,141,399 bytes)
- **Total Rows:** 100,000 | **Column Count:** 9
- **SHA-256:** `7cf7d2a90d277bbf3019e7a415414f3bf0a9581ea847528d61e289586afdc91c`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `payment_id` | Clean `snake_case` | string | 0 (0.00%) | 100,000 | `PAY000000001`, `PAY000000002`, `PAY000000003`, `PAY000000004` |
| 2 | `order_id` | Clean `snake_case` | string | 0 (0.00%) | 100,000 | `ORD000000001`, `ORD000000002`, `ORD000000003`, `ORD000000004` |
| 3 | `payment_method` | Clean `snake_case` | string | 0 (0.00%) | 5 | `CASH`, `WALLET`, `UPI`, `GIFT_CARD` |
| 4 | `payment_status` | Clean `snake_case` | string | 0 (0.00%) | 3 | `FAILED`, `REFUNDED`, `CAPTURED` |
| 5 | `amount` | Clean `snake_case` | decimal/float | 0 (0.00%) | 74,472 | `1816.26`, `645.89`, `27.77`, `183.71` |
| 6 | `currency` | Clean `snake_case` | string | 0 (0.00%) | 1 | `INR` |
| 7 | `provider` | Clean `snake_case` | string | 0 (0.00%) | 4 | `UPI`, `CASH_REGISTER`, `RAZORPAY`, `STRIPE` |
| 8 | `payment_timestamp` | Clean `snake_case` | timestamp | 0 (0.00%) | 99,920 | `2025-05-18T05:35:53.424336+00:00`, `2025-07-27T10:09:45.424336+00:00`, `2026-08-26T17:25:26.424336+00:00`, `2026-03-06T17:56:06.424336+00:00` |
| 9 | `provider_reference` | Clean `snake_case` | string | 0 (0.00%) | 100,000 | `REF_937197C03EDA`, `REF_544B58C72132`, `REF_0924D0E51AAF`, `REF_8FDFFE575E01` |

#### Candidate Keys & Relationships
- **Primary Key:** `payment_id` (100,000 unique, 0 nulls)
- **Alternate Unique Keys:** `order_id` (100,000 unique, 1:1 with `orders .csv`), `provider_reference` (100,000 unique)
- **Foreign Key:** `order_id` -> `orders .csv`

#### Data Quality Flags for Silver Layer
- `amount` ranges from `0.55` to `3,392.82` (matches `orders .csv.total_amount`, inheriting the excluded `shipping_amount` behavior).
- `payment_timestamp` spans `2024-11-03` to `2026-11-03` in ISO-8601 UTC.
- No nulls, no duplicate keys, no malformed rows.

### 4.7 `bronze/price_changes.csv`

- **Relative Path:** `bronze/price_changes.csv`
- **File Size:** 17.38 KB (17,798 bytes)
- **Total Rows:** 195 | **Column Count:** 7
- **SHA-256:** `a5537ff3a59f7f3040317bb1e90846286a29de04e8eb2a641c03130952acbd98`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `price_change_id` | Clean `snake_case` | string | 0 (0.00%) | 195 | `PC_C47B3E19F57D`, `PC_56503DD57E33`, `PC_9F3B2B66189A`, `PC_B54D1BF6824B` |
| 2 | `product_id` | Clean `snake_case` | string | 0 (0.00%) | 187 | `PRD001248`, `PRD001813`, `PRD001150`, `PRD001771` |
| 3 | `store_id` | Clean `snake_case` | string | 0 (0.00%) | 25 | `ST0024`, `ST0002`, `ST0004`, `ST0019` |
| 4 | `old_price` | Clean `snake_case` | decimal/float | 0 (0.00%) | 187 | `53.18`, `105.78`, `3.3`, `117.56` |
| 5 | `new_price` | Clean `snake_case` | decimal/float | 0 (0.00%) | 193 | `49.52`, `99.73`, `3.0`, `112.92` |
| 6 | `effective_timestamp` | Clean `snake_case` | timestamp | 0 (0.00%) | 195 | `2026-04-29T21:34:44.424336+00:00`, `2026-03-28T06:10:55.424336+00:00`, `2026-04-14T06:07:22.424336+00:00`, `2025-06-05T14:33:42.424336+00:00` |
| 7 | `reason` | Clean `snake_case` | string | 0 (0.00%) | 4 | `PROMOTION`, `MANUAL`, `COST_CHANGE`, `COMPETITOR_MATCH` |

#### Candidate Keys & Relationships
- **Primary Key:** `price_change_id` (195 unique, 0 nulls)
- **Alternate Unique Column:** `effective_timestamp` (195 unique in this sample, though not a reliable PK long-term)
- **Foreign Keys:** `product_id` -> `products .csv`, `store_id` -> `stores.csv`

#### Data Quality Flags for Silver Layer
- Covers `187` of `2,000` products across all `25` stores.
- `old_price` (`1.60`–`149.89`) and `new_price` (`1.32`–`176.30`) are clean decimals with 0 nulls.
- `effective_timestamp` spans `2024-11-07` to `2026-10-19` in ISO-8601 UTC.

### 4.8 `bronze/products .csv`

- **Relative Path:** `bronze/products .csv`
- **File Size:** 254.81 KB (260,929 bytes)
- **Total Rows:** 2,000 | **Column Count:** 13
- **SHA-256:** `d6fb4474bb8b4525b085e82f18c9b79a2b240b65c42cd8a5ecc5f0df918997af`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `product_id` | Clean `snake_case` | string | 0 (0.00%) | 2,000 | `PRD000001`, `PRD000002`, `PRD000003`, `PRD000004` |
| 2 | `sku` | Clean `snake_case` | string | 0 (0.00%) | 2,000 | `SKU-000001`, `SKU-000002`, `SKU-000003`, `SKU-000004` |
| 3 | `product_name` | Clean `snake_case` | string | 0 (0.00%) | 2,000 | `Sourdough Bread #1`, `Arabica Coffee #2`, `Cheddar Cheese #3`, `Sparkling Water #4` |
| 4 | `category` | Clean `snake_case` | string | 0 (0.00%) | 10 | `Dairy`, `Frozen`, `Pantry`, `Grocery` |
| 5 | `brand` | Clean `snake_case` | string | 0 (0.00%) | 80 | `Brand-056`, `Brand-053`, `Brand-065`, `Brand-074` |
| 6 | `supplier_id` | Clean `snake_case` | string | 0 (0.00%) | 300 | `SUP00050`, `SUP00182`, `SUP00109`, `SUP00116` |
| 7 | `unit_cost` | Clean `snake_case` | decimal/float | 0 (0.00%) | 1,776 | `80.88`, `59.08`, `21.86`, `37.31` |
| 8 | `list_price` | Clean `snake_case` | decimal/float | 0 (0.00%) | 1,864 | `124.85`, `84.47`, `53.07`, `55.45` |
| 9 | `currency` | Clean `snake_case` | string | 0 (0.00%) | 1 | `INR` |
| 10 | `tax_rate` | Clean `snake_case` | decimal/float | 0 (0.00%) | 4 | `0.12`, `0`, `0.18`, `0.05` |
| 11 | `unit` | Clean `snake_case` | string | 0 (0.00%) | 4 | `kg`, `each`, `litre`, `pack` |
| 12 | `is_active` | Clean `snake_case` | boolean | 0 (0.00%) | 2 | `true`, `false` |
| 13 | `created_at` | Clean `snake_case` | timestamp | 0 (0.00%) | 1,266 | `2023-06-21T03:56:09.424336+00:00`, `2023-05-24T03:56:09.424336+00:00`, `2024-10-17T03:56:09.424336+00:00`, `2025-09-30T03:56:09.424336+00:00` |

#### Candidate Keys & Relationships
- **Primary Key:** `product_id` (2,000 unique, 0 nulls)
- **Alternate Unique Keys:** `sku` (2,000 unique), `product_name` (2,000 unique)
- **Foreign Key:** `supplier_id` -> `suppliers.csv` (300/300 matched)

#### Data Quality Flags for Silver Layer
- **Filename Issue:** Trailing space in filename (`products .csv`).
- `unit_cost` (`0.25`–`111.30`) is strictly `< list_price` (`0.57`–`149.94`) for all 2,000 products (`0` negative-margin items).
- `tax_rate` has 4 distinct values (`0`, `0.05`, `0.12`, `0.18`), with `509` zero-tax items.
- `currency` is constant (`INR`).

### 4.9 `bronze/promotions.csv`

- **Relative Path:** `bronze/promotions.csv`
- **File Size:** 17.06 KB (17,465 bytes)
- **Total Rows:** 250 | **Column Count:** 8
- **SHA-256:** `abef3ffcfc03f2200b17ad78a98b918431e602ab8cface0b1b002ff04a6d5e07`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `promotion_id` | Clean `snake_case` | string | 0 (0.00%) | 250 | `PROMO00001`, `PROMO00002`, `PROMO00003`, `PROMO00004` |
| 2 | `promotion_name` | Clean `snake_case` | string | 0 (0.00%) | 250 | `Campaign 001`, `Campaign 002`, `Campaign 003`, `Campaign 004` |
| 3 | `promotion_type` | Clean `snake_case` | string | 0 (0.00%) | 3 | `BOGO`, `FIXED`, `PERCENT` |
| 4 | `discount_value` | Clean `snake_case` | integer | 0 (0.00%) | 6 | `25`, `20`, `30`, `10` |
| 5 | `start_date` | Clean `snake_case` | date | 0 (0.00%) | 186 | `2026-04-23`, `2026-06-02`, `2026-06-10`, `2026-08-03` |
| 6 | `end_date` | Clean `snake_case` | date | 0 (0.00%) | 183 | `2026-05-18`, `2026-06-28`, `2026-06-24`, `2026-08-16` |
| 7 | `channel` | Clean `snake_case` | string | 0 (0.00%) | 3 | `MOBILE`, `POS`, `WEB` |
| 8 | `status` | Clean `snake_case` | string | 0 (0.00%) | 3 | `EXPIRED`, `ACTIVE`, `SCHEDULED` |

#### Candidate Keys & Relationships
- **Primary Key:** `promotion_id` (250 unique, 0 nulls)
- **Alternate Unique Column:** `promotion_name` (250 unique, 0 nulls)

#### Data Quality Flags for Silver Layer
- `end_date >= start_date` holds for all 250 promotions (`0` inverted date ranges).
- `discount_value` is integer (`5` to `30`, 6 distinct values) — interpretation depends on `promotion_type` (`PERCENT`, `FIXED`, `BOGO`).

### 4.10 `bronze/returns.csv`

- **Relative Path:** `bronze/returns.csv`
- **File Size:** 1.96 MB (2,051,321 bytes)
- **Total Rows:** 21,028 | **Column Count:** 7
- **SHA-256:** `e7528a2cb21395abaf60c453b5a33bc7397ea755325d1fc9623b19690c709193`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `return_id` | Clean `snake_case` | string | 0 (0.00%) | 21,028 | `RET000000002`, `RET000000006`, `RET000000009`, `RET000000054` |
| 2 | `order_id` | Clean `snake_case` | string | 0 (0.00%) | 21,028 | `ORD000000002`, `ORD000000006`, `ORD000000009`, `ORD000000054` |
| 3 | `customer_id` | Clean `snake_case` | string | 2,542 (12.09%) | 13,173 | `CUS0003490`, `CUS0017089`, `CUS0024263`, `CUS0007267` |
| 4 | `return_timestamp` | Clean `snake_case` | timestamp | 0 (0.00%) | 21,024 | `2025-07-29T10:09:45.424336+00:00`, `2025-02-15T22:02:04.424336+00:00`, `2026-04-10T07:55:47.424336+00:00`, `2025-07-08T11:39:58.424336+00:00` |
| 5 | `reason` | Clean `snake_case` | string | 0 (0.00%) | 5 | `WRONG_ITEM`, `QUALITY`, `CUSTOMER_CHANGED_MIND`, `EXPIRED` |
| 6 | `refund_amount` | Clean `snake_case` | decimal/float | 0 (0.00%) | 19,113 | `375.1`, `931.21`, `205.48`, `391.19` |
| 7 | `return_status` | Clean `snake_case` | string | 0 (0.00%) | 4 | `REQUESTED`, `COMPLETED`, `REJECTED`, `APPROVED` |

#### Candidate Keys & Relationships
- **Primary Key:** `return_id` (21,028 unique, 0 nulls)
- **Alternate Unique Key:** `order_id` (21,028 unique — max 1 return per order)
- **Foreign Keys:** `order_id` -> `orders .csv`, `customer_id` -> `customers .csv` (nullable)

#### Data Quality Flags for Silver Layer
- `customer_id` is empty (`""`) in `2,542` rows (`12.09%`), corresponding to guest orders — convert `""` to `NULL`.
- `refund_amount` ranges from `0.76` to `2,756.46` with 0 nulls.
- `return_timestamp` spans `2024-11-04` to `2026-12-01` in ISO-8601 UTC.

### 4.11 `bronze/stores.csv`

- **Relative Path:** `bronze/stores.csv`
- **File Size:** 2.07 KB (2,119 bytes)
- **Total Rows:** 25 | **Column Count:** 8
- **SHA-256:** `51d4e809cc50ceac0422bfbde313611fa9e3332719865ede7e2ff4f7f6223fbf`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `store_id` | Clean `snake_case` | string | 0 (0.00%) | 25 | `ST0001`, `ST0002`, `ST0003`, `ST0004` |
| 2 | `store_name` | Clean `snake_case` | string | 0 (0.00%) | 25 | `PricePulse Bengaluru 01`, `PricePulse Mumbai 02`, `PricePulse Coimbatore 03`, `PricePulse Mumbai 04` |
| 3 | `city` | Clean `snake_case` | string | 0 (0.00%) | 9 | `Bengaluru`, `Mumbai`, `Coimbatore`, `Dubai` |
| 4 | `country` | Clean `snake_case` | string | 0 (0.00%) | 2 | `IN`, `AE` |
| 5 | `store_type` | Clean `snake_case` | string | 0 (0.00%) | 3 | `SUPERMARKET`, `EXPRESS`, `ONLINE_FULFILLMENT` |
| 6 | `opened_date` | Clean `snake_case` | date | 0 (0.00%) | 25 | `2022-12-08`, `2024-11-14`, `2025-09-07`, `2020-05-09` |
| 7 | `timezone` | Clean `snake_case` | string | 0 (0.00%) | 2 | `Asia/Kolkata`, `Asia/Dubai` |
| 8 | `is_active` | Clean `snake_case` | boolean | 0 (0.00%) | 2 | `true`, `false` |

#### Candidate Keys & Relationships
- **Primary Key:** `store_id` (25 unique, 0 nulls)
- **Alternate Unique Columns:** `store_name` (25 unique), `opened_date` (25 unique)

#### Data Quality Flags for Silver Layer
- Cleanest dimension table: 25 stores across 9 cities and 2 countries (`IN`, `AE`), 0 nulls, consistent `YYYY-MM-DD` dates and IANA timezones (`Asia/Kolkata`, `Asia/Dubai`).

### 4.12 `bronze/suppliers.csv`

- **Relative Path:** `bronze/suppliers.csv`
- **File Size:** 11.83 KB (12,114 bytes)
- **Total Rows:** 300 | **Column Count:** 6
- **SHA-256:** `6878ac477b729e60c837acd533504e514fcb2715fb490373a3f5aab7024d268d`
- **Row Integrity:** 0 malformed rows, 0 exact duplicate rows

| # | Exact Column Name | Standardization Notes | Inferred Type | Null / Empty Count (%) | Distinct Values | Sample Values |
|---:|---|---|---|---:|---:|---|
| 1 | `supplier_id` | Clean `snake_case` | string | 0 (0.00%) | 300 | `SUP00001`, `SUP00002`, `SUP00003`, `SUP00004` |
| 2 | `supplier_name` | Clean `snake_case` | string | 0 (0.00%) | 300 | `Supplier 001`, `Supplier 002`, `Supplier 003`, `Supplier 004` |
| 3 | `country` | Clean `snake_case` | string | 0 (0.00%) | 4 | `SG`, `US`, `AE`, `IN` |
| 4 | `lead_time_days` | Clean `snake_case` | integer | 0 (0.00%) | 45 | `38`, `24`, `6`, `41` |
| 5 | `payment_terms` | Clean `snake_case` | string | 0 (0.00%) | 4 | `NET60`, `NET30`, `NET15`, `NET45` |
| 6 | `active` | rename to `is_active` for consistency | boolean | 0 (0.00%) | 2 | `false`, `true` |

#### Candidate Keys & Relationships
- **Primary Key:** `supplier_id` (300 unique, 0 nulls)
- **Alternate Unique Column:** `supplier_name` (300 unique, 0 nulls)

#### Data Quality Flags for Silver Layer
- **Column Naming Inconsistency:** Uses `active` (boolean) instead of `is_active` used by `customers .csv`, `products .csv`, and `stores.csv`. Standardize to `is_active` in Silver if desired.
- `lead_time_days` ranges from `1` to `45` (0 nulls).
