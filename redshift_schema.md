# PricePulse Redshift Warehouse Schema (`pricepulse_dw.gold`)

- **Database:** `pricepulse_dw`
- **Schema:** `gold` (Galaxy / Fact Constellation Schema)
- **Total User Tables:** 15 (6 Dimensions, 7 batch Facts, 2 POS streaming Facts)
- **Total Rows:** 698,232 in the 13 batch tables (the POS tables grow with each load). Every row count in this file is for the batch rows only: it leaves out the rows that the price sync adds to `gold_fact_price_changes` (`SYNC-`, `UNDO-`) and `gold_fact_competitor` (`WEB-`)

---

## 1. Table Inventory Summary

| # | Table | Kind | Rows | Size (MB) | Primary Key | Unique Key(s) | Dist Style | Sort Key |
|---:|---|---|---:|---:|---|---|---|---|
| 1 | `gold.gold_dim_date` | Dimension | 1,461 | 60 | `date_sk` | `full_date` | `ALL` | `(date_sk)` |
| 2 | `gold.gold_dim_suppliers` | Dimension | 300 | 40 | `supplier_sk` | `supplier_id` | `ALL` | `(supplier_sk)` |
| 3 | `gold.gold_dim_customers` | Dimension | 25,001 | 48 | `customer_sk` | `customer_id` | `ALL` | `(customer_sk)` |
| 4 | `gold.gold_dim_stores` | Dimension | 25 | 48 | `store_sk` | `store_id` | `ALL` | `(store_sk)` |
| 5 | `gold.gold_dim_promotions` | Dimension | 251 | 48 | `promotion_sk` | `promotion_id` | `ALL` | `(promotion_sk)` |
| 6 | `gold.gold_dim_products` | Dimension | 50 | 80 | `product_sk` | `product_id` | `ALL` | `(product_sk)` |
| 7 | `gold.gold_fact_orders` | Fact | 100,000 | 5,888 | `order_id` | — | `KEY(order_id)` | `(order_date, order_date_sk)` |
| 8 | `gold.gold_fact_sales` | Fact | 299,921 | 3,840 | `order_line_id` | — | `KEY(product_sk)` | `(order_date, date_sk)` |
| 9 | `gold.gold_fact_payments` | Fact | 100,000 | 3,584 | `payment_id` | — | `KEY(order_id)` | `(payment_date, date_sk)` |
| 10 | `gold.gold_fact_returns` | Fact | 21,028 | 3,584 | `return_id` | — | `KEY(product_sk)` | `(return_date, date_sk)` |
| 11 | `gold.gold_fact_inventory` | Fact | 50,000 | 3,840 | `snapshot_id` | — | `KEY(product_sk)` | `(snapshot_date, date_sk)` |
| 12 | `gold.gold_fact_competitor` | Fact | 100,000 | 3,584 | `observation_id` | — | `KEY(product_sk)` | `(observation_date, date_sk)` |
| 13 | `gold.gold_fact_price_changes` | Fact | 195 | 2,340 | `price_change_id` | — | `KEY(product_sk)` | `(effective_date, date_sk)` |

---

## 2. Galaxy Schema Relationships (Declared Foreign Keys)

| Child Table | Column | Parent Table | Parent Column | Notes |
|---|---|---|---|---|
| `gold.gold_dim_products` | `supplier_sk` | `gold.gold_dim_suppliers` | `supplier_sk` | 100% matched (50 products → 39 of the 300 suppliers) |
| `gold.gold_fact_orders` | `order_date_sk` | `gold.gold_dim_date` | `date_sk` | Note: named `order_date_sk` (other facts use `date_sk`) |
| `gold.gold_fact_orders` | `customer_sk` | `gold.gold_dim_customers` | `customer_sk` | `-1` = `GUEST` checkout; empty = unknown ID, like every other key |
| `gold.gold_fact_orders` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |
| `gold.gold_fact_orders` | `promotion_sk` | `gold.gold_dim_promotions` | `promotion_sk` | `0` = `NO_PROMO` |
| `gold.gold_fact_sales` | `date_sk` | `gold.gold_dim_date` | `date_sk` | — |
| `gold.gold_fact_sales` | `customer_sk` | `gold.gold_dim_customers` | `customer_sk` | `-1` = `GUEST` |
| `gold.gold_fact_sales` | `product_sk` | `gold.gold_dim_products` | `product_sk` | Also `DISTKEY` |
| `gold.gold_fact_sales` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |
| `gold.gold_fact_sales` | `promotion_sk` | `gold.gold_dim_promotions` | `promotion_sk` | `0` = `NO_PROMO` |
| `gold.gold_fact_payments` | `date_sk` | `gold.gold_dim_date` | `date_sk` | — |
| `gold.gold_fact_payments` | `customer_sk` | `gold.gold_dim_customers` | `customer_sk` | `-1` = `GUEST` |
| `gold.gold_fact_payments` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |
| `gold.gold_fact_returns` | `date_sk` | `gold.gold_dim_date` | `date_sk` | — |
| `gold.gold_fact_returns` | `customer_sk` | `gold.gold_dim_customers` | `customer_sk` | `-1` = `GUEST` |
| `gold.gold_fact_returns` | `product_sk` | `gold.gold_dim_products` | `product_sk` | Also `DISTKEY` |
| `gold.gold_fact_returns` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |
| `gold.gold_fact_inventory` | `date_sk` | `gold.gold_dim_date` | `date_sk` | — |
| `gold.gold_fact_inventory` | `product_sk` | `gold.gold_dim_products` | `product_sk` | Also `DISTKEY` |
| `gold.gold_fact_inventory` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |
| `gold.gold_fact_competitor` | `date_sk` | `gold.gold_dim_date` | `date_sk` | — |
| `gold.gold_fact_competitor` | `product_sk` | `gold.gold_dim_products` | `product_sk` | Also `DISTKEY` |
| `gold.gold_fact_competitor` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |
| `gold.gold_fact_price_changes` | `date_sk` | `gold.gold_dim_date` | `date_sk` | — |
| `gold.gold_fact_price_changes` | `product_sk` | `gold.gold_dim_products` | `product_sk` | Also `DISTKEY` |
| `gold.gold_fact_price_changes` | `store_sk` | `gold.gold_dim_stores` | `store_sk` | — |

---

## 3. Dimension Tables

### 3.1 `gold.gold_dim_date`
- **Rows:** 1,461 (`2024-01-01` to `2027-12-31`) | **Dist:** `ALL` | **Sort:** `(date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `date_sk` | `integer` | `NO` | `raw` | `PRIMARY KEY` |
| 2 | `full_date` | `date` | `NO` | `az64` | `UNIQUE` |
| 3 | `year` | `integer` | `NO` | `az64` | — |
| 4 | `quarter` | `integer` | `NO` | `az64` | — |
| 5 | `month` | `integer` | `NO` | `az64` | — |
| 6 | `month_name` | `character varying(20)` | `NO` | `lzo` | — |
| 7 | `day` | `integer` | `NO` | `az64` | — |
| 8 | `day_of_week` | `integer` | `NO` | `az64` | — |
| 9 | `weekday_name` | `character varying(20)` | `NO` | `lzo` | — |
| 10 | `week_of_year` | `integer` | `NO` | `az64` | — |
| 11 | `year_month` | `character varying(7)` | `NO` | `lzo` | — |
| 12 | `is_weekend` | `boolean` | `NO` | `raw` | — |

### 3.2 `gold.gold_dim_suppliers`
- **Rows:** 300 | **Dist:** `ALL` | **Sort:** `(supplier_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `supplier_sk` | `bigint` | `NO` | `raw` | `PRIMARY KEY` |
| 2 | `supplier_id` | `character varying(32)` | `NO` | `lzo` | `UNIQUE` |
| 3 | `supplier_name` | `character varying(120)` | `YES` | `lzo` | — |
| 4 | `country` | `character varying(10)` | `YES` | `lzo` | — |
| 5 | `lead_time_days` | `integer` | `YES` | `az64` | — |
| 6 | `payment_terms` | `character varying(20)` | `YES` | `lzo` | — |
| 7 | `is_active` | `boolean` | `YES` | `raw` | — |

### 3.3 `gold.gold_dim_customers`
- **Rows:** 25,001 (includes sentinel `customer_sk = -1`, `customer_id = 'GUEST'`) | **Dist:** `ALL` | **Sort:** `(customer_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `customer_sk` | `bigint` | `NO` | `raw` | `PRIMARY KEY` |
| 2 | `customer_id` | `character varying(32)` | `NO` | `lzo` | `UNIQUE` |
| 3 | `customer_name` | `character varying(120)` | `YES` | `lzo` | — |
| 4 | `city` | `character varying(80)` | `YES` | `lzo` | — |
| 5 | `country` | `character varying(10)` | `YES` | `lzo` | — |
| 6 | `customer_segment` | `character varying(40)` | `YES` | `lzo` | — |
| 7 | `loyalty_tier` | `character varying(40)` | `YES` | `lzo` | — |
| 8 | `signup_date` | `date` | `YES` | `az64` | — |
| 9 | `is_active` | `boolean` | `YES` | `raw` | — |

### 3.4 `gold.gold_dim_stores`
- **Rows:** 25 | **Dist:** `ALL` | **Sort:** `(store_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `store_sk` | `bigint` | `NO` | `raw` | `PRIMARY KEY` |
| 2 | `store_id` | `character varying(32)` | `NO` | `lzo` | `UNIQUE` |
| 3 | `store_name` | `character varying(120)` | `YES` | `lzo` | — |
| 4 | `city` | `character varying(80)` | `YES` | `lzo` | — |
| 5 | `country` | `character varying(10)` | `YES` | `lzo` | — |
| 6 | `store_type` | `character varying(40)` | `YES` | `lzo` | — |
| 7 | `opened_date` | `date` | `YES` | `az64` | — |
| 8 | `timezone` | `character varying(50)` | `YES` | `lzo` | — |
| 9 | `is_active` | `boolean` | `YES` | `raw` | — |

### 3.5 `gold.gold_dim_promotions`
- **Rows:** 251 (includes sentinel `promotion_sk = 0`, `promotion_id = 'NO_PROMO'`) | **Dist:** `ALL` | **Sort:** `(promotion_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `promotion_sk` | `bigint` | `NO` | `raw` | `PRIMARY KEY` |
| 2 | `promotion_id` | `character varying(32)` | `NO` | `lzo` | `UNIQUE` |
| 3 | `promotion_name` | `character varying(120)` | `YES` | `lzo` | — |
| 4 | `promotion_type` | `character varying(30)` | `YES` | `lzo` | — |
| 5 | `discount_value` | `numeric(12,2)` | `YES` | `az64` | — |
| 6 | `start_date` | `date` | `YES` | `az64` | — |
| 7 | `end_date` | `date` | `YES` | `az64` | — |
| 8 | `channel` | `character varying(30)` | `YES` | `lzo` | — |
| 9 | `status` | `character varying(30)` | `YES` | `lzo` | — |

### 3.6 `gold.gold_dim_products`
- **Rows:** 50 | **Dist:** `ALL` | **Sort:** `(product_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `product_sk` | `bigint` | `NO` | `raw` | `PRIMARY KEY` |
| 2 | `product_id` | `character varying(32)` | `NO` | `lzo` | `UNIQUE` |
| 3 | `sku` | `character varying(64)` | `YES` | `lzo` | — |
| 4 | `product_name` | `character varying(200)` | `YES` | `lzo` | — |
| 5 | `category` | `character varying(80)` | `YES` | `lzo` | — |
| 6 | `brand` | `character varying(80)` | `YES` | `lzo` | — |
| 7 | `supplier_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_suppliers(supplier_sk)` |
| 8 | `supplier_id` | `character varying(32)` | `YES` | `lzo` | — |
| 9 | `unit_cost` | `numeric(12,2)` | `YES` | `az64` | — |
| 10 | `list_price` | `numeric(12,2)` | `YES` | `az64` | — |
| 11 | `unit_margin` | `numeric(12,2)` | `YES` | `az64` | — |
| 12 | `margin_pct` | `numeric(5,2)` | `YES` | `az64` | — |
| 13 | `tax_rate` | `numeric(5,4)` | `YES` | `az64` | — |
| 14 | `unit` | `character varying(20)` | `YES` | `lzo` | — |
| 15 | `currency` | `character varying(10)` | `YES` | `lzo` | — |
| 16 | `is_active` | `boolean` | `YES` | `raw` | — |
| 17 | `created_at` | `timestamp without time zone` | `YES` | `az64` | — |

---

## 4. Fact Tables

### 4.1 `gold.gold_fact_orders`
- **Rows:** 100,000 | **Dist:** `KEY(order_id)` | **Sort:** `(order_date, order_date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `order_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY`, `DISTKEY` |
| 2 | `order_date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 3 | `customer_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_customers(customer_sk)` |
| 4 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 5 | `promotion_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_promotions(promotion_sk)` |
| 6 | `customer_id` | `character varying(32)` | `YES` | `lzo` | — |
| 7 | `store_id` | `character varying(32)` | `YES` | `lzo` | — |
| 8 | `promotion_id` | `character varying(32)` | `YES` | `lzo` | — |
| 9 | `order_timestamp` | `timestamp without time zone` | `YES` | `az64` | — |
| 10 | `order_status` | `character varying(30)` | `YES` | `lzo` | — |
| 11 | `channel` | `character varying(30)` | `YES` | `lzo` | — |
| 12 | `currency` | `character varying(10)` | `YES` | `lzo` | — |
| 13 | `subtotal` | `numeric(12,2)` | `YES` | `az64` | — |
| 14 | `tax_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 15 | `shipping_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 16 | `total_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 17 | `recalculated_total_with_shipping` | `numeric(12,2)` | `YES` | `az64` | — |
| 18 | `has_shipping_variance` | `boolean` | `YES` | `raw` | — |
| 19 | `is_guest_checkout` | `boolean` | `YES` | `raw` | — |
| 20 | `order_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

### 4.2 `gold.gold_fact_sales`
- **Rows:** 299,921 | **Dist:** `KEY(product_sk)` | **Sort:** `(order_date, date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `order_line_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY` |
| 2 | `order_id` | `character varying(64)` | `YES` | `lzo` | — |
| 3 | `date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 4 | `customer_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_customers(customer_sk)` |
| 5 | `product_sk` | `bigint` | `YES` | `az64` | `DISTKEY`, `FK → gold.gold_dim_products(product_sk)` |
| 6 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 7 | `promotion_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_promotions(promotion_sk)` |
| 8 | `quantity` | `integer` | `YES` | `az64` | — |
| 9 | `unit_price` | `numeric(12,2)` | `YES` | `az64` | — |
| 10 | `discount_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 11 | `line_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 12 | `order_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

### 4.3 `gold.gold_fact_payments`
- **Rows:** 100,000 | **Dist:** `KEY(order_id)` | **Sort:** `(payment_date, date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `payment_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY` |
| 2 | `order_id` | `character varying(64)` | `YES` | `lzo` | `DISTKEY` |
| 3 | `date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 4 | `customer_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_customers(customer_sk)` |
| 5 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 6 | `payment_method` | `character varying(30)` | `YES` | `lzo` | — |
| 7 | `payment_status` | `character varying(30)` | `YES` | `lzo` | — |
| 8 | `provider` | `character varying(40)` | `YES` | `lzo` | — |
| 9 | `payment_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 10 | `payment_timestamp` | `timestamp without time zone` | `YES` | `az64` | — |
| 11 | `payment_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

### 4.4 `gold.gold_fact_returns`
- **Rows:** 21,028 | **Dist:** `KEY(product_sk)` | **Sort:** `(return_date, date_sk)`
- `product_sk` is `NULL` when the order had several products, because the source does not say which one was returned.

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `return_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY` |
| 2 | `order_id` | `character varying(64)` | `YES` | `lzo` | — |
| 3 | `date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 4 | `customer_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_customers(customer_sk)` |
| 5 | `product_sk` | `bigint` | `YES` | `az64` | `DISTKEY`, `FK → gold.gold_dim_products(product_sk)` |
| 6 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 7 | `return_status` | `character varying(30)` | `YES` | `lzo` | — |
| 8 | `reason` | `character varying(80)` | `YES` | `lzo` | — |
| 9 | `refund_amount` | `numeric(12,2)` | `YES` | `az64` | — |
| 10 | `return_timestamp` | `timestamp without time zone` | `YES` | `az64` | — |
| 11 | `return_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

### 4.5 `gold.gold_fact_inventory`
- **Rows:** 50,000 | **Dist:** `KEY(product_sk)` | **Sort:** `(snapshot_date, date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `snapshot_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY` |
| 2 | `date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 3 | `product_sk` | `bigint` | `YES` | `az64` | `DISTKEY`, `FK → gold.gold_dim_products(product_sk)` |
| 4 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 5 | `snapshot_timestamp` | `timestamp without time zone` | `YES` | `az64` | — |
| 6 | `on_hand_qty` | `integer` | `YES` | `az64` | — |
| 7 | `reserved_qty` | `integer` | `YES` | `az64` | — |
| 8 | `stock_quantity` | `integer` | `YES` | `az64` | — |
| 9 | `reorder_point` | `integer` | `YES` | `az64` | — |
| 10 | `has_negative_available` | `boolean` | `YES` | `raw` | — |
| 11 | `is_low_stock` | `boolean` | `YES` | `raw` | — |
| 12 | `snapshot_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

### 4.6 `gold.gold_fact_competitor`
- **Rows:** 100,000 | **Dist:** `KEY(product_sk)` | **Sort:** `(observation_date, date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `observation_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY` |
| 2 | `date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 3 | `product_sk` | `bigint` | `YES` | `az64` | `DISTKEY`, `FK → gold.gold_dim_products(product_sk)` |
| 4 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 5 | `competitor_id` | `character varying(32)` | `YES` | `lzo` | — |
| 6 | `competitor_name` | `character varying(80)` | `YES` | `lzo` | — |
| 7 | `availability` | `character varying(30)` | `YES` | `lzo` | — |
| 8 | `source` | `character varying(30)` | `YES` | `lzo` | — |
| 9 | `competitor_price` | `numeric(12,2)` | `YES` | `az64` | — |
| 10 | `observed_at` | `timestamp without time zone` | `YES` | `az64` | — |
| 11 | `observation_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

### 4.7 `gold.gold_fact_price_changes`
- **Rows:** 195 | **Dist:** `KEY(product_sk)` | **Sort:** `(effective_date, date_sk)`

| # | Column | Type | Nullable | Encoding | Key / Constraint |
|---:|---|---|---|---|---|
| 1 | `price_change_id` | `character varying(64)` | `NO` | `lzo` | `PRIMARY KEY` |
| 2 | `date_sk` | `integer` | `YES` | `raw` | `FK → gold.gold_dim_date(date_sk)` |
| 3 | `product_sk` | `bigint` | `YES` | `az64` | `DISTKEY`, `FK → gold.gold_dim_products(product_sk)` |
| 4 | `store_sk` | `bigint` | `YES` | `az64` | `FK → gold.gold_dim_stores(store_sk)` |
| 5 | `reason` | `character varying(50)` | `YES` | `lzo` | — |
| 6 | `old_price` | `numeric(12,2)` | `YES` | `az64` | — |
| 7 | `new_price` | `numeric(12,2)` | `YES` | `az64` | — |
| 8 | `price_delta` | `numeric(12,2)` | `YES` | `az64` | — |
| 9 | `effective_timestamp` | `timestamp without time zone` | `YES` | `az64` | — |
| 10 | `effective_date` | `date` | `YES` | `raw` | `SORTKEY(1)` |

---

## 5. Exact Redshift DDLs (`SHOW TABLE`)

```sql
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE gold.gold_dim_date (
    date_sk integer NOT NULL ENCODE raw,
    full_date date NOT NULL ENCODE az64,
    year integer NOT NULL ENCODE az64,
    quarter integer NOT NULL ENCODE az64,
    month integer NOT NULL ENCODE az64,
    month_name character varying(20) NOT NULL ENCODE lzo COLLATE case_sensitive,
    day integer NOT NULL ENCODE az64,
    day_of_week integer NOT NULL ENCODE az64,
    weekday_name character varying(20) NOT NULL ENCODE lzo COLLATE case_sensitive,
    week_of_year integer NOT NULL ENCODE az64,
    year_month character varying(7) NOT NULL ENCODE lzo COLLATE case_sensitive,
    is_weekend boolean NOT NULL ENCODE raw,
    PRIMARY KEY (date_sk),
    UNIQUE (full_date)
)
DISTSTYLE ALL
SORTKEY ( date_sk );

CREATE TABLE gold.gold_dim_suppliers (
    supplier_sk bigint NOT NULL ENCODE raw,
    supplier_id character varying(32) NOT NULL ENCODE lzo COLLATE case_sensitive,
    supplier_name character varying(120) ENCODE lzo COLLATE case_sensitive,
    country character varying(10) ENCODE lzo COLLATE case_sensitive,
    lead_time_days integer ENCODE az64,
    payment_terms character varying(20) ENCODE lzo COLLATE case_sensitive,
    is_active boolean ENCODE raw,
    PRIMARY KEY (supplier_sk),
    UNIQUE (supplier_id)
)
DISTSTYLE ALL
SORTKEY ( supplier_sk );

CREATE TABLE gold.gold_dim_customers (
    customer_sk bigint NOT NULL ENCODE raw,
    customer_id character varying(32) NOT NULL ENCODE lzo COLLATE case_sensitive,
    customer_name character varying(120) ENCODE lzo COLLATE case_sensitive,
    city character varying(80) ENCODE lzo COLLATE case_sensitive,
    country character varying(10) ENCODE lzo COLLATE case_sensitive,
    customer_segment character varying(40) ENCODE lzo COLLATE case_sensitive,
    loyalty_tier character varying(40) ENCODE lzo COLLATE case_sensitive,
    signup_date date ENCODE az64,
    is_active boolean ENCODE raw,
    PRIMARY KEY (customer_sk),
    UNIQUE (customer_id)
)
DISTSTYLE ALL
SORTKEY ( customer_sk );

CREATE TABLE gold.gold_dim_stores (
    store_sk bigint NOT NULL ENCODE raw,
    store_id character varying(32) NOT NULL ENCODE lzo COLLATE case_sensitive,
    store_name character varying(120) ENCODE lzo COLLATE case_sensitive,
    city character varying(80) ENCODE lzo COLLATE case_sensitive,
    country character varying(10) ENCODE lzo COLLATE case_sensitive,
    store_type character varying(40) ENCODE lzo COLLATE case_sensitive,
    opened_date date ENCODE az64,
    timezone character varying(50) ENCODE lzo COLLATE case_sensitive,
    is_active boolean ENCODE raw,
    PRIMARY KEY (store_sk),
    UNIQUE (store_id)
)
DISTSTYLE ALL
SORTKEY ( store_sk );

CREATE TABLE gold.gold_dim_promotions (
    promotion_sk bigint NOT NULL ENCODE raw,
    promotion_id character varying(32) NOT NULL ENCODE lzo COLLATE case_sensitive,
    promotion_name character varying(120) ENCODE lzo COLLATE case_sensitive,
    promotion_type character varying(30) ENCODE lzo COLLATE case_sensitive,
    discount_value numeric(12,2) ENCODE az64,
    start_date date ENCODE az64,
    end_date date ENCODE az64,
    channel character varying(30) ENCODE lzo COLLATE case_sensitive,
    status character varying(30) ENCODE lzo COLLATE case_sensitive,
    PRIMARY KEY (promotion_sk),
    UNIQUE (promotion_id)
)
DISTSTYLE ALL
SORTKEY ( promotion_sk );

CREATE TABLE gold.gold_dim_products (
    product_sk bigint NOT NULL ENCODE raw,
    product_id character varying(32) NOT NULL ENCODE lzo COLLATE case_sensitive,
    sku character varying(64) ENCODE lzo COLLATE case_sensitive,
    product_name character varying(200) ENCODE lzo COLLATE case_sensitive,
    category character varying(80) ENCODE lzo COLLATE case_sensitive,
    brand character varying(80) ENCODE lzo COLLATE case_sensitive,
    supplier_sk bigint ENCODE az64,
    supplier_id character varying(32) ENCODE lzo COLLATE case_sensitive,
    unit_cost numeric(12,2) ENCODE az64,
    list_price numeric(12,2) ENCODE az64,
    unit_margin numeric(12,2) ENCODE az64,
    margin_pct numeric(5,2) ENCODE az64,
    tax_rate numeric(5,4) ENCODE az64,
    unit character varying(20) ENCODE lzo COLLATE case_sensitive,
    currency character varying(10) ENCODE lzo COLLATE case_sensitive,
    is_active boolean ENCODE raw,
    created_at timestamp without time zone ENCODE az64,
    PRIMARY KEY (product_sk),
    UNIQUE (product_id),
    FOREIGN KEY (supplier_sk) REFERENCES gold.gold_dim_suppliers(supplier_sk)
)
DISTSTYLE ALL
SORTKEY ( product_sk );

CREATE TABLE gold.gold_fact_orders (
    order_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive distkey,
    order_date_sk integer ENCODE raw,
    customer_sk bigint ENCODE az64,
    store_sk bigint ENCODE az64,
    promotion_sk bigint ENCODE az64,
    customer_id character varying(32) ENCODE lzo COLLATE case_sensitive,
    store_id character varying(32) ENCODE lzo COLLATE case_sensitive,
    promotion_id character varying(32) ENCODE lzo COLLATE case_sensitive,
    order_timestamp timestamp without time zone ENCODE az64,
    order_status character varying(30) ENCODE lzo COLLATE case_sensitive,
    channel character varying(30) ENCODE lzo COLLATE case_sensitive,
    currency character varying(10) ENCODE lzo COLLATE case_sensitive,
    subtotal numeric(12,2) ENCODE az64,
    tax_amount numeric(12,2) ENCODE az64,
    shipping_amount numeric(12,2) ENCODE az64,
    total_amount numeric(12,2) ENCODE az64,
    recalculated_total_with_shipping numeric(12,2) ENCODE az64,
    has_shipping_variance boolean ENCODE raw,
    is_guest_checkout boolean ENCODE raw,
    order_date date ENCODE raw,
    PRIMARY KEY (order_id),
    FOREIGN KEY (order_date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (customer_sk) REFERENCES gold.gold_dim_customers(customer_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk),
    FOREIGN KEY (promotion_sk) REFERENCES gold.gold_dim_promotions(promotion_sk)
)
DISTSTYLE KEY
SORTKEY ( order_date, order_date_sk );

CREATE TABLE gold.gold_fact_sales (
    order_line_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive,
    order_id character varying(64) ENCODE lzo COLLATE case_sensitive,
    date_sk integer ENCODE raw,
    customer_sk bigint ENCODE az64,
    product_sk bigint ENCODE az64 distkey,
    store_sk bigint ENCODE az64,
    promotion_sk bigint ENCODE az64,
    quantity integer ENCODE az64,
    unit_price numeric(12,2) ENCODE az64,
    discount_amount numeric(12,2) ENCODE az64,
    line_amount numeric(12,2) ENCODE az64,
    order_date date ENCODE raw,
    PRIMARY KEY (order_line_id),
    FOREIGN KEY (date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (customer_sk) REFERENCES gold.gold_dim_customers(customer_sk),
    FOREIGN KEY (product_sk) REFERENCES gold.gold_dim_products(product_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk),
    FOREIGN KEY (promotion_sk) REFERENCES gold.gold_dim_promotions(promotion_sk)
)
DISTSTYLE KEY
SORTKEY ( order_date, date_sk );

CREATE TABLE gold.gold_fact_payments (
    payment_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive,
    order_id character varying(64) ENCODE lzo COLLATE case_sensitive distkey,
    date_sk integer ENCODE raw,
    customer_sk bigint ENCODE az64,
    store_sk bigint ENCODE az64,
    payment_method character varying(30) ENCODE lzo COLLATE case_sensitive,
    payment_status character varying(30) ENCODE lzo COLLATE case_sensitive,
    provider character varying(40) ENCODE lzo COLLATE case_sensitive,
    payment_amount numeric(12,2) ENCODE az64,
    payment_timestamp timestamp without time zone ENCODE az64,
    payment_date date ENCODE raw,
    PRIMARY KEY (payment_id),
    FOREIGN KEY (date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (customer_sk) REFERENCES gold.gold_dim_customers(customer_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk)
)
DISTSTYLE KEY
SORTKEY ( payment_date, date_sk );

CREATE TABLE gold.gold_fact_returns (
    return_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive,
    order_id character varying(64) ENCODE lzo COLLATE case_sensitive,
    date_sk integer ENCODE raw,
    customer_sk bigint ENCODE az64,
    product_sk bigint ENCODE az64 distkey,
    store_sk bigint ENCODE az64,
    return_status character varying(30) ENCODE lzo COLLATE case_sensitive,
    reason character varying(80) ENCODE lzo COLLATE case_sensitive,
    refund_amount numeric(12,2) ENCODE az64,
    return_timestamp timestamp without time zone ENCODE az64,
    return_date date ENCODE raw,
    PRIMARY KEY (return_id),
    FOREIGN KEY (date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (customer_sk) REFERENCES gold.gold_dim_customers(customer_sk),
    FOREIGN KEY (product_sk) REFERENCES gold.gold_dim_products(product_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk)
)
DISTSTYLE KEY
SORTKEY ( return_date, date_sk );

CREATE TABLE gold.gold_fact_inventory (
    snapshot_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive,
    date_sk integer ENCODE raw,
    product_sk bigint ENCODE az64 distkey,
    store_sk bigint ENCODE az64,
    snapshot_timestamp timestamp without time zone ENCODE az64,
    on_hand_qty integer ENCODE az64,
    reserved_qty integer ENCODE az64,
    stock_quantity integer ENCODE az64,
    reorder_point integer ENCODE az64,
    has_negative_available boolean ENCODE raw,
    is_low_stock boolean ENCODE raw,
    snapshot_date date ENCODE raw,
    PRIMARY KEY (snapshot_id),
    FOREIGN KEY (date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (product_sk) REFERENCES gold.gold_dim_products(product_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk)
)
DISTSTYLE KEY
SORTKEY ( snapshot_date, date_sk );

CREATE TABLE gold.gold_fact_competitor (
    observation_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive,
    date_sk integer ENCODE raw,
    product_sk bigint ENCODE az64 distkey,
    store_sk bigint ENCODE az64,
    competitor_id character varying(32) ENCODE lzo COLLATE case_sensitive,
    competitor_name character varying(80) ENCODE lzo COLLATE case_sensitive,
    availability character varying(30) ENCODE lzo COLLATE case_sensitive,
    source character varying(30) ENCODE lzo COLLATE case_sensitive,
    competitor_price numeric(12,2) ENCODE az64,
    observed_at timestamp without time zone ENCODE az64,
    observation_date date ENCODE raw,
    PRIMARY KEY (observation_id),
    FOREIGN KEY (date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (product_sk) REFERENCES gold.gold_dim_products(product_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk)
)
DISTSTYLE KEY
SORTKEY ( observation_date, date_sk );

CREATE TABLE gold.gold_fact_price_changes (
    price_change_id character varying(64) NOT NULL ENCODE lzo COLLATE case_sensitive,
    date_sk integer ENCODE raw,
    product_sk bigint ENCODE az64 distkey,
    store_sk bigint ENCODE az64,
    reason character varying(50) ENCODE lzo COLLATE case_sensitive,
    old_price numeric(12,2) ENCODE az64,
    new_price numeric(12,2) ENCODE az64,
    price_delta numeric(12,2) ENCODE az64,
    effective_timestamp timestamp without time zone ENCODE az64,
    effective_date date ENCODE raw,
    PRIMARY KEY (price_change_id),
    FOREIGN KEY (date_sk) REFERENCES gold.gold_dim_date(date_sk),
    FOREIGN KEY (product_sk) REFERENCES gold.gold_dim_products(product_sk),
    FOREIGN KEY (store_sk) REFERENCES gold.gold_dim_stores(store_sk)
)
DISTSTYLE KEY
SORTKEY ( effective_date, date_sk );
```

---

## 6. POS Streaming Tables

Loaded by the Lambda in `lambda_functions/pricepulse-pos-loader/`. The table inventory, relationships and DDLs above cover only the 13 batch tables.

### 6.1 `gold.gold_fact_pos_bills`
- **Merge key used by the loader:** `event_id`

| # | Column | Type | Nullable |
|---:|---|---|---|
| 1 | `event_id` | `varchar(64)` | `NO` |
| 2 | `invoice_id` | `varchar(64)` | `YES` |
| 3 | `store_id` | `varchar(32)` | `YES` |
| 4 | `store_sk` | `bigint` | `YES` |
| 5 | `date_sk` | `integer` | `YES` |
| 6 | `event_ts` | `timestamp` | `YES` |
| 7 | `payment_mode` | `varchar(30)` | `YES` |
| 8 | `payment_status` | `varchar(30)` | `YES` |
| 9 | `line_count` | `integer` | `YES` |
| 10 | `item_count` | `integer` | `YES` |
| 11 | `subtotal_amt` | `numeric(12,2)` | `YES` |
| 12 | `discount_pct` | `numeric(5,2)` | `YES` |
| 13 | `discount_amt` | `numeric(12,2)` | `YES` |
| 14 | `taxable_amt` | `numeric(12,2)` | `YES` |
| 15 | `gst_amt` | `numeric(12,2)` | `YES` |
| 16 | `round_off_amt` | `numeric(12,2)` | `YES` |
| 17 | `total_amt` | `numeric(12,2)` | `YES` |
| 18 | `ingested_at` | `timestamp` | `YES` |
| 19 | `bill_date` | `date` | `YES` |

### 6.2 `gold.gold_fact_pos_bill_lines`
- **Merge key used by the loader:** `bill_line_id`

| # | Column | Type | Nullable |
|---:|---|---|---|
| 1 | `bill_line_id` | `varchar(80)` | `NO` |
| 2 | `event_id` | `varchar(64)` | `YES` |
| 3 | `invoice_id` | `varchar(64)` | `YES` |
| 4 | `store_id` | `varchar(32)` | `YES` |
| 5 | `store_sk` | `bigint` | `YES` |
| 6 | `product_id` | `varchar(32)` | `YES` |
| 7 | `product_sk` | `bigint` | `YES` |
| 8 | `date_sk` | `integer` | `YES` |
| 9 | `line_item_seq` | `integer` | `YES` |
| 10 | `qty` | `integer` | `YES` |
| 11 | `unit_price` | `numeric(12,2)` | `YES` |
| 12 | `unit_cost` | `numeric(12,2)` | `YES` |
| 13 | `line_subtotal_amt` | `numeric(12,2)` | `YES` |
| 14 | `line_discount_amt` | `numeric(12,2)` | `YES` |
| 15 | `line_taxable_amt` | `numeric(12,2)` | `YES` |
| 16 | `line_gst_amt` | `numeric(12,2)` | `YES` |
| 17 | `line_net_amt` | `numeric(12,2)` | `YES` |
| 18 | `stock_after_sale` | `integer` | `YES` |
| 19 | `bill_date` | `date` | `YES` |
