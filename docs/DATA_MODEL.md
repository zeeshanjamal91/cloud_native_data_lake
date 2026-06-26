# Data Model

This document describes the source data entities and the Gold layer star schema. For exportable Mermaid diagrams, see [architecture/gold_star_schema_diagram.md](architecture/gold_star_schema_diagram.md).

---

## Source Data Model

The Olist dataset is a normalized relational structure across multiple CSV files:

```mermaid
erDiagram
    ORDERS ||--o{ ORDER_ITEMS : contains
    ORDERS ||--|| CUSTOMERS : placed_by
    ORDERS ||--o{ ORDER_PAYMENTS : paid_by
    ORDERS ||--o| ORDER_REVIEWS : reviewed_by
    ORDER_ITEMS }o--|| PRODUCTS : includes
    ORDER_ITEMS }o--|| SELLERS : sold_by
    PRODUCTS }o--o| CATEGORY_TRANSLATION : translates

    ORDERS {
        string order_id PK
        string customer_id FK
        string order_status
        timestamp order_purchase_timestamp
    }

    ORDER_ITEMS {
        string order_id FK
        int order_item_id
        string product_id FK
        string seller_id FK
        float price
        float freight_value
    }
```

---

## Silver Layer Tables

Intermediate cleaned tables written by `etl/silver/transform_silver.py`:

| Table | Source | Key transformations |
|-------|--------|---------------------|
| `ORDERS` | `RAW_ORDERS` | Timestamp parsing, status normalization |
| `CUSTOMERS` | `RAW_CUSTOMERS` | Trimmed city/state fields |
| `PRODUCTS` | `RAW_PRODUCTS` + translation | English category names, typo fix |
| `ORDER_ITEMS` | `RAW_ORDER_ITEMS` | Numeric casting |
| `ORDER_PAYMENTS_AGG` | `RAW_ORDER_PAYMENTS` | Sum payments per order |
| `ORDER_REVIEWS` | `RAW_ORDER_REVIEWS` | Review score casting |
| `SELLERS` | `RAW_SELLERS` | Trimmed location fields |

---

## Gold Layer — Star Schema

### Visual layout

```mermaid
flowchart TB
    subgraph GOLD["OLIST_DW.GOLD"]
        FACT["FACT_SALES<br/>112,650 rows"]
        DD["DIM_DATE<br/>634 rows"]
        DC["DIM_CUSTOMER<br/>99,441 rows"]
        DP["DIM_PRODUCT<br/>32,951 rows"]
        DS["DIM_SELLER<br/>3,095 rows"]
    end

    FACT --> DD
    FACT --> DC
    FACT --> DP
    FACT --> DS
```

### Grain

**One row per order line item** — uniquely identified by `order_id` + `order_item_id`.

### FACT_SALES

| Column | Type | Role |
|--------|------|------|
| `date_key` | INT | FK → `DIM_DATE` |
| `customer_key` | INT | FK → `DIM_CUSTOMER` |
| `product_key` | INT | FK → `DIM_PRODUCT` |
| `seller_key` | INT | FK → `DIM_SELLER` |
| `order_id` | VARCHAR | Degenerate dimension |
| `order_item_id` | VARCHAR | Degenerate dimension |
| `price` | FLOAT | Measure — line item price |
| `freight_value` | FLOAT | Measure — shipping |
| `total_payment_value` | FLOAT | Measure — order payment total |
| `payment_count` | INT | Measure — payments per order |
| `review_score` | INT | Measure — customer review (1–5) |

### DIM_DATE

| Column | Description |
|--------|-------------|
| `date_key` | PK — integer `YYYYMMDD` |
| `full_date` | Calendar date |
| `year`, `month`, `quarter` | Time hierarchies |
| `day_of_week` | Day name (e.g. Monday) |

### DIM_CUSTOMER

| Column | Description |
|--------|-------------|
| `customer_key` | PK — surrogate key |
| `customer_id` | Business key |
| `customer_unique_id` | Stable customer identifier |
| `customer_city`, `customer_state` | Geography |
| `customer_zip_code_prefix` | Postal prefix |

### DIM_PRODUCT

| Column | Description |
|--------|-------------|
| `product_key` | PK — surrogate key |
| `product_id` | Business key |
| `product_category_name` | Portuguese category |
| `category_english` | English translation |
| `product_weight_g`, `product_length_cm`, etc. | Physical attributes |

### DIM_SELLER

| Column | Description |
|--------|-------------|
| `seller_key` | PK — surrogate key |
| `seller_id` | Business key |
| `seller_city`, `seller_state` | Geography |
| `seller_zip_code_prefix` | Postal prefix |

---

## Sample Analytical Queries

### Revenue by customer state

```sql
SELECT
    c.customer_state,
    SUM(f.price) AS revenue
FROM GOLD.FACT_SALES f
JOIN GOLD.DIM_CUSTOMER c ON f.customer_key = c.customer_key
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;
```

### Monthly revenue trend

```sql
SELECT
    d.year,
    d.month,
    SUM(f.price) AS revenue
FROM GOLD.FACT_SALES f
JOIN GOLD.DIM_DATE d ON f.date_key = d.date_key
GROUP BY 1, 2
ORDER BY 1, 2;
```

### Top product categories

```sql
SELECT
    p.category_english,
    COUNT(*) AS line_items,
    SUM(f.price) AS revenue
FROM GOLD.FACT_SALES f
JOIN GOLD.DIM_PRODUCT p ON f.product_key = p.product_key
GROUP BY 1
ORDER BY 3 DESC
LIMIT 10;
```

---

## Design Decisions

| Decision | Rationale |
|----------|-----------|
| Surrogate keys on all dimensions | Stable integer joins; isolates BI from source ID changes |
| Payment aggregation in Silver | Prevents double-counting when joining payments to line items |
| Review score on fact table | Simplifies BI; one review per order |
| Skip geolocation dimension | Customer/seller state sufficient; 1M+ rows add complexity |
| VARCHAR in Bronze | Preserves raw data exactly; typing happens in Silver/Gold |

---

## Reference DDL

Programmatic table creation is handled by `etl/gold/build_star_schema.py`. Reference comments are in:

- `sql/gold/ddl_dimensions.sql`
- `sql/gold/ddl_fact.sql`
