# GOLD Schema — Star Schema Diagram
## Database: `OLIST_DW` | Schema: `GOLD`

Copy either diagram below into [Mermaid Live Editor](https://mermaid.live) to export as PNG/SVG for your report and slides.

---

## Diagram 1 — Full ER Diagram (recommended for report)

```mermaid
erDiagram
    FACT_SALES }o--|| DIM_DATE : "date_key"
    FACT_SALES }o--|| DIM_CUSTOMER : "customer_key"
    FACT_SALES }o--|| DIM_PRODUCT : "product_key"
    FACT_SALES }o--|| DIM_SELLER : "seller_key"

    FACT_SALES {
        int date_key FK "→ DIM_DATE"
        int customer_key FK "→ DIM_CUSTOMER"
        int product_key FK "→ DIM_PRODUCT"
        int seller_key FK "→ DIM_SELLER"
        string order_id "degenerate dim"
        string order_item_id "degenerate dim"
        float price "measure"
        float freight_value "measure"
        float total_payment_value "measure (order level)"
        int payment_count "measure"
        int review_score "measure"
    }

    DIM_DATE {
        int date_key PK "YYYYMMDD"
        date full_date
        int year
        int month
        int quarter
        string day_of_week
    }

    DIM_CUSTOMER {
        int customer_key PK
        string customer_id
        string customer_unique_id
        string customer_city
        string customer_state
        string customer_zip_code_prefix
    }

    DIM_PRODUCT {
        int product_key PK
        string product_id
        string product_category_name
        string category_english
        string product_weight_g
        string product_length_cm
        string product_height_cm
        string product_width_cm
    }

    DIM_SELLER {
        int seller_key PK
        string seller_id
        string seller_city
        string seller_state
        string seller_zip_code_prefix
    }
```

**Grain:** `FACT_SALES` = one row per **order line item** (`order_id` + `order_item_id`)  
**Rows:** FACT_SALES 112,650 | DIM_DATE 634 | DIM_CUSTOMER 99,441 | DIM_PRODUCT 32,951 | DIM_SELLER 3,095

---

## Diagram 2 — Classic Star Schema (visual, recommended for slides)

```mermaid
flowchart TB
    subgraph GOLD["OLIST_DW.GOLD — Star Schema"]

        FACT["⬡ FACT_SALES
        ─────────────
        PK/FK date_key
        PK/FK customer_key
        PK/FK product_key
        PK/FK seller_key
        order_id
        order_item_id
        ▸ price
        ▸ freight_value
        ▸ total_payment_value
        ▸ payment_count
        ▸ review_score
        ─────────────
        112,650 rows
        Grain: line item"]

        DIM_DATE["◆ DIM_DATE
        ─────────────
        PK date_key
        full_date
        year, month
        quarter
        day_of_week
        ─────────────
        634 rows"]

        DIM_CUSTOMER["◆ DIM_CUSTOMER
        ─────────────
        PK customer_key
        customer_id
        customer_city
        customer_state
        customer_zip_code_prefix
        ─────────────
        99,441 rows"]

        DIM_PRODUCT["◆ DIM_PRODUCT
        ─────────────
        PK product_key
        product_id
        category_english
        product_category_name
        weight, dimensions
        ─────────────
        32,951 rows"]

        DIM_SELLER["◆ DIM_SELLER
        ─────────────
        PK seller_key
        seller_id
        seller_city
        seller_state
        seller_zip_code_prefix
        ─────────────
        3,095 rows"]
    end

    DIM_DATE -->|"date_key"| FACT
    DIM_CUSTOMER -->|"customer_key"| FACT
    DIM_PRODUCT -->|"product_key"| FACT
    DIM_SELLER -->|"seller_key"| FACT

    style FACT fill:#F9A825,stroke:#E65100,stroke-width:3px,color:#000
    style DIM_DATE fill:#42A5F5,stroke:#1565C0,stroke-width:2px,color:#000
    style DIM_CUSTOMER fill:#42A5F5,stroke:#1565C0,stroke-width:2px,color:#000
    style DIM_PRODUCT fill:#42A5F5,stroke:#1565C0,stroke-width:2px,color:#000
    style DIM_SELLER fill:#42A5F5,stroke:#1565C0,stroke-width:2px,color:#000
```

---

## Diagram 3 — Compact star (single slide)

```mermaid
flowchart LR
    DD[DIM_DATE]
    DC[DIM_CUSTOMER]
    DP[DIM_PRODUCT]
    DS[DIM_SELLER]
    F((FACT_SALES))

    DD --- F
    DC --- F
    DP --- F
    DS --- F

    style F fill:#F9A825,stroke:#333,stroke-width:3px
    style DD fill:#90CAF9,stroke:#333
    style DC fill:#90CAF9,stroke:#333
    style DP fill:#90CAF9,stroke:#333
    style DS fill:#90CAF9,stroke:#333
```

---

## Legend

| Symbol | Meaning |
|--------|---------|
| ◆ / Blue box | Dimension table |
| ⬡ / Yellow box | Fact table |
| PK | Primary key (surrogate key on dimensions) |
| FK | Foreign key in fact → dimension |
| ▸ | Measure (numeric, aggregatable in BI) |
| Degenerate dim | Business key kept in fact (`order_id`, `order_item_id`) |

---

## Sample join query

```sql
SELECT
    dt.year,
    dt.month,
    c.customer_state,
    p.category_english,
    SUM(f.price)          AS revenue,
    SUM(f.freight_value)  AS freight,
    AVG(f.review_score)   AS avg_review
FROM OLIST_DW.GOLD.FACT_SALES f
JOIN OLIST_DW.GOLD.DIM_DATE     dt ON f.date_key     = dt.date_key
JOIN OLIST_DW.GOLD.DIM_CUSTOMER c  ON f.customer_key = c.customer_key
JOIN OLIST_DW.GOLD.DIM_PRODUCT  p  ON f.product_key  = p.product_key
GROUP BY 1, 2, 3, 4
ORDER BY 5 DESC;
```
