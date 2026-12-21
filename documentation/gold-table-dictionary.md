# Gold Layer Data Dictionary

## Table: `date_dim`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `date_dim` |
| **Description** | Shared calendar dimension supporting time-based sales analysis. |
| **Grain** | One row per calendar date. |
| **Primary Key** | `date_key` |
| **Source** | Derived calendar data |
| **Date Coverage** | 2020–2024 |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `date_key` | INT | Unique identifier for the calendar date. |
| `full_date` | DATE | Complete calendar date. |
| `day_of_week` | STRING | Name of the day of the week. |
| `week` | INT | Project-defined calendar week number. |
| `month` | INT | Numeric calendar month (1–12). |
| `month_name` | STRING | Full name of the calendar month. |
| `year` | INT | Calendar year. |
| `is_weekend` | BOOLEAN | Indicates whether the date falls on a weekend. |
| `is_holiday` | BOOLEAN | Indicates whether the date is a recognized US holiday. |
| `holiday_name` | STRING | Name of the recognized holiday; null for non-holidays. |

### Business Rules

- Each calendar date has one record.
- `date_key` identifies each calendar date.

## Table: `daily_sales_trends`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `daily_sales_trends` |
| **Description** | Aggregated daily sales metrics supporting revenue and order trend analysis. |
| **Grain** | One row per calendar date. |
| **Primary Key** | `date` |
| **Source** | Silver `order_items`, `order_item_options` and `date_dim` |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `date` | DATE | Calendar date associated with the sales activity. |
| `total_revenue` | DECIMAL(38,2) | Total revenue generated on the date. |
| `total_orders` | BIGINT | Number of distinct orders recorded on the date. |
| `average_order_value` | DECIMAL(35,2) | Average revenue per order, calculated as total revenue divided by total orders. |

### Business Rules

- Sales metrics are aggregated by calendar date.
- Order counts represent distinct orders, not individual order items.
- Average order value is calculated using total revenue divided by total orders.
- The table supports daily sales trend analysis.
- Week numbering follows project-defined calendar logic, not ISO week numbering.
- Holiday attributes identify recognized US holidays.

## Table: `weekly_sales_trends`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `weekly_sales_trends` |
| **Description** | Aggregated weekly sales metrics supporting revenue and order trend analysis. |
| **Grain** | One row per calendar week. |
| **Composite Key** | `sales_year`, `sales_week` |
| **Source** | Silver `order_items`, `order_item_options` and `date_dim` |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `sales_year` | INT | Calendar year associated with the sales week. |
| `sales_week` | INT | Project-defined calendar week number. |
| `total_revenue` | DECIMAL(38,2) | Total revenue generated during the week. |
| `total_orders` | BIGINT | Number of distinct orders recorded during the week. |
| `average_order_value` | DECIMAL(35,2) | Average revenue per order, calculated as total revenue divided by total orders. |

### Business Rules

- Sales metrics are aggregated by calendar year and week.
- Order counts represent distinct orders, not individual order items.
- Week numbering follows project-defined calendar logic rather than ISO week numbering.
- Average order value is calculated using total revenue divided by total orders.
- The composite key identifies each reporting week.

## Table: `monthly_sales_trends`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `monthly_sales_trends` |
| **Description** | Aggregated monthly sales metrics supporting long-term revenue and order trend analysis. |
| **Grain** | One row per calendar month. |
| **Composite Key** | `sales_year`, `sales_month` |
| **Source** | Silver `order_items` and `order_item_options` |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `sales_year` | INT | Calendar year associated with the sales activity. |
| `sales_month` | INT | Numeric calendar month (1–12). |
| `total_revenue` | DECIMAL(38,2) | Total revenue generated during the month. |
| `total_orders` | BIGINT | Number of distinct orders recorded during the month. |
| `average_order_value` | DECIMAL(35,2) | Average revenue per order, calculated as total revenue divided by total orders. |

### Business Rules

- Sales metrics are aggregated by calendar year and month.
- Order counts represent distinct orders, not individual order items.
- Average order value is calculated using total revenue divided by total orders.
- The composite key identifies each reporting month.

## Table: `customer_analytics`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `customer_analytics` |
| **Description** | Customer-level metrics supporting lifetime value analysis, behavioral segmentation, and churn-risk assessment. |
| **Grain** | One row per customer. |
| **Primary Key** | `user_id` |
| **Source** | Silver `order_items` and `order_item_options` |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `user_id` | STRING | Unique customer identifier. |
| `total_lifetime_spend` | DECIMAL(38,2) | Total customer spend across available transaction history. |
| `clv_segment` | STRING | Customer lifetime value classification: High, Medium, or Low. |
| `recency_days` | INT | Number of days since the customer's most recent purchase. |
| `frequency` | BIGINT | Number of distinct orders placed during the recent 12-month analysis period. |
| `monetary_value` | DECIMAL(38,2) | Total order-item and associated option revenue during the recent 12-month analysis period. |
| `rfm_segment` | STRING | Customer classification based on recency, frequency, and monetary value. |
| `churn_risk_indicator` | STRING | Recency-based classification of potential customer inactivity. |

### Business Rules

- Customers without a valid `user_id` are excluded.
- Development application records (`Alltown Fresh - DEVELOPMENT`) are excluded.
- Lifetime spend reflects all eligible transaction history.
- Frequency and monetary value use an inclusive 12-month period from February 21, 2023, through February 21, 2024.
- Frequency counts distinct orders within this period.
- Monetary value sums order-item revenue and associated option revenue within this period.
- CLV segments are based on customer lifetime spend.
- RFM segments are derived from recency, frequency, and monetary value scores.
- Churn risk is determined using recency and indicates potential inactivity, not confirmed churn.

## Table: `location_analytics`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `location_analytics` |
| **Description** | Location-level sales metrics supporting restaurant performance comparisons. |
| **Grain** | One row per restaurant. |
| **Primary Key** | `restaurant_id` |
| **Source** | Silver `order_items` and `order_item_options` |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `restaurant_id` | STRING | Unique identifier for the restaurant location. |
| `total_revenue` | DECIMAL(38,2) | Total revenue generated by the restaurant across the available transaction history. |
| `total_orders` | BIGINT | Number of distinct orders associated with the restaurant. |
| `average_order_value` | DECIMAL(35,2) | Average revenue per order, calculated as total revenue divided by total orders. |

### Business Rules

- Sales metrics are aggregated by restaurant location.
- Order counts represent distinct orders, not individual order items.
- Revenue includes eligible order-item and associated option revenue.
- Average order value is calculated using total revenue divided by total orders.
- Development application records (`Alltown Fresh - DEVELOPMENT`) are excluded.

## Table: `loyalty_analytics`

| Property | Description |
|---|---|
| **Layer** | Gold |
| **Table Name** | `loyalty_analytics` |
| **Description** | Customer-level purchasing metrics grouped by recorded loyalty status, supporting comparisons of spending and purchasing behavior. |
| **Grain** | One row per customer and recorded loyalty status. |
| **Composite Key** | `user_id`, `loyalty_status` |
| **Source** | Silver `order_items` and `order_item_options` |

### Column Definitions

| Column Name | Data Type | Definition |
|---|---|---|
| `user_id` | STRING | Unique customer identifier. |
| `loyalty_status` | STRING | Recorded purchasing status: Loyalty or Non-Loyalty. |
| `lifetime_value` | DECIMAL(38,2) | Customer revenue associated with the recorded loyalty status. |
| `total_orders` | BIGINT | Number of distinct orders associated with the customer and loyalty status. |
| `average_spend` | DECIMAL(35,2) | Average order spend associated with the customer and loyalty status. |

### Business Rules

- Metrics are aggregated by customer and recorded loyalty status.
- Loyalty status values are `Loyalty` and `Non-Loyalty`.
- A customer may have records under both statuses if purchases were made under each status.
- Lifetime value, order count, and average spend are calculated separately for each recorded status.
- These classifications represent transaction activity, not necessarily a customer's current membership status.
