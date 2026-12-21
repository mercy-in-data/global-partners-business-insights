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

