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
- Week numbering follows project-defined calendar logic, not ISO week numbering.
- Holiday attributes identify recognized US holidays.
