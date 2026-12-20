import streamlit as st
from data.data_loader import load_gold_table
import pandas as pd
import plotly.express as px

# Page configuration
st.set_page_config(
    page_title="Global Partners Analytics",
    page_icon="",
    layout="wide"
)

# Custom Dashboard Styling
st.markdown("""
    <style>
    /* KPI Cards */
    [data-testid="stMetric"] {
        background: linear-gradient(135deg, #123B63, #087F8C);
        padding: 22px 20px;
        border-radius: 14px;
        box-shadow: 0 4px 12px rgba(15, 40, 70, 0.18);
        border-bottom: 4px solid #00C2B8;
    }

    /* KPI Labels */
    [data-testid="stMetricLabel"] {
        color: #D5F3F2 !important;
        font-size: 15px !important;
        font-weight: 600 !important;
    }

    /* KPI Values */
    [data-testid="stMetricValue"] {
        color: #FFFFFF !important;
        font-size: 30px !important;
        font-weight: 700 !important;
    }

    /* Custom Subheader Styling */
    .custom-subheader {
        border-left: 5px solid #EA580C;
        padding-left: 12px;
        margin-top: 24px;
        margin-bottom: 16px;
        color: #211638;
        font-size: 28px;
        font-weight: 700;
        line-height: 1.4;
    }
    </style>
""", unsafe_allow_html=True)

# Dashboard title
st.title("Global Partners Analytics")

st.write(
    "An overview of sales performance, customer behavior, "
    "restaurant performance, and loyalty program activity."
)


# Load Gold tables
daily_sales_df = load_gold_table("daily_sales_trends")
weekly_sales_df = load_gold_table("weekly_sales_trends")
monthly_sales_df = load_gold_table("monthly_sales_trends")
customer_df = load_gold_table("customer_analytics")
location_df = load_gold_table("location_analytics")
loyalty_df = load_gold_table("loyalty_analytics")
date_df = load_gold_table("date_dim")

# --------------------------------------------------
# SALES PERFORMANCE KPIs
# --------------------------------------------------
st.markdown(
    '<div class="custom-subheader">Sales Performance</div>',
    unsafe_allow_html=True
)

total_revenue = daily_sales_df["total_revenue"].sum()
total_orders = daily_sales_df["total_orders"].sum()

average_order_value = (
    total_revenue / total_orders
    if total_orders > 0
    else 0
)

total_customers = customer_df["user_id"].nunique()

col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric(
        label="Total Revenue",
        value=f"${total_revenue:,.2f}"
    )

with col2:
    st.metric(
        label="Total Orders",
        value=f"{total_orders:,.0f}"
    )

with col3:
    st.metric(
        label="Average Order Value",
        value=f"${average_order_value:,.2f}"
    )

with col4:
    st.metric(
        label="Customers",
        value=f"{total_customers:,}"
    )

# --------------------------------------------------
# REVENUE TRENDS
# --------------------------------------------------
st.markdown(
    '<div class="custom-subheader">Revenue Trends</div>',
    unsafe_allow_html=True
)
# Prepare Daily Sales Data
daily_sales_df["date"] = pd.to_datetime(daily_sales_df["date"])

# Identify The Most Recent 12-Month Period
latest_date = daily_sales_df["date"].max()
start_date = latest_date - pd.DateOffset(years=1)

# Filter Daily Sales
recent_daily_sales_df = daily_sales_df[
    (daily_sales_df["date"] >= start_date)
    & (daily_sales_df["date"] <= latest_date)
].sort_values("date")

# Prepare Date Dimension Week Mapping
date_df["full_date"] = pd.to_datetime(date_df["full_date"])

weekly_dates_df = (
    date_df.groupby(["year", "week"], as_index=False)
    .agg(week_date=("full_date", "min"))
)

# Match Weekly Sales To Calendar Dates
weekly_sales_df = weekly_sales_df.merge(
    weekly_dates_df,
    left_on=["sales_year", "sales_week"],
    right_on=["year", "week"],
    how="left"
)

# Identify The Most Recent 12-Month Period
latest_week = weekly_sales_df["week_date"].max()
start_date = latest_week - pd.DateOffset(years=1)

# Filter And Sort Weekly Sales
recent_weekly_sales_df = weekly_sales_df[
    (weekly_sales_df["week_date"] >= start_date)
    & (weekly_sales_df["week_date"] <= latest_week)
].sort_values("week_date")

# Prepare Monthly Sales Data
monthly_sales_df["month_date"] = pd.to_datetime(
    monthly_sales_df["sales_year"].astype(str)
    + "-"
    + monthly_sales_df["sales_month"].astype(str)
    + "-01"
)

# Sort Monthly Sales
monthly_sales_df = monthly_sales_df.sort_values("month_date")

# Daily And Weekly Revenue Charts
col1, col2 = st.columns(2)

with col1:
    # Daily Revenue Chart
    daily_fig = px.line(
        recent_daily_sales_df,
        x="date",
        y="total_revenue",
        title="Daily Revenue",
        labels={
            "date": "Date",
            "total_revenue": "Revenue ($)"
        },
        hover_data={
            "total_revenue": ":$,.2f"
        },
        color_discrete_sequence=["#EA580C"]
    )

    daily_fig.update_layout(
        height=400,
        margin=dict(l=10, r=10, t=60, b=20),
        yaxis_tickprefix="$",
        yaxis_tickformat=",.0f",
        hovermode="x unified"
    )

    st.plotly_chart(
        daily_fig,
        use_container_width=True
    )


with col2:
    # Weekly Revenue Chart
    weekly_fig = px.line(
        recent_weekly_sales_df,
        x="week_date",
        y="total_revenue",
        markers=True,
        title="Weekly Revenue",
        labels={
            "week_date": "Week",
            "total_revenue": "Revenue ($)"
        },
        hover_data={
            "total_revenue": ":$,.2f"
        },
        color_discrete_sequence=["#F97316"]
    )

    weekly_fig.update_layout(
        height=400,
        margin=dict(l=10, r=10, t=60, b=20),
        yaxis_tickprefix="$",
        yaxis_tickformat=",.0f",
        hovermode="x unified"
    )

    st.plotly_chart(
        weekly_fig,
        use_container_width=True
    )


# Monthly Revenue Chart
monthly_fig = px.line(
    monthly_sales_df,
    x="month_date",
    y="total_revenue",
    markers=True,
    title="Monthly Revenue",
    labels={
        "month_date": "Month",
        "total_revenue": "Revenue ($)"
    },
    hover_data={
        "total_revenue": ":$,.2f"
    },
    color_discrete_sequence=["#EA580C"]
)

monthly_fig.update_layout(
    height=400,
    margin=dict(l=20, r=20, t=60, b=20),
    yaxis_tickprefix="$",
    yaxis_tickformat=",.0f",
    hovermode="x unified"
)

st.plotly_chart(
    monthly_fig,
    use_container_width=True
)

# --------------------------------------------------
# CUSTOMER ANALYTICS
# --------------------------------------------------

# CUSTOMER OVERVIEW
st.markdown(
    '<div class="custom-subheader">Customer Overview</div>',
    unsafe_allow_html=True
)

# Calculate Customer Metrics
average_lifetime_spend = customer_df["total_lifetime_spend"].mean()
average_frequency = customer_df["frequency"].mean()
average_recency = customer_df["recency_days"].mean()
average_monetary_value = customer_df["monetary_value"].mean()

# Display Customer KPIs
col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric(
        label="Average Lifetime Spend",
        value=f"${average_lifetime_spend:,.2f}"
    )

with col2:
    st.metric(
        label="Average Purchase Frequency",
        value=f"{average_frequency:,.1f}"
    )

with col3:
    st.metric(
        label="Average Recency",
        value=f"{average_recency:,.1f} Days"
    )

with col4:
    st.metric(
        label="Average Monetary Value",
        value=f"${average_monetary_value:,.2f}"
    )


# CUSTOMER SEGMENTATION
st.markdown(
    '<div class="custom-subheader">Customer Segmentation</div>',
    unsafe_allow_html=True
)

# CLV And RFM Segment Distributions
col1, col2 = st.columns(2)

with col1:
    # CLV Segment Distribution
    clv_counts = customer_df["clv_segment"].value_counts().reset_index()
    clv_counts.columns = ["clv_segment", "customer_count"]

    clv_fig = px.bar(
        clv_counts,
        x="clv_segment",
        y="customer_count",
        title="Customers By Lifetime Value",
        labels={
            "clv_segment": "CLV Segment",
            "customer_count": "Customers"
        },
        text="customer_count",
        color_discrete_sequence=["#164E63"]
    )

    clv_fig.update_layout(
        height=400,
        margin=dict(l=10, r=10, t=60, b=20)
    )

    st.plotly_chart(clv_fig, use_container_width=True)


with col2:
    # RFM Segment Distribution
    rfm_counts = customer_df["rfm_segment"].value_counts().reset_index()
    rfm_counts.columns = ["rfm_segment", "customer_count"]

    rfm_fig = px.bar(
        rfm_counts,
        x="rfm_segment",
        y="customer_count",
        title="Customers By RFM Segment",
        labels={
            "rfm_segment": "RFM Segment",
            "customer_count": "Customers"
        },
        text="customer_count",
        color="rfm_segment",
        color_discrete_sequence=["#164E63"]
    )

    rfm_fig.update_layout(
        height=400,
        margin=dict(l=10, r=10, t=60, b=20)
    )

    st.plotly_chart(rfm_fig, use_container_width=True)


# RFM Segment Definitions
st.markdown(
    '<div class="custom-subheader">Understanding Customer Segments</div>',
    unsafe_allow_html=True
)

rfm_descriptions = pd.DataFrame({
    "Customer Segment": [
        "Best Customers",
        "Loyal Customers",
        "Potential Customers",
        "At-Risk Customers",
        "Other Customers"
    ],
    "Description": [
        "Recent, frequent, and high-spending customers.",
        "Frequent purchasers who do not meet all Best Customer criteria.",
        "Recent customers with opportunities to increase purchase frequency.",
        "Customers who have not purchased recently.",
        "Customers who do not meet the other segment definitions."
    ]
})

st.dataframe(
    rfm_descriptions,
    use_container_width=True,
    hide_index=True
)

# Classify Customer Loyalty Status
customer_loyalty_df = (
    loyalty_df.groupby("user_id")["loyalty_status"]
    .agg(lambda statuses: set(statuses))
    .reset_index()
)

# Assign One Loyalty Classification Per Customer
customer_loyalty_df["loyalty_classification"] = (
    customer_loyalty_df["loyalty_status"].apply(
        lambda statuses: (
            "Both"
            if len(statuses) == 2
            else "Loyalty Only"
            if "Loyalty" in statuses
            else "Non-Loyalty Only"
        )
    )
)

# Combine Customer Segments With Loyalty Classification
customer_segmentation_df = customer_df.merge(
    customer_loyalty_df[["user_id", "loyalty_classification"]],
    on="user_id",
    how="left"
)

# Assign Missing Loyalty Classification
customer_segmentation_df["loyalty_classification"] = (
    customer_segmentation_df["loyalty_classification"]
    .fillna("Unknown")
)

# Count Customers By Loyalty Classification
loyalty_classification_counts = (
    customer_segmentation_df["loyalty_classification"]
    .value_counts()
    .reset_index()
)

loyalty_classification_counts.columns = [
    "loyalty_classification",
    "customer_count"
]

# Display Detailed Loyalty Metrics
with st.expander("View Loyalty Classifications"):
    st.dataframe(
        loyalty_classification_counts,
        use_container_width=True,
        hide_index=True
    )

# Count Customers By RFM Segment And Loyalty Classification
rfm_loyalty_counts = (
    customer_segmentation_df.groupby(
        ["rfm_segment", "loyalty_classification"],
        as_index=False
    )
    .agg(
        customer_count=("user_id", "nunique")
    )
)

# RFM Segments By Loyalty Classification
rfm_loyalty_fig = px.bar(
    rfm_loyalty_counts,
    x="rfm_segment",
    y="customer_count",
    color="loyalty_classification",
    title="Customer Segments By Loyalty Classification",
    labels={
        "rfm_segment": "RFM Segment",
        "customer_count": "Customers",
        "loyalty_classification": "Loyalty Purchase History"
    },
    barmode="stack",
    color_discrete_sequence=["#164E63"]
)

rfm_loyalty_fig.update_layout(
    height=450,
    margin=dict(l=10, r=10, t=60, b=20),
    xaxis_title="RFM Segment",
    yaxis_title="Number Of Customers",
    legend_title="Loyalty Classification"
)

st.plotly_chart(
    rfm_loyalty_fig,
    use_container_width=True
)

# CUSTOMER RETENTION
st.markdown(
    '<div class="custom-subheader">Customer Retention</div>',
    unsafe_allow_html=True
)

# Calculate High-Risk Customer Metrics
high_risk_customers = customer_df[
    customer_df["churn_risk_indicator"] == "High"
]

high_risk_count = len(high_risk_customers)

high_risk_percentage = (
    high_risk_count / len(customer_df) * 100
    if len(customer_df) > 0
    else 0
)

# Display High-Risk Customer Alert
col1, col2 = st.columns(2)

with col1:
    st.metric(
        label="High-Risk Customers",
        value=f"{high_risk_count:,}"
    )

with col2:
    st.metric(
        label="Customers At High Risk",
        value=f"{high_risk_percentage:.1f}%"
    )

# Churn Risk Distribution
churn_counts = (
    customer_df["churn_risk_indicator"]
    .value_counts()
    .reset_index()
)

churn_counts.columns = [
    "churn_risk_indicator",
    "customer_count"
]

churn_fig = px.bar(
    churn_counts,
    x="churn_risk_indicator",
    y="customer_count",
    title="Customers By Churn Risk",
    labels={
        "churn_risk_indicator": "Churn Risk",
        "customer_count": "Customers"
    },
    text="customer_count",
    color_discrete_sequence=["#164E63"]
)

churn_fig.update_layout(
    height=400,
    margin=dict(l=10, r=10, t=60, b=20)
)

st.plotly_chart(
    churn_fig,
    use_container_width=True
)

# Customer Behavior By Churn Risk
churn_metrics = (
    customer_df.groupby("churn_risk_indicator", as_index=False)
    .agg(
        average_recency=("recency_days", "mean"),
        average_frequency=("frequency", "mean"),
        average_monetary_value=("monetary_value", "mean"),
        customer_count=("user_id", "nunique")
    )
)

# Display Churn Risk Metrics
st.markdown(
    '<div class="custom-subheader">Purchasing Behavior By Churn Risk</div>',
    unsafe_allow_html=True
)

# Display Detailed Loyalty Metrics
with st.expander("View Detailed Churn Risk Behavior"):
    st.dataframe(
        churn_metrics,
        use_container_width=True,
        hide_index=True
    )

# Compare Purchasing Metrics By Churn Risk
col1, col2 = st.columns(2)

with col1:
    # Average Purchase Frequency By Risk
    frequency_fig = px.bar(
        churn_metrics,
        x="churn_risk_indicator",
        y="average_frequency",
        title="Average Purchase Frequency By Risk",
        labels={
            "churn_risk_indicator": "Churn Risk",
            "average_frequency": "Average Purchases"
        },
        text="average_frequency",
        color_discrete_sequence=["#164E63"]
    )

    frequency_fig.update_traces(
        texttemplate="%{text:.1f}",
        textposition="outside"
    )

    frequency_fig.update_layout(
        height=400,
        margin=dict(l=10, r=10, t=60, b=20)
    )

    st.plotly_chart(
        frequency_fig,
        use_container_width=True
    )


with col2:
    # Average Monetary Value By Risk
    monetary_fig = px.bar(
        churn_metrics,
        x="churn_risk_indicator",
        y="average_monetary_value",
        title="Average Monetary Value By Risk",
        labels={
            "churn_risk_indicator": "Churn Risk",
            "average_monetary_value": "Average Spend ($)"
        },
        text="average_monetary_value",
        color_discrete_sequence=["#164E63"]
    )

    monetary_fig.update_traces(
        texttemplate="$%{text:.2f}",
        textposition="outside"
    )

    monetary_fig.update_layout(
        height=400,
        margin=dict(l=10, r=10, t=60, b=20),
        yaxis_tickprefix="$",
        yaxis_tickformat=",.0f"
    )

    st.plotly_chart(
        monetary_fig,
        use_container_width=True
    )

# --------------------------------------------------
# LOYALTY PROGRAM IMPACT
# --------------------------------------------------

# Loyalty Program Overview
st.markdown(
    '<div class="custom-subheader">Loyalty Program Impact</div>',
    unsafe_allow_html=True
)


# Calculate Metrics By Loyalty Status
loyalty_metrics = (
    loyalty_df.groupby("loyalty_status", as_index=False)
    .agg(
        average_lifetime_value=("lifetime_value", "mean"),
        average_orders=("total_orders", "mean"),
        average_spend=("average_spend", "mean"),
        customer_count=("user_id", "nunique")
    )
)

# Display Loyalty Program Metrics
st.subheader("Purchasing Behavior by Loyalty Status")

# Display Detailed Loyalty Metrics
with st.expander("View Detailed Loyalty Metrics"):
    st.dataframe(
        loyalty_metrics,
        use_container_width=True,
        hide_index=True
    )

# Compare Loyalty Program Metrics
col1, col2 = st.columns(2)

with col1:
    # Average Lifetime Value By Loyalty Status
    lifetime_value_fig = px.bar(
        loyalty_metrics,
        x="loyalty_status",
        y="average_lifetime_value",
        title="Average Lifetime Value By Loyalty Status",
        labels={
            "loyalty_status": "Loyalty Status",
            "average_lifetime_value": "Average Lifetime Value ($)"
        },
        text="average_lifetime_value",
        color_discrete_sequence=["#164E63"]
    )

    lifetime_value_fig.update_traces(
        texttemplate="$%{text:.2f}",
        textposition="outside"
    )

    lifetime_value_fig.update_layout(
        height=400,
        yaxis_tickprefix="$",
        yaxis_tickformat=",.0f"
    )

    st.plotly_chart(
        lifetime_value_fig,
        use_container_width=True
    )


with col2:
    # Average Spend By Loyalty Status
    average_spend_fig = px.bar(
        loyalty_metrics,
        x="loyalty_status",
        y="average_spend",
        title="Average Spend By Loyalty Status",
        labels={
            "loyalty_status": "Loyalty Status",
            "average_spend": "Average Spend ($)"
        },
        text="average_spend",
        color_discrete_sequence=["#164E63"]
    )

    average_spend_fig.update_traces(
        texttemplate="$%{text:.2f}",
        textposition="outside"
    )

    average_spend_fig.update_layout(
        height=400,
        yaxis_tickprefix="$",
        yaxis_tickformat=",.0f"
    )

    st.plotly_chart(
        average_spend_fig,
        use_container_width=True
    )

# Inspect Loyalty Customer Order Counts
st.subheader("Repeat Purchase Data")
# Calculate Repeat Purchase Metrics
repeat_purchase_metrics = (
    loyalty_df.assign(
        is_repeat_customer=loyalty_df["total_orders"] > 1
    )
    .groupby("loyalty_status", as_index=False)
    .agg(
        repeat_customers=("is_repeat_customer", "sum"),
        total_customers=("user_id", "nunique")
    )
)

# Calculate Repeat Purchase Rate
repeat_purchase_metrics["repeat_purchase_rate"] = (
    repeat_purchase_metrics["repeat_customers"]
    / repeat_purchase_metrics["total_customers"] * 100
)

# Repeat Purchase Rate By Loyalty Status
repeat_purchase_fig = px.bar(
    repeat_purchase_metrics,
    x="loyalty_status",
    y="repeat_purchase_rate",
    title="Repeat Purchase Rate By Loyalty Status",
    labels={
        "loyalty_status": "Loyalty Status",
        "repeat_purchase_rate": "Repeat Purchase Rate (%)"
    },
    text="repeat_purchase_rate",
    color_discrete_sequence=["#164E63"]
)

repeat_purchase_fig.update_traces(
    texttemplate="%{text:.1f}%",
    textposition="outside"
)

repeat_purchase_fig.update_layout(
    height=400,
    margin=dict(l=10, r=10, t=60, b=20),
    yaxis_ticksuffix="%",
    yaxis_range=[0, 100]
)

st.plotly_chart(
    repeat_purchase_fig,
    use_container_width=True
)

# --------------------------------------------------
# LOCATION PERFORMANCE
# --------------------------------------------------

# Location Performance Overview
st.markdown(
    '<div class="custom-subheader">Location Performance</div>',
    unsafe_allow_html=True
)

# Rank Locations By Revenue
location_performance_df = (
    location_df.sort_values(
        "total_revenue",
        ascending=False
    )
)

# Calculate Location Metrics
total_locations = location_performance_df["restaurant_id"].nunique()

total_location_revenue = location_performance_df["total_revenue"].sum()

total_location_orders = location_performance_df["total_orders"].sum()

# Display Location KPIs
col1, col2, col3 = st.columns(3)

with col1:
    st.metric(
        label="Restaurant Locations",
        value=f"{total_locations:,}"
    )

with col2:
    st.metric(
        label="Total Location Revenue",
        value=f"${total_location_revenue:,.2f}"
    )

with col3:
    st.metric(
        label="Total Location Orders",
        value=f"{total_location_orders:,}"
    )

# Location Revenue Ranking
location_revenue_fig = px.bar(
    location_performance_df,
    x="restaurant_id",
    y="total_revenue",
    title="Restaurant Locations Ranked By Revenue",
    labels={
        "restaurant_id": "Restaurant Location",
        "total_revenue": "Revenue ($)"
    },
    text="total_revenue",
    color_discrete_sequence=["#164E63"]
)

location_revenue_fig.update_traces(
    texttemplate="$%{text:,.0f}",
    textposition="outside"
)

location_revenue_fig.update_layout(
    height=450,
    margin=dict(l=10, r=10, t=60, b=20),
    yaxis_tickprefix="$",
    yaxis_tickformat=",.0f",
    xaxis_title="Restaurant Location",
    yaxis_title="Total Revenue"
)

st.plotly_chart(
    location_revenue_fig,
    use_container_width=True
)

# Total Orders By Location
location_orders_fig = px.bar(
    location_performance_df.sort_values(
        "total_orders",
        ascending=False
    ),
    x="restaurant_id",
    y="total_orders",
    title="Total Orders By Restaurant Location",
    labels={
        "restaurant_id": "Restaurant Location",
        "total_orders": "Total Orders"
    },
    text="total_orders",
    color_discrete_sequence=["#164E63"]
)

location_orders_fig.update_traces(
    texttemplate="%{text:,.0f}",
    textposition="outside"
)

location_orders_fig.update_layout(
    height=450,
    margin=dict(l=10, r=10, t=60, b=20),
    yaxis_tickformat=",.0f"
)

st.plotly_chart(
    location_orders_fig,
    use_container_width=True
)

# --------------------------------------------------
# HOLIDAY SALES ANALYSIS
# --------------------------------------------------
# Display Holiday And Non-Holiday Comparison
st.markdown(
    '<div class="custom-subheader">Holiday Sales Compared With Non-Holiday Sales</div>',
    unsafe_allow_html=True
)

# Prepare Holiday Calendar
holiday_dates_df = date_df[
    date_df["is_holiday"] == True
][["full_date", "holiday_name"]].copy()

# Match Daily Sales To Holiday Dates
holiday_sales_df = daily_sales_df.merge(
    holiday_dates_df,
    left_on="date",
    right_on="full_date",
    how="inner"
)

# Calculate Sales Metrics By Holiday
holiday_metrics = (
    holiday_sales_df.groupby("holiday_name", as_index=False)
    .agg(
        average_daily_revenue=("total_revenue", "mean"),
        average_daily_orders=("total_orders", "mean"),
        holiday_occurrences=("date", "nunique")
    )
    .sort_values("average_daily_revenue", ascending=False)
)

# Identify Non-Holiday Dates
non_holiday_dates_df = date_df[
    date_df["is_holiday"] == False
][["full_date"]]

# Match Daily Sales To Non-Holiday Dates
non_holiday_sales_df = daily_sales_df.merge(
    non_holiday_dates_df,
    left_on="date",
    right_on="full_date",
    how="inner"
)

# Calculate Average Daily Non-Holiday Sales
average_non_holiday_revenue = (
    non_holiday_sales_df["total_revenue"].mean()
)

average_non_holiday_orders = (
    non_holiday_sales_df["total_orders"].mean()
)

# Calculate Average Daily Holiday Sales
average_holiday_revenue = holiday_sales_df["total_revenue"].mean()
average_holiday_orders = holiday_sales_df["total_orders"].mean()

# Calculate Percentage Difference In Revenue
holiday_revenue_difference = (
    (average_holiday_revenue - average_non_holiday_revenue)
    / average_non_holiday_revenue * 100
    if average_non_holiday_revenue > 0
    else 0
)

# Calculate Percentage Difference In Orders
holiday_orders_difference = (
    (average_holiday_orders - average_non_holiday_orders)
    / average_non_holiday_orders * 100
    if average_non_holiday_orders > 0
    else 0
)

col1, col2 = st.columns(2)

with col1:
    st.metric(
        label="Average Daily Holiday Revenue",
        value=f"${average_holiday_revenue:,.2f}",
        delta=f"{holiday_revenue_difference:+.1f}%"
    )

with col2:
    st.metric(
        label="Average Daily Non-Holiday Revenue",
        value=f"${average_non_holiday_revenue:,.2f}"
    )

col3, col4 = st.columns(2)

with col3:
    st.metric(
        label="Average Daily Holiday Orders",
        value=f"{average_holiday_orders:,.1f}",
        delta=f"{holiday_orders_difference:+.1f}%"
    )

with col4:
    st.metric(
        label="Average Daily Non-Holiday Orders",
        value=f"{average_non_holiday_orders:,.1f}"
    )

# Prepare Holiday Revenue Comparison
holiday_comparison_df = pd.DataFrame({
    "day_type": ["Holiday", "Non-Holiday"],
    "average_daily_revenue": [
        average_holiday_revenue,
        average_non_holiday_revenue
    ]
})

# Holiday Revenue Comparison Chart
holiday_comparison_fig = px.bar(
    holiday_comparison_df,
    x="day_type",
    y="average_daily_revenue",
    title="Average Daily Revenue: Holiday Vs. Non-Holiday",
    labels={
        "day_type": "Day Type",
        "average_daily_revenue": "Average Daily Revenue ($)"
    },
    text="average_daily_revenue",
    color_discrete_sequence=["#164E63"]
)

holiday_comparison_fig.update_traces(
    texttemplate="$%{text:,.2f}",
    textposition="outside"
)

holiday_comparison_fig.update_layout(
    height=400,
    margin=dict(l=10, r=10, t=60, b=20),
    yaxis_tickprefix="$",
    yaxis_tickformat=",.0f"
)

st.plotly_chart(
    holiday_comparison_fig,
    use_container_width=True
)