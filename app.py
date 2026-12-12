# 1. Imports and configuration
import streamlit as st
import pandas as pd
import plotly.express as px
import numpy as np

# 2. S3 data loading and caching
st.set_page_config(page_title="GlobalPartners Dashboard", layout="wide")

# Read parquet file or partitioned parquet files within folder using Streamlit's native connection
@st.cache_data(ttl=600)
def load_parquets(s3_uri: str) -> pd.DataFrame:
    return pd.read_parquet(
        s3_uri,
        engine="pyarrow",
        storage_options={
            "key": st.secrets["AWS_ACCESS_KEY_ID"],
            "secret": st.secrets["AWS_SECRET_ACCESS_KEY"],
        },
    )

# S3 Path that you wish to connect
data = "s3://globalpartners-project-sampollack/gold/customer-metrics/"

# Load all three datasets
@st.cache_data(ttl=600)
def load_all_data():
    df = load_parquets(data)

    return df

try:
    df = load_all_data()

except Exception as e:
    st.error(f"Unable to load S3 dataset: {e}")
    st.stop()


# Dashboard Navigation

dashboard_section = st.radio(
    "Dashboard Section",
    [
        "Customer Analytics",
        "Sales & Revenue",
        "Restaurant Performance",
        "Data Quality & Diagnostics"
    ],
    horizontal=True
)

st.divider()


# CUSTOMER ANALYTICS
if dashboard_section == "Customer Analytics":

    st.header("Customer Analytics")

    st.divider()

    # 3. Customer Lifetime Value (CLV)

    st.header("Customer Lifetime Value")
    st.caption("Customer spending patterns and lifetime value segmentation.")

    
    # Customer Analytics: Anomaly Filter

    st.subheader("Data Quality Filter")

    exclude_anomalies = st.checkbox(
        "Exclude anomalous line items from CLV calculations",
        value=False,
        help=(
            "Excludes line items where item_price exceeds $500 "
            "or item_quantity exceeds 100."
        )
    )

    # Create a separate working dataset
    clv_source = df.copy()

    # Identify the 12 previously investigated anomalous records
    price_anomaly = (
        pd.to_numeric(clv_source["item_price"], errors="coerce") > 500
    )

    quantity_anomaly = (
        pd.to_numeric(clv_source["item_quantity"], errors="coerce") > 100
    )

    anomaly_mask = price_anomaly | quantity_anomaly

    anomaly_count = int(anomaly_mask.sum())

    # Display anomaly information
    st.caption(
        f"{anomaly_count:,} line items identified as anomalous "
        "using the established price and quantity thresholds."
    )

    # Optionally exclude anomalous records
    if exclude_anomalies:
        clv_source = clv_source.loc[~anomaly_mask].copy()

        st.info(
            f"Excluded {anomaly_count:,} anomalous line items "
            "from Customer Lifetime Value calculations."
        )

    # Prepare customer-level dataset
    clv_df = clv_source[
        ["user_id", "order_id", "revenue"]
    ].copy()

    # Ensure revenue is numeric
    clv_df["revenue"] = pd.to_numeric(
        clv_df["revenue"], errors="coerce"
    )

    # Exclude records without customer ID or valid revenue
    clv_df = clv_df.dropna(
        subset=["user_id", "revenue"]
    )


    # Ensure revenue is numeric
    clv_df["revenue"] = pd.to_numeric(
        clv_df["revenue"], errors="coerce"
    )

    # Exclude records without a customer ID or valid revenue
    clv_df = clv_df.dropna(subset=["user_id", "revenue"])

    # Aggregate revenue and order count by customer
    customer_clv = (
        clv_df
        .groupby("user_id", as_index=False)
        .agg(
            customer_clv=("revenue", "sum"),
            order_count=("order_id", "nunique")
        )
    )

    # Calculate customer percentile ranking
    customer_clv["clv_percentile"] = (
        customer_clv["customer_clv"]
        .rank(method="average", pct=True)
    )

    # Assign CLV segments
    customer_clv["clv_segment"] = np.select(
        [
            customer_clv["clv_percentile"] <= 0.20,
            customer_clv["clv_percentile"] <= 0.80
        ],
        [
            "Low CLV",
            "Medium CLV"
        ],
        default="High CLV"
    )

    # Establish segment ordering
    segment_order = ["Low CLV", "Medium CLV", "High CLV"]

    customer_clv["clv_segment"] = pd.Categorical(
        customer_clv["clv_segment"],
        categories=segment_order,
        ordered=True
    )

    # Summarize customer segments
    clv_summary = (
        customer_clv
        .groupby("clv_segment", observed=False)
        .agg(
            customer_count=("user_id", "count"),
            total_revenue=("customer_clv", "sum"),
            avg_clv=("customer_clv", "mean"),
            median_clv=("customer_clv", "median")
        )
        .reset_index()
    )

    # Calculate revenue contribution
    total_revenue = customer_clv["customer_clv"].sum()

    clv_summary["revenue_contribution"] = (
        clv_summary["total_revenue"] / total_revenue * 100
        if total_revenue != 0
        else 0
    )

    # KPI calculations
    total_customers = len(customer_clv)

    average_clv = customer_clv["customer_clv"].mean()

    total_customer_revenue = customer_clv["customer_clv"].sum()

    median_clv = customer_clv["customer_clv"].median()

    # Display KPI cards
    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Total Customers",
        f"{total_customers:,.0f}"
    )

    col2.metric(
        "Average CLV",
        f"${average_clv:,.2f}"
    )

    col3.metric(
        "Total Customer Revenue",
        f"${total_customer_revenue:,.2f}"
    )

    col4.metric(
        "Median CLV",
        f"${median_clv:,.2f}"
    )

    # Customer distribution by segment
    fig_segment = px.bar(
        clv_summary,
        x="clv_segment",
        y="customer_count",
        title="Customer Distribution by CLV Segment",
        labels={
            "clv_segment": "Customer Segment",
            "customer_count": "Number of Customers"
        },
        text="customer_count"
    )

    fig_segment.update_traces(
        texttemplate="%{text:,.0f}",
        textposition="outside"
    )

    st.plotly_chart(fig_segment, use_container_width=True)

    # Revenue contribution by segment
    fig_revenue = px.pie(
        clv_summary,
        names="clv_segment",
        values="total_revenue",
        title="Revenue Contribution by CLV Segment",
        hole=0.45
    )

    fig_revenue.update_traces(
        textinfo="percent+label",
        hovertemplate=(
            "%{label}<br>"
            "Revenue: $%{value:,.2f}<br>"
            "Contribution: %{percent}"
            "<extra></extra>"
        )
    )

    st.plotly_chart(fig_revenue, use_container_width=True)

    # Customer CLV distribution
    fig_clv_distribution = px.histogram(
        customer_clv,
        x="customer_clv",
        nbins=30,
        title="Distribution of Customer Lifetime Value",
        labels={
            "customer_clv": "Customer Lifetime Value",
            "count": "Number of Customers"
        }
    )

    fig_clv_distribution.update_layout(
        xaxis_title="Customer Lifetime Value ($)",
        yaxis_title="Number of Customers"
    )

    st.plotly_chart(
        fig_clv_distribution,
        use_container_width=True
    )

    # Top 10 customers by CLV
    top_customers = (
        customer_clv
        .nlargest(10, "customer_clv")
        .sort_values("customer_clv", ascending=True)
    )

    fig_top_customers = px.bar(
        top_customers,
        x="customer_clv",
        y="user_id",
        orientation="h",
        title="Top 10 Customers by Lifetime Spend",
        labels={
            "customer_clv": "Lifetime Spend ($)",
            "user_id": "Customer ID"
        }
    )

    fig_top_customers.update_layout(
        yaxis_title="Customer ID",
        xaxis_title="Lifetime Spend ($)"
    )

    st.plotly_chart(
        fig_top_customers,
        use_container_width=True
    )

    # Customer-level CLV table
    st.subheader("Customer CLV Details")

    customer_display = (
        customer_clv[
            ["user_id", "customer_clv", "order_count", "clv_segment"]
        ]
        .sort_values("customer_clv", ascending=False)
    )

    st.dataframe(
        customer_display,
        width="stretch",
        hide_index=True,
        column_config={
            "user_id": st.column_config.TextColumn("Customer ID"),
            "customer_clv": st.column_config.NumberColumn(
                "Lifetime Spend",
                format="$%.2f"
            ),
            "order_count": st.column_config.NumberColumn(
                "Total Orders",
                format="%d"
            ),
            "clv_segment": st.column_config.TextColumn("CLV Segment")
        }
    )
    
    # 4. Customer Segmentation & Behavior

    st.divider()

    st.header("Customer Segmentation & Behavior")
    st.caption(
        "Analyze customer purchasing behavior using "
        "Recency, Frequency, and Monetary (RFM) metrics."
    )

    # Select the RFM analysis period
    lookback_months = st.selectbox(
        "RFM Analysis Period",
        options=[3, 6, 12],
        index=1,
        format_func=lambda x: f"Last {x} Months"
    )

    # Prepare the RFM source dataset
    rfm_source = df[
        ["user_id", "order_id", "creation_time_utc", "revenue"]
    ].copy()

    # Convert relevant columns to appropriate data types
    rfm_source["revenue"] = pd.to_numeric(
        rfm_source["revenue"], errors="coerce"
    )

    rfm_source["creation_time_utc"] = pd.to_datetime(
        rfm_source["creation_time_utc"],
        errors="coerce",
        utc=True
    )

    # Remove records with missing customer, order, date, or revenue
    rfm_source = rfm_source.dropna(
        subset=[
            "user_id",
            "order_id",
            "creation_time_utc",
            "revenue"
        ]
    )

    # Establish the analysis date using the latest transaction in the dataset
    reference_date = rfm_source["creation_time_utc"].max().normalize()

    # Establish the lookback window
    window_start = (
        reference_date - pd.DateOffset(months=lookback_months)
    )

    # Aggregate line-item revenue into individual customer orders
    rfm_orders = (
        rfm_source
        .groupby(["user_id", "order_id"], as_index=False)
        .agg(
            order_revenue=("revenue", "sum"),
            order_date=("creation_time_utc", "min")
        )
    )

    # Calculate each customer's most recent purchase date
    customer_recency = (
        rfm_orders
        .groupby("user_id", as_index=False)
        .agg(
            last_purchase=("order_date", "max")
        )
    )

    customer_recency["recency_days"] = (
        reference_date - customer_recency["last_purchase"].dt.normalize()
    ).dt.days

    # Restrict purchases to the selected lookback period
    recent_orders = rfm_orders[
        (rfm_orders["order_date"] >= window_start)
        & (rfm_orders["order_date"] <= reference_date)
    ].copy()

    # Calculate frequency and monetary value within the lookback period
    customer_rfm = (
        recent_orders
        .groupby("user_id", as_index=False)
        .agg(
            frequency=("order_id", "nunique"),
            monetary=("order_revenue", "sum")
        )
    )

    # Include customers who have not purchased within the lookback period
    customer_rfm = customer_recency.merge(
        customer_rfm,
        on="user_id",
        how="left"
    )

    customer_rfm[["frequency", "monetary"]] = (
        customer_rfm[["frequency", "monetary"]]
        .fillna(0)
    )

    # Assign RFM scores from 1 to 5
    # Recency: lower number of days is better
    customer_rfm["R_score"] = (
        6 - np.ceil(
            customer_rfm["recency_days"].rank(
                method="average", pct=True
            ) * 5
        )
    ).clip(1, 5).astype(int)

    # Frequency: more purchases is better
    customer_rfm["F_score"] = np.ceil(
        customer_rfm["frequency"].rank(
            method="average", pct=True
        ) * 5
    ).clip(1, 5).astype(int)

    # Monetary: higher spending is better
    customer_rfm["M_score"] = np.ceil(
        customer_rfm["monetary"].rank(
            method="average", pct=True
        ) * 5
    ).clip(1, 5).astype(int)

    # Ensure customers with no purchases in the period receive
    # the lowest Frequency and Monetary scores
    customer_rfm.loc[
        customer_rfm["frequency"] == 0, "F_score"
    ] = 1

    customer_rfm.loc[
        customer_rfm["monetary"] == 0, "M_score"
    ] = 1

    # Assign customer segments using the RFM scores
    customer_rfm["customer_segment"] = np.select(
        [
            (
                (customer_rfm["R_score"] >= 4)
                & (customer_rfm["F_score"] >= 4)
                & (customer_rfm["M_score"] >= 4)
            ),
            (
                (customer_rfm["R_score"] >= 4)
                & (customer_rfm["F_score"] <= 2)
            ),
            (
                (customer_rfm["R_score"] <= 2)
                & (customer_rfm["F_score"] <= 2)
            )
        ],
        [
            "VIP",
            "New Customer",
            "Churn Risk"
        ],
        default="Other"
    )

    # Summarize customer segments
    rfm_summary = (
        customer_rfm
        .groupby("customer_segment", as_index=False)
        .agg(
            customer_count=("user_id", "nunique"),
            avg_recency=("recency_days", "mean"),
            avg_frequency=("frequency", "mean"),
            avg_monetary=("monetary", "mean"),
            total_revenue=("monetary", "sum")
        )
    )

    # Calculate customer percentage by segment
    rfm_summary["customer_percentage"] = (
        rfm_summary["customer_count"]
        / customer_rfm["user_id"].nunique() * 100
    )

    # Display RFM summary metrics
    st.subheader("RFM Customer Segments")

    total_rfm_customers = customer_rfm["user_id"].nunique()

    vip_count = (
        customer_rfm["customer_segment"] == "VIP"
    ).sum()

    new_count = (
        customer_rfm["customer_segment"] == "New Customer"
    ).sum()

    churn_count = (
        customer_rfm["customer_segment"] == "Churn Risk"
    ).sum()

    # Calculate percentage of total customers in each segment
    vip_pct = vip_count / total_rfm_customers * 100
    new_pct = new_count / total_rfm_customers * 100
    churn_pct = churn_count / total_rfm_customers * 100

    # Display KPI cards with customer percentages
    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Customers Analyzed",
        f"{total_rfm_customers:,} (100%)"
    )

    col2.metric(
        "VIP Customers",
        f"{vip_count:,} ({vip_pct:.1f}%)"
    )

    col3.metric(
        "New Customers",
        f"{new_count:,} ({new_pct:.1f}%)"
    )

    col4.metric(
        "Customers at Churn Risk",
        f"{churn_count:,} ({churn_pct:.1f}%)"
    )

    # Customer distribution by RFM segment
    segment_order = [
        "VIP",
        "New Customer",
        "Churn Risk",
        "Other"
    ]

    rfm_summary["customer_segment"] = pd.Categorical(
        rfm_summary["customer_segment"],
        categories=segment_order,
        ordered=True
    )

    rfm_summary = rfm_summary.sort_values("customer_segment")

    fig_rfm_segments = px.bar(
        rfm_summary,
        x="customer_segment",
        y="customer_count",
        title="Customer Distribution by RFM Segment",
        labels={
            "customer_segment": "Customer Segment",
            "customer_count": "Number of Customers"
        },
        text="customer_count"
    )

    fig_rfm_segments.update_traces(
        texttemplate="%{text:,.0f}",
        textposition="outside"
    )

    st.plotly_chart(
        fig_rfm_segments,
        use_container_width=True
    )

    # Average spending by RFM segment
    fig_rfm_spending = px.bar(
        rfm_summary,
        x="customer_segment",
        y="avg_monetary",
        title=f"Average Customer Spending - Last {lookback_months} Months",
        labels={
            "customer_segment": "Customer Segment",
            "avg_monetary": "Average Customer Spending ($)"
        },
        text_auto=".2s"
    )

    fig_rfm_spending.update_layout(
        yaxis_title="Average Spending ($)"
    )

    st.plotly_chart(
        fig_rfm_spending,
        use_container_width=True
    )

    # Display customer-level RFM details
    st.subheader("Customer RFM Details")

    rfm_display = customer_rfm[
        [
            "user_id",
            "recency_days",
            "frequency",
            "monetary",
            "R_score",
            "F_score",
            "M_score",
            "customer_segment"
        ]
    ].copy()

    rfm_display = rfm_display.sort_values(
        ["customer_segment", "monetary"],
        ascending=[True, False]
    )

    st.dataframe(
        rfm_display,
        width="stretch",
        hide_index=True,
        column_config={
            "user_id": st.column_config.TextColumn(
                "Customer ID"
            ),
            "recency_days": st.column_config.NumberColumn(
                "Days Since Last Purchase",
                format="%d"
            ),
            "frequency": st.column_config.NumberColumn(
                "Orders in Selected Period",
                format="%d"
            ),
            "monetary": st.column_config.NumberColumn(
                "Total Spend",
                format="$%.2f"
            ),
            "R_score": st.column_config.NumberColumn(
                "Recency Score"
            ),
            "F_score": st.column_config.NumberColumn(
                "Frequency Score"
            ),
            "M_score": st.column_config.NumberColumn(
                "Monetary Score"
            ),
            "customer_segment": st.column_config.TextColumn(
                "Customer Segment"
            )
        }
    )

    # 5. Customer Churn Indicators

    st.divider()

    st.header("Customer Churn Indicators")

    st.caption(
        "Monitor customer purchasing activity and identify "
        "customers showing signs of inactivity using historical data."
    )

    # Select the spend comparison period
    spend_period_months = st.selectbox(
        "Spend Comparison Period",
        options=[3, 6, 12],
        index=0,
        format_func=lambda x: f"Last {x} Months vs. Previous {x} Months",
        key="churn_spend_period"
    )

    # Prepare customer activity dataset
    churn_source = df[
        ["user_id", "order_id", "creation_time_utc", "revenue"]
    ].copy()

    churn_source["revenue"] = pd.to_numeric(
        churn_source["revenue"],
        errors="coerce"
    )

    churn_source["creation_time_utc"] = pd.to_datetime(
        churn_source["creation_time_utc"],
        errors="coerce",
        utc=True
    )

    # Remove records without a customer, order, or purchase date
    churn_source = churn_source.dropna(
        subset=[
            "user_id",
            "order_id",
            "creation_time_utc"
        ]
    )

    # Establish the reference date using the latest dataset transaction
    churn_reference_date = (
        churn_source["creation_time_utc"].max().normalize()
    )

    # Aggregate line-item revenue into individual customer orders
    churn_orders = (
        churn_source
        .groupby(["user_id", "order_id"], as_index=False)
        .agg(
            order_revenue=("revenue", "sum"),
            order_date=("creation_time_utc", "min")
        )
    )

    # Sort orders chronologically for each customer
    churn_orders = churn_orders.sort_values(
        ["user_id", "order_date"]
    )

    # Calculate the number of days between consecutive orders
    churn_orders["order_gap_days"] = (
        churn_orders
        .groupby("user_id")["order_date"]
        .diff()
        .dt.total_seconds() / 86400
    )

    # Calculate customer activity metrics
    customer_activity = (
        churn_orders
        .groupby("user_id", as_index=False)
        .agg(
            last_order_date=("order_date", "max"),
            average_order_gap=("order_gap_days", "mean"),
            total_orders=("order_id", "nunique")
        )
    )

    # Calculate days since each customer's last order
    customer_activity["days_since_last_order"] = (
        churn_reference_date
        - customer_activity["last_order_date"].dt.normalize()
    ).dt.days

    # Establish the two spending comparison windows
    recent_period_start = (
        churn_reference_date
        - pd.DateOffset(months=spend_period_months)
    )

    previous_period_start = (
        churn_reference_date
        - pd.DateOffset(months=spend_period_months * 2)
    )

    # Include transactions occurring throughout the latest dataset date
    period_end_exclusive = (
        churn_reference_date + pd.Timedelta(days=1)
    )

    # Calculate spending in the most recent period
    recent_period_spend = (
        churn_orders[
            (churn_orders["order_date"] >= recent_period_start)
            & (churn_orders["order_date"] < period_end_exclusive)
        ]
        .groupby("user_id", as_index=False)
        .agg(
            recent_spend=("order_revenue", "sum")
        )
    )

    # Calculate spending in the preceding comparison period
    previous_period_spend = (
        churn_orders[
            (churn_orders["order_date"] >= previous_period_start)
            & (churn_orders["order_date"] < recent_period_start)
        ]
        .groupby("user_id", as_index=False)
        .agg(
            previous_spend=("order_revenue", "sum")
        )
    )

    # Combine spending metrics with customer activity
    customer_activity = customer_activity.merge(
        recent_period_spend,
        on="user_id",
        how="left"
    )

    customer_activity = customer_activity.merge(
        previous_period_spend,
        on="user_id",
        how="left"
    )

    customer_activity[
        ["recent_spend", "previous_spend"]
    ] = customer_activity[
        ["recent_spend", "previous_spend"]
    ].fillna(0)

    # Calculate percentage change in spending
    # If previous spending is zero and recent spending is positive,
    # percentage change is undefined rather than infinite.
    customer_activity["spend_change_pct"] = np.where(
        customer_activity["previous_spend"] > 0,
        (
            (
                customer_activity["recent_spend"]
                - customer_activity["previous_spend"]
            )
            / customer_activity["previous_spend"]
        ) * 100,
        np.where(
            customer_activity["recent_spend"] == 0,
            0,
            np.nan
        )
    )

    # Explain cases where percentage change cannot be calculated
    customer_activity["spend_change_status"] = np.where(
        (customer_activity["previous_spend"] == 0)
        & (customer_activity["recent_spend"] > 0),
        "No previous-period spending",
        "Calculated"
    )

    # Assign customer activity classifications
    customer_activity["churn_status"] = np.select(
        [
            customer_activity["days_since_last_order"] > 45,
            customer_activity["days_since_last_order"] > 30
        ],
        [
            "At Risk",
            "Monitor"
        ],
        default="Active"
    )

    # Summarize customer activity classifications
    churn_summary = (
        customer_activity
        .groupby("churn_status", as_index=False)
        .agg(
            customer_count=("user_id", "nunique")
        )
    )

    # Calculate customer counts
    total_activity_customers = (
        customer_activity["user_id"].nunique()
    )

    active_count = (
        customer_activity["churn_status"] == "Active"
    ).sum()

    monitor_count = (
        customer_activity["churn_status"] == "Monitor"
    ).sum()

    at_risk_count = (
        customer_activity["churn_status"] == "At Risk"
    ).sum()

    # Calculate customer percentages
    active_pct = active_count / total_activity_customers * 100
    monitor_pct = monitor_count / total_activity_customers * 100
    at_risk_pct = at_risk_count / total_activity_customers * 100

    # Display customer activity KPIs
    st.subheader("Customer Activity Overview")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Customers Analyzed",
        f"{total_activity_customers:,} (100%)"
    )

    col2.metric(
        "Active Customers",
        f"{active_count:,} ({active_pct:.1f}%)"
    )

    col3.metric(
        "Customers to Monitor",
        f"{monitor_count:,} ({monitor_pct:.1f}%)"
    )

    col4.metric(
        "Customers at Risk",
        f"{at_risk_count:,} ({at_risk_pct:.1f}%)"
    )

    # Customer distribution by activity status
    churn_status_order = [
        "Active",
        "Monitor",
        "At Risk"
    ]

    churn_summary["churn_status"] = pd.Categorical(
        churn_summary["churn_status"],
        categories=churn_status_order,
        ordered=True
    )

    churn_summary = churn_summary.sort_values("churn_status")

    fig_churn_status = px.bar(
        churn_summary,
        x="churn_status",
        y="customer_count",
        title="Customer Distribution by Activity Status",
        labels={
            "churn_status": "Customer Activity Status",
            "customer_count": "Number of Customers"
        },
        text="customer_count"
    )

    fig_churn_status.update_traces(
        texttemplate="%{text:,.0f}",
        textposition="outside"
    )

    st.plotly_chart(
        fig_churn_status,
        use_container_width=True
    )

    # Customer-level activity details
    st.subheader("Customer Activity Details")

    churn_display = customer_activity[
        [
            "user_id",
            "days_since_last_order",
            "average_order_gap",
            "total_orders",
            "recent_spend",
            "previous_spend",
            "spend_change_pct",
            "spend_change_status",
            "churn_status"
        ]
    ].copy()

    # Sort customers with the longest inactivity first
    churn_display = churn_display.sort_values(
        "days_since_last_order",
        ascending=False
    )

    st.dataframe(
        churn_display,
        width="stretch",
        hide_index=True,
        column_config={
            "user_id": st.column_config.TextColumn(
                "Customer ID"
            ),
            "days_since_last_order": st.column_config.NumberColumn(
                "Days Since Last Order",
                format="%d"
            ),
            "average_order_gap": st.column_config.NumberColumn(
                "Average Order Gap (Days)",
                format="%.1f"
            ),
            "total_orders": st.column_config.NumberColumn(
                "Total Historical Orders",
                format="%d"
            ),
            "recent_spend": st.column_config.NumberColumn(
                f"Spend: Last {spend_period_months} Months",
                format="$%.2f"
            ),
            "previous_spend": st.column_config.NumberColumn(
                f"Spend: Previous {spend_period_months} Months",
                format="$%.2f"
            ),
            "spend_change_pct": st.column_config.NumberColumn(
                "Spend Change",
                format="%.1f%%"
            ),
            "spend_change_status": st.column_config.TextColumn(
                "Spend Comparison Status"
            ),
            "churn_status": st.column_config.TextColumn(
                "Activity Status"
            )
        }
    )

    st.caption(
        "Activity classifications use a fixed 30/45-day inactivity "
        "threshold. Spend change compares two consecutive periods. "
        "Customers with no spending in the previous period have an "
        "undefined percentage change when current spending is positive."
    )





# SALES & REVENUE
elif dashboard_section == "Sales & Revenue":

    st.header("Sales & Revenue")

    # 6. Sales Trends Monitoring
    st.divider()

    st.subheader("Sales Trend Monitoring")

    st.caption(
        "Analyze revenue patterns over time and explore "
        "sales performance across restaurants, item categories, "
        "and time of day."
    )

    # Prepare sales dataset
    sales_df = df[
        [
            "order_id",
            "restaurant_id",
            "item_category",
            "creation_time_utc",
            "revenue",
            "item_price",
            "item_quantity",
            "user_id",
            "is_loyalty"
        ]
    ].copy()

    # Convert revenue and anomaly fields to numeric
    for col in ["revenue", "item_price", "item_quantity"]:
        sales_df[col] = pd.to_numeric(
            sales_df[col],
            errors="coerce"
        )

    # Convert columns to appropriate data types
    sales_df["revenue"] = pd.to_numeric(
        sales_df["revenue"],
        errors="coerce"
    )

    sales_df["creation_time_utc"] = pd.to_datetime(
        sales_df["creation_time_utc"],
        errors="coerce",
        utc=True
    )

    # Remove records without valid dates or revenue
    sales_df = sales_df.dropna(
        subset=["order_id", "creation_time_utc", "revenue"]
    )

    # Standardize missing dimension values
    sales_df["restaurant_id"] = (
        sales_df["restaurant_id"].fillna("Unknown").astype(str)
    )

    sales_df["item_category"] = (
        sales_df["item_category"].fillna("Unknown").astype(str)
    )

    # Create time-of-day categories using UTC timestamps
    sales_df["hour"] = sales_df["creation_time_utc"].dt.hour

    sales_df["time_of_day"] = np.select(
        [
            sales_df["hour"] < 6,
            sales_df["hour"] < 12,
            sales_df["hour"] < 18
        ],
        [
            "Overnight",
            "Morning",
            "Afternoon"
        ],
        default="Evening"
    )

    # Remove timezone information after retaining UTC clock time
    sales_df["sales_timestamp"] = (
        sales_df["creation_time_utc"].dt.tz_localize(None)
    )

    # Create filter controls
    st.markdown("### Sales Trend Filters")

    filter_col1, filter_col2, filter_col3 = st.columns(3)

    with filter_col1:
        aggregation = st.selectbox(
            "Time Aggregation",
            options=["Daily", "Weekly", "Monthly"],
            index=1
        )

    with filter_col2:
        breakdown = st.selectbox(
            "Breakdown By",
            options=[
                "Overall Revenue",
                "Restaurant",
                "Item Category",
                "Time of Day"
            ],
            index=0
        )

    with filter_col3:
        loyalty_groups = st.multiselect(
        "Filter Loyalty Status",
        options=["Loyalty Members", "Non-Members"],
        default=["Loyalty Members", "Non-Members"]
    )

    # Optional filters for individual dimensions
    filter_col4, filter_col5, filter_col6 = st.columns(3)

    with filter_col4:
        selected_restaurants = st.multiselect(
            "Filter Restaurants",
            options=sorted(sales_df["restaurant_id"].unique()),
            placeholder="All Restaurants"
        )

    with filter_col5:
        selected_categories = st.multiselect(
            "Filter Item Categories",
            options=sorted(sales_df["item_category"].unique()),
            placeholder="All Categories"
        )

    with filter_col6:
        selected_times = st.multiselect(
            "Filter Time of Day",
            options=[
                "Overnight",
                "Morning",
                "Afternoon",
                "Evening"
            ],
            placeholder="All Time Periods"
        )

    # Optional anomaly filter for sales trends
    exclude_sales_anomalies = st.checkbox(
        "Exclude anomalous line items from revenue trends",
        value=False,
        help=(
            "Excludes line items where item price exceeds $500 "
            "or item quantity exceeds 100."
        )
    )
    # Apply selected filters
    sales_filtered = sales_df.copy()

    sales_filtered["loyalty_group"] = (
            sales_filtered["is_loyalty"]
            .map({
                True: "Loyalty Members",
                False: "Non-Members"
            })
        )

    sales_filtered = sales_filtered[
        sales_filtered["loyalty_group"].isin(loyalty_groups)
    ].copy()

    if selected_restaurants:
        sales_filtered = sales_filtered[
            sales_filtered["restaurant_id"].isin(
                selected_restaurants
            )
        ]

    if selected_categories:
        sales_filtered = sales_filtered[
            sales_filtered["item_category"].isin(
                selected_categories
            )
        ]

    if selected_times:
        sales_filtered = sales_filtered[
            sales_filtered["time_of_day"].isin(
                selected_times
            )
        ]

    # Create separate dataset for revenue trend analysis
    sales_trend_filtered = sales_filtered.copy()

    # Optionally exclude anomalous line items
    if exclude_sales_anomalies:

        price_anomaly = (
            sales_trend_filtered["item_price"] > 500
        )

        quantity_anomaly = (
            sales_trend_filtered["item_quantity"] > 100
        )

        anomaly_mask = price_anomaly | quantity_anomaly

        anomaly_count = int(anomaly_mask.sum())

        sales_trend_filtered = sales_trend_filtered.loc[
            ~anomaly_mask
        ].copy()

        st.caption(
            f"Excluded {anomaly_count:,} anomalous line items "
            "from the revenue trend analysis."
        )

    # Stop if filters return no records
    if sales_filtered.empty:
        st.warning(
            "No sales records match the selected filters."
        )

    elif sales_trend_filtered.empty:
        st.warning(
            "No sales records remain after excluding anomalous "
            "line items. Try disabling the anomaly filter."
        )

    else:

        # Determine aggregation frequency
        if aggregation == "Daily":
            sales_trend_filtered["sales_period"] = (
                sales_trend_filtered["sales_timestamp"].dt.floor("D")
            )

        elif aggregation == "Weekly":
            sales_trend_filtered["sales_period"] = (
                sales_trend_filtered["sales_timestamp"]
                .dt.to_period("W-SUN")
                .dt.start_time
            )

        else:
            sales_trend_filtered["sales_period"] = (
                sales_trend_filtered["sales_timestamp"]
                .dt.to_period("M")
                .dt.start_time
            )

        # Determine grouping dimension
        if breakdown == "Restaurant":
            breakdown_column = "restaurant_id"

        elif breakdown == "Item Category":
            breakdown_column = "item_category"

        elif breakdown == "Time of Day":
            breakdown_column = "time_of_day"

        else:
            breakdown_column = None

        # Aggregate sales over time
        grouping_columns = ["sales_period"]

        if breakdown_column:
            grouping_columns.append(breakdown_column)

        sales_summary = (
            sales_trend_filtered
            .groupby(grouping_columns, as_index=False)
            .agg(
                total_revenue=("revenue", "sum"),
                total_orders=("order_id", "nunique")
            )
            .sort_values("sales_period")
        )

        # Calculate overall KPIs
        total_sales_revenue = sales_filtered["revenue"].sum()

        total_sales_orders = (
            sales_filtered["order_id"].nunique()
        )

        average_order_revenue = (
            sales_filtered
            .groupby("order_id")["revenue"]
            .sum()
            .mean()
        )

        # Display sales KPIs
        st.markdown("### Sales Performance Overview")

        col1, col2, col3 = st.columns(3)

        col1.metric(
            "Total Revenue",
            f"${total_sales_revenue:,.2f}"
        )

        col2.metric(
            "Total Orders",
            f"{total_sales_orders:,}"
        )

        col3.metric(
            "Average Order Value",
            f"${average_order_revenue:,.2f}"
        )

        # Create revenue trend chart
        st.markdown("### Revenue Trends Over Time")

        if breakdown_column:
            fig_sales_trend = px.line(
                sales_summary,
                x="sales_period",
                y="total_revenue",
                color=breakdown_column,
                markers=True,
                title=f"{aggregation} Revenue by {breakdown}",
                labels={
                    "sales_period": "Sales Period",
                    "total_revenue": "Revenue ($)",
                    breakdown_column: breakdown
                }
            )

        else:
            fig_sales_trend = px.line(
                sales_summary,
                x="sales_period",
                y="total_revenue",
                markers=True,
                title=f"{aggregation} Revenue",
                labels={
                    "sales_period": "Sales Period",
                    "total_revenue": "Revenue ($)"
                }
            )

        fig_sales_trend.update_layout(
            xaxis_title="Sales Period",
            yaxis_title="Revenue ($)",
            hovermode="x unified"
        )

        fig_sales_trend.update_yaxes(
            tickprefix="$",
            separatethousands=True
        )

        st.plotly_chart(
            fig_sales_trend,
            use_container_width=True
        )

        # Display revenue summary table
        st.markdown("### Sales Summary Details")

        sales_display = sales_summary.copy()

        sales_display["sales_period"] = (
            sales_display["sales_period"].dt.strftime("%Y-%m-%d")
        )

        st.dataframe(
            sales_display,
            width="stretch",
            hide_index=True,
            column_config={
                "sales_period": st.column_config.TextColumn(
                    "Sales Period"
                ),
                "restaurant_id": st.column_config.TextColumn(
                    "Restaurant ID"
                ),
                "item_category": st.column_config.TextColumn(
                    "Item Category"
                ),
                "time_of_day": st.column_config.TextColumn(
                    "Time of Day"
                ),
                "total_revenue": st.column_config.NumberColumn(
                    "Total Revenue",
                    format="$%.2f"
                ),
                "total_orders": st.column_config.NumberColumn(
                    "Total Orders",
                    format="%d"
                )
            }
        )

    # 7. Loyalty Program Impact
    st.markdown("---")
    st.markdown("### Loyalty Program Impact")
    st.markdown(
        "Compare customer spending and ordering behavior "
        "between loyalty members and non-members."
    )

    # Build customer-level loyalty dataset from the full Gold dataset
    loyalty_source = df[
        ["user_id", "order_id", "revenue", "is_loyalty",
            "creation_time_utc"]
    ].copy()

    loyalty_source["revenue"] = pd.to_numeric(
        loyalty_source["revenue"], errors="coerce"
    )

    loyalty_source["creation_time_utc"] = pd.to_datetime(
        loyalty_source["creation_time_utc"],
        errors="coerce",
        utc=True
    )

    # Exclude records without a customer ID or loyalty status
    loyalty_source = loyalty_source.dropna(
        subset=["user_id", "is_loyalty", "order_id", "revenue"]
    )

    # Assign each customer their most recent loyalty status
    customer_loyalty_status = (
        loyalty_source
        .sort_values("creation_time_utc")
        .groupby("user_id")["is_loyalty"]
        .last()
        .rename("is_loyalty")
    )

    # Aggregate transaction data to the customer level
    customer_metrics = (
        loyalty_source
        .groupby("user_id")
        .agg(
            lifetime_spend=("revenue", "sum"),
            total_orders=("order_id", "nunique")
        )
        .join(customer_loyalty_status)
        .reset_index()
    )

    # Assign readable loyalty group labels
    customer_metrics["loyalty_group"] = (
        customer_metrics["is_loyalty"]
        .map({
            True: "Loyalty Members",
            False: "Non-Members"
        })
    )

    loyalty_filtered = customer_metrics[
        customer_metrics["loyalty_group"].isin(loyalty_groups)
    ].copy()

    if loyalty_filtered.empty:
        st.warning("Select at least one loyalty status to view the metrics.")

    else:
        # Identify repeat customers
        loyalty_filtered["is_repeat_customer"] = (
            loyalty_filtered["total_orders"] > 1
        )

        # Calculate customer-level metrics by loyalty group
        loyalty_summary = (
            loyalty_filtered
            .groupby("loyalty_group")
            .agg(
                total_customers=("user_id", "nunique"),
                avg_lifetime_spend=("lifetime_spend", "mean"),
                avg_orders_per_customer=("total_orders", "mean"),
                repeat_customers=("is_repeat_customer", "sum"),
                repeat_customer_rate=("is_repeat_customer", "mean")
            )
            .reset_index()
        )

        loyalty_summary["repeat_customer_rate"] *= 100

        # Display comparison table
        st.markdown("#### Loyalty vs. Non-Loyalty Customer Metrics")

        st.dataframe(
            loyalty_summary,
            width="stretch",
            hide_index=True,
            column_config={
                "loyalty_group": st.column_config.TextColumn(
                    "Loyalty Status"
                ),
                "total_customers": st.column_config.NumberColumn(
                    "Total Customers",
                    format="%d"
                ),
                "avg_lifetime_spend": st.column_config.NumberColumn(
                    "Avg. Lifetime Spend / Customer",
                    format="$%.2f"
                ),
                "avg_orders_per_customer": st.column_config.NumberColumn(
                    "Avg. Orders / Customer",
                    format="%.2f"
                ),
                "repeat_customers": st.column_config.NumberColumn(
                    "Repeat Customers",
                    format="%d"
                ),
                "repeat_customer_rate": st.column_config.NumberColumn(
                    "Repeat Customer Rate",
                    format="%.2f%%"
                )
            }
        )


# RESTAURANT PERFORMANCE
elif dashboard_section == "Restaurant Performance":

    st.header("Restaurant Performance")
    st.divider()

    # 8. Top-Performing Locations

    # Prepare restaurant-level source data
    restaurant_df = df[
        [
            "restaurant_id",
            "order_id",
            "revenue",
            "creation_time_utc",
            "item_price",
            "item_quantity",
            "user_id"
        ]
    ].copy()

    restaurant_df["revenue"] = pd.to_numeric(
        restaurant_df["revenue"], errors="coerce"
    )

    restaurant_df["creation_time_utc"] = pd.to_datetime(
        restaurant_df["creation_time_utc"],
        errors="coerce",
        utc=True
    )

    restaurant_df["restaurant_id"] = (
        restaurant_df["restaurant_id"].fillna("Unknown").astype(str)
    )

    restaurant_df = restaurant_df.dropna(
        subset=["order_id", "revenue", "creation_time_utc"]
    )

    # Aggregate line items into individual orders
    restaurant_orders = (
        restaurant_df
        .groupby(["restaurant_id", "order_id"], as_index=False)
        .agg(
            order_revenue=("revenue", "sum"),
            order_date=("creation_time_utc", "min")
        )
    )

    # Calculate restaurant-level revenue and average order value
    restaurant_performance = (
        restaurant_orders
        .groupby("restaurant_id")
        .agg(
            total_revenue=("order_revenue", "sum"),
            total_orders=("order_id", "nunique"),
            average_order_value=("order_revenue", "mean")
        )
        .reset_index()
    )

    # Calculate average orders per active day
    restaurant_orders["sales_day"] = (
        restaurant_orders["order_date"].dt.date
    )

    daily_orders = (
        restaurant_orders
        .groupby(["restaurant_id", "sales_day"])["order_id"]
        .nunique()
        .groupby("restaurant_id")
        .mean()
        .rename("avg_orders_per_day")
    )

    # Calculate average orders per active week
    restaurant_orders["sales_week"] = (
        restaurant_orders["order_date"]
        .dt.to_period("W-SUN")
    )

    weekly_orders = (
        restaurant_orders
        .groupby(["restaurant_id", "sales_week"])["order_id"]
        .nunique()
        .groupby("restaurant_id")
        .mean()
        .rename("avg_orders_per_week")
    )

    # Calculate average orders per active month
    restaurant_orders["sales_month"] = (
        restaurant_orders["order_date"]
        .dt.to_period("M")
    )

    monthly_orders = (
        restaurant_orders
        .groupby(["restaurant_id", "sales_month"])["order_id"]
        .nunique()
        .groupby("restaurant_id")
        .mean()
        .rename("avg_orders_per_month")
    )

    # Combine all restaurant metrics
    restaurant_performance = (
        restaurant_performance
        .join(daily_orders, on="restaurant_id")
        .join(weekly_orders, on="restaurant_id")
        .join(monthly_orders, on="restaurant_id")
    )

    # Rank restaurants by total revenue
    restaurant_performance = (
        restaurant_performance
        .sort_values("total_revenue", ascending=False)
        .reset_index(drop=True)
    )

    restaurant_performance.insert(
        0,
        "revenue_rank",
        range(1, len(restaurant_performance) + 1)
    )

    # Shared formatting for all restaurant tables
    restaurant_column_config = {
        "revenue_rank": st.column_config.NumberColumn(
            "Revenue Rank",
            format="%d"
        ),
        "restaurant_id": st.column_config.TextColumn(
            "Restaurant ID"
        ),
        "total_revenue": st.column_config.NumberColumn(
            "Total Revenue",
            format="$%.2f"
        ),
        "total_orders": st.column_config.NumberColumn(
            "Total Orders",
            format="%d"
        ),
        "average_order_value": st.column_config.NumberColumn(
            "Average Order Value",
            format="$%.2f"
        ),
        "avg_orders_per_day": st.column_config.NumberColumn(
            "Avg. Orders / Day",
            format="%.2f"
        ),
        "avg_orders_per_week": st.column_config.NumberColumn(
            "Avg. Orders / Week",
            format="%.2f"
        ),
        "avg_orders_per_month": st.column_config.NumberColumn(
            "Avg. Orders / Month",
            format="%.2f"
        )
    }

    # Helper function for revenue charts
    def display_revenue_chart(chart_df, chart_title, ascending=True):

        chart_df = chart_df.sort_values(
            "total_revenue", ascending=ascending
        ).copy()

        fig = px.bar(
            chart_df,
            x="total_revenue",
            y="restaurant_id",
            orientation="h",
            title=chart_title,
            labels={
                "total_revenue": "Total Revenue",
                "restaurant_id": "Restaurant ID"
            },
            text="total_revenue"
        )

        fig.update_traces(
            texttemplate="$%{x:,.2f}",
            textposition="outside",
            cliponaxis=False
        )

        fig.update_layout(
            xaxis_title="Total Revenue ($)",
            yaxis_title="Restaurant ID",
            xaxis_tickprefix="$",
            xaxis_tickformat=",.0f",
            yaxis=dict(
                categoryorder="array",
                categoryarray=chart_df["restaurant_id"].tolist(),
                autorange="reversed"
            ),
            height=450,
            margin=dict(r=100)
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

    # LOCATION PERFORMANCE RANKINGS
    st.markdown("### Location Performance Rankings")

    st.dataframe(
        restaurant_performance,
        width="stretch",
        hide_index=True,
        column_config=restaurant_column_config
    )

    # TOP 10 LOCATIONS
    st.markdown("#### Top 10 Revenue-Generating Locations")

    top_10_restaurants = restaurant_performance.head(10).copy()

    display_revenue_chart(
        top_10_restaurants,
        "Top 10 Locations by Total Revenue",
        ascending=False
    )

    st.dataframe(
            top_10_restaurants,
            width="stretch",
            hide_index=True,
            column_config=restaurant_column_config
    )

    # BOTTOM 10 LOCATIONS
    st.markdown("#### Bottom 10 Revenue-Generating Locations")

    bottom_10_restaurants = (
        restaurant_performance
        .tail(10)
        .sort_values("total_revenue", ascending=True)
        .copy()
    )

    display_revenue_chart(
            bottom_10_restaurants,
            "Bottom 10 Locations by Total Revenue",
            ascending=True
    )

    st.dataframe(
        bottom_10_restaurants,
        width="stretch",
        hide_index=True,
        column_config=restaurant_column_config
    )
    
    # RESTAURANT-LEVEL ANOMALY ANALYSIS
    st.markdown("---")
    st.markdown("### Restaurant-Level Anomaly Analysis")

    st.markdown(
        "Review unusual line items by restaurant, using the same "
        "price and quantity thresholds applied during SQL diagnostics."
    )

    # Convert anomaly fields to numeric
    anomaly_df = restaurant_df.copy()

    anomaly_df["item_price"] = pd.to_numeric(
        anomaly_df["item_price"], errors="coerce"
    )

    anomaly_df["item_quantity"] = pd.to_numeric(
        anomaly_df["item_quantity"], errors="coerce"
    )

    # Define anomaly conditions
    anomaly_df["high_price_flag"] = (
        anomaly_df["item_price"] > 500
    )

    anomaly_df["high_quantity_flag"] = (
        anomaly_df["item_quantity"] > 100
    )

    anomaly_df["flagged_flag"] = (
        anomaly_df["high_price_flag"]
        | anomaly_df["high_quantity_flag"]
    )

    anomaly_df["missing_user_flag"] = (
        anomaly_df["user_id"].isna()
    )

    # Aggregate anomaly statistics by restaurant
    anomaly_summary = (
        anomaly_df
        .groupby("restaurant_id")
        .agg(
            total_records=("restaurant_id", "size"),
            flagged_records=("flagged_flag", "sum"),
            high_price_records=("high_price_flag", "sum"),
            high_quantity_records=("high_quantity_flag", "sum"),
            missing_user_records=("missing_user_flag", "sum")
        )
        .reset_index()
    )

    # Calculate percentage of records flagged
    anomaly_summary["flagged_percentage"] = (
        anomaly_summary["flagged_records"]
        / anomaly_summary["total_records"]
        * 100
    )

    # Match SQL query: only show restaurants with flagged records
    anomaly_summary = (
        anomaly_summary[
            anomaly_summary["flagged_records"] > 0
        ]
        .sort_values("flagged_percentage", ascending=False)
        .reset_index(drop=True)
    )

    # Display anomaly summary
    st.dataframe(
        anomaly_summary,
        width="stretch",
        hide_index=True,
        column_config={
            "restaurant_id": st.column_config.TextColumn(
                "Restaurant ID"
            ),
            "total_records": st.column_config.NumberColumn(
                "Total Records",
                format="%d"
            ),
            "flagged_records": st.column_config.NumberColumn(
                "Flagged Records",
                format="%d"
            ),
            "flagged_percentage": st.column_config.NumberColumn(
                "Flagged Percentage",
                format="%.4f%%"
            ),
            "high_price_records": st.column_config.NumberColumn(
                "High-Price Records",
                format="%d"
            ),
            "high_quantity_records": st.column_config.NumberColumn(
                "High-Quantity Records",
                format="%d"
            ),
            "missing_user_records": st.column_config.NumberColumn(
                "Missing User Records",
                format="%d"
            )
        }
    )




# DATA QUALITY & DIAGNOSTICS
elif dashboard_section == "Data Quality & Diagnostics":

    st.header("Data Quality & Diagnostics")

    st.divider()

    st.caption(
        "Investigative metrics and data validation "
        "used to assess the reliability of dashboard insights."
    )

    # Data Quality Check
    # Investigate highest-value customers

    # Prepare order-level data
    diagnostic_df = df[
        [
            "user_id",
            "order_id",
            "restaurant_id",
            "creation_time_utc",
            "revenue"
        ]
    ].copy()

    diagnostic_df["revenue"] = pd.to_numeric(
        diagnostic_df["revenue"], errors="coerce"
    )

    diagnostic_df["creation_time_utc"] = pd.to_datetime(
        diagnostic_df["creation_time_utc"],
        errors="coerce"
    )

    diagnostic_df = diagnostic_df.dropna(
        subset=["user_id", "order_id", "revenue"]
    )

    # Aggregate revenue at the individual order level
    customer_orders = (
        diagnostic_df
        .groupby(["user_id", "order_id"], as_index=False)
        .agg(
            order_revenue=("revenue", "sum"),
            order_date=("creation_time_utc", "min")
        )
    )

    # Summarize customer purchasing behavior
    customer_diagnostics = (
        customer_orders
        .groupby("user_id", as_index=False)
        .agg(
            total_spend=("order_revenue", "sum"),
            total_orders=("order_id", "nunique"),
            avg_order_value=("order_revenue", "mean"),
            max_order_value=("order_revenue", "max"),
            first_purchase=("order_date", "min"),
            last_purchase=("order_date", "max")
        )
    )

    # Count distinct restaurants per customer
    restaurant_counts = (
        diagnostic_df
        .groupby("user_id")["restaurant_id"]
        .nunique()
        .reset_index(name="restaurant_count")
    )

    customer_diagnostics = customer_diagnostics.merge(
        restaurant_counts,
        on="user_id",
        how="left"
    )

    # Display top 10 customers
    top_customer_diagnostics = (
        customer_diagnostics
        .nlargest(10, "total_spend")
        .sort_values("total_spend", ascending=False)
    )

    st.subheader("Top 10 Customer Spending Diagnostics")

    st.dataframe(
        top_customer_diagnostics,
        width="stretch",
        hide_index=True,
        column_config={
            "total_spend": st.column_config.NumberColumn(
                "Total Spend", format="$%.2f"
            ),
            "avg_order_value": st.column_config.NumberColumn(
                "Average Order Value", format="$%.2f"
            ),
            "max_order_value": st.column_config.NumberColumn(
                "Largest Order", format="$%.2f"
            )
        }
    )

    # Check for duplicate order-item combinations
    duplicate_items = df.duplicated(
        subset=["order_id", "lineitem_id"]
    ).sum()

    st.write(f"Duplicate order items: {duplicate_items:,}")


    # Investigate highest-revenue individual orders

    # Aggregate revenue at the order level
    order_diagnostics = (
        df
        .groupby(
            ["user_id", "order_id"],
            as_index=False
        )
        .agg(
            order_revenue=("revenue", "sum"),
            item_count=("lineitem_id", "nunique"),
            restaurant_count=("restaurant_id", "nunique"),
            order_date=("creation_time_utc", "min")
        )
    )

    # Identify the 20 largest orders
    top_orders = (
        order_diagnostics
        .nlargest(20, "order_revenue")
        .sort_values("order_revenue", ascending=False)
    )

    st.subheader("Top 20 Highest-Revenue Orders")

    st.dataframe(
        top_orders,
        width="stretch",
        hide_index=True,
        column_config={
            "order_revenue": st.column_config.NumberColumn(
                "Order Revenue",
                format="$%.2f"
            ),
            "item_count": st.column_config.NumberColumn(
                "Number of Items"
            ),
            "restaurant_count": st.column_config.NumberColumn(
                "Restaurants"
            )
        }
    )


    # Identify the five largest individual orders
    largest_order_ids = top_orders.head(5)["order_id"].tolist()

    # Retrieve individual line items associated with those orders
    largest_order_items = (
        df[df["order_id"].isin(largest_order_ids)]
        [
            [
                "user_id",
                "restaurant_id",
                "order_id",
                "lineitem_id",
                "item_category",
                "item_price",
                "item_quantity",
                "option_price",
                "revenue"
            ]
        ]
        .sort_values(
            ["order_id", "revenue"],
            ascending=[True, False]
        )
    )

    st.subheader("Line-Item Breakdown of Largest Orders")

    st.dataframe(
        largest_order_items,
        width="stretch",
        hide_index=True,
        column_config={
            "item_price": st.column_config.NumberColumn(
                "Item Price",
                format="$%.2f"
            ),
            "option_price": st.column_config.NumberColumn(
                "Option Price",
                format="$%.2f"
            ),
            "revenue": st.column_config.NumberColumn(
                "Line-Item Revenue",
                format="$%.2f"
            )
        }
    )

    # Investigate Silver-layer item prices and quantities

    silver_data = "s3://globalpartners-project-sampollack/silver/order-items/"

    silver_df = load_parquets(silver_data)

    # Calculate base item revenue
    silver_df["calculated_revenue"] = (
        silver_df["item_price"] * silver_df["item_quantity"]
    )

    # Display the 20 highest-value line items
    silver_top_items = (
        silver_df
        .nlargest(20, "calculated_revenue")
        [
            [
                "user_id",
                "order_id",
                "lineitem_id",
                "restaurant_id",
                "item_category",
                "item_price",
                "item_quantity",
                "calculated_revenue"
            ]
        ]
    )

    st.subheader("Silver Layer: Highest-Value Line Items")

    st.dataframe(
        silver_top_items,
        width="stretch",
        hide_index=True,
        column_config={
            "item_price": st.column_config.NumberColumn(
                "Item Price", format="$%.2f"
            ),
            "calculated_revenue": st.column_config.NumberColumn(
                "Calculated Revenue", format="$%.2f"
            )
        }
    )


    # Compare Bronze and Silver order-item records

    bronze_path = (
        "s3://globalpartners-project-sampollack/bronze/order_items/"
    )

    bronze_df = load_parquets(bronze_path)

    # Normalize column names
    bronze_df.columns = bronze_df.columns.str.lower()
    silver_df.columns = silver_df.columns.str.lower()

    # Identify the highest-value Silver records
    silver_top = (
        silver_df
        .nlargest(20, "calculated_revenue")
        .copy()
    )

    # Columns to compare
    comparison_columns = [
        "lineitem_id",
        "order_id",
        "item_category",
        "item_price",
        "item_quantity"
    ]

    # Keep only columns available in both datasets
    available_columns = [
        col for col in comparison_columns
        if col in bronze_df.columns
        and col in silver_df.columns
    ]

    # Prepare Bronze records
    bronze_comparison = (
        bronze_df[available_columns]
        .copy()
    )

    # Prepare Silver records
    silver_comparison = (
        silver_top[available_columns]
        .copy()
    )

    # Compare using lineitem_id
    comparison_df = silver_comparison.merge(
        bronze_comparison,
        on="lineitem_id",
        how="left",
        suffixes=("_silver", "_bronze"),
        indicator=True
    )

    st.subheader("Bronze vs. Silver Comparison")

    st.dataframe(
        comparison_df,
        width="stretch",
        hide_index=True
    )

    st.write(
        "Records matched in Bronze:",
        (comparison_df["_merge"] == "both").sum()
    )   