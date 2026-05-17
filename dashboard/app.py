import os
import streamlit as st
import pandas as pd
from pymongo import MongoClient
import plotly.express as px
import plotly.graph_objects as go
from streamlit_autorefresh import st_autorefresh


# ============================================================
# MongoDB Configuration
# ============================================================

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
DB_NAME = os.getenv("DB_NAME", "energy_project")

client = MongoClient(MONGO_URI)
db = client[DB_NAME]

spark_district_collection = db["spark_district_consumption"]
spark_alerts_collection = db["spark_alerts"]
spark_cycle_collection = db["spark_cycle_metadata"]

weather_collection = db["weather_data"]
rss_collection = db["rss_industrial_news"]

data_quality_collection = db["data_quality_reports"]
data_quality_alerts_collection = db["data_quality_alerts"]
bias_collection = db["data_quality_bias_reports"]


# ============================================================
# Streamlit Page Configuration
# ============================================================

st.set_page_config(
    page_title="Tetouan Smart Energy Dashboard",
    page_icon="⚡",
    layout="wide",
)

st.title("⚡ Tetouan Smart Energy Dashboard - Spark Streaming")

st.markdown(
    """
    Dashboard alimenté par **Spark Structured Streaming**.  
    Pipeline principal : Smart Meters → Kafka → Spark → MongoDB → Dashboard.
    """
)


# ============================================================
# Sidebar Settings
# ============================================================

st.sidebar.header("Dashboard Settings")

refresh_seconds = st.sidebar.slider(
    "Refresh interval seconds",
    min_value=3,
    max_value=60,
    value=5,
)

st_autorefresh(
    interval=refresh_seconds * 1000,
    key="spark_dashboard_autorefresh",
)


# ============================================================
# Data Loading Functions
# ============================================================

@st.cache_data(ttl=5)
def load_spark_district_data():
    data = list(
        spark_district_collection
        .find()
        .sort("processed_at", -1)
        .limit(2000)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "processed_at" in df.columns:
        df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")

    if "cycle_id" in df.columns:
        df["cycle_id"] = pd.to_numeric(df["cycle_id"], errors="coerce")

    return df.sort_values(["cycle_id", "district"])


@st.cache_data(ttl=5)
def load_spark_alerts():
    data = list(
        spark_alerts_collection
        .find()
        .sort("created_at", -1)
        .limit(500)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")

    if "cycle_id" in df.columns:
        df["cycle_id"] = pd.to_numeric(df["cycle_id"], errors="coerce")

    return df


@st.cache_data(ttl=5)
def load_spark_cycles():
    data = list(
        spark_cycle_collection
        .find()
        .sort("cycle_id", -1)
        .limit(100)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "cycle_id" in df.columns:
        df["cycle_id"] = pd.to_numeric(df["cycle_id"], errors="coerce")

    return df.sort_values("cycle_id")


@st.cache_data(ttl=10)
def load_weather_data():
    data = list(
        weather_collection
        .find()
        .sort("processed_at", -1)
        .limit(200)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "processed_at" in df.columns:
        df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")

    return df.sort_values("processed_at")


@st.cache_data(ttl=10)
def load_rss_data():
    data = list(
        rss_collection
        .find()
        .sort("processed_at", -1)
        .limit(200)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "processed_at" in df.columns:
        df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")

    return df.sort_values("processed_at")


@st.cache_data(ttl=10)
def load_data_quality_reports():
    data = list(
        data_quality_collection
        .find()
        .sort("cycle_id", -1)
        .limit(100)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "cycle_id" in df.columns:
        df["cycle_id"] = pd.to_numeric(df["cycle_id"], errors="coerce")

    if "processed_at" in df.columns:
        df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")

    return df.sort_values("cycle_id")


@st.cache_data(ttl=10)
def load_data_quality_alerts():
    data = list(
        data_quality_alerts_collection
        .find()
        .sort("created_at", -1)
        .limit(300)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "cycle_id" in df.columns:
        df["cycle_id"] = pd.to_numeric(df["cycle_id"], errors="coerce")

    if "created_at" in df.columns:
        df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce")

    return df


@st.cache_data(ttl=10)
def load_bias_reports():
    data = list(
        bias_collection
        .find()
        .sort("processed_at", -1)
        .limit(1000)
    )

    if not data:
        return pd.DataFrame()

    df = pd.DataFrame(data)

    if "_id" in df.columns:
        df["_id"] = df["_id"].astype(str)

    if "cycle_id" in df.columns:
        df["cycle_id"] = pd.to_numeric(df["cycle_id"], errors="coerce")

    if "processed_at" in df.columns:
        df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")

    return df


district_df = load_spark_district_data()
alerts_df = load_spark_alerts()
cycles_df = load_spark_cycles()
weather_df = load_weather_data()
rss_df = load_rss_data()
quality_df = load_data_quality_reports()
quality_alerts_df = load_data_quality_alerts()
bias_df = load_bias_reports()


# ============================================================
# Empty State
# ============================================================

if district_df.empty:
    st.warning(
        "No Spark district data found yet. Wait until Spark receives data from Kafka."
    )

    st.info(
        "Check logs with:\n\n"
        "`sudo docker logs -f spark-streaming-job`\n\n"
        "`sudo docker logs -f tetouan-simulator`"
    )

    st.stop()


# ============================================================
# Cycle Selection
# ============================================================

st.sidebar.header("Cycle Selection")

completed_cycles = (
    district_df["cycle_id"]
    .dropna()
    .astype(int)
    .sort_values()
    .unique()
    .tolist()
)

selected_cycle = st.sidebar.selectbox(
    "Select cycle",
    completed_cycles,
    index=len(completed_cycles) - 1,
)

cycle_df = district_df[district_df["cycle_id"] == selected_cycle].copy()

available_districts = sorted(cycle_df["district"].dropna().unique().tolist())

selected_districts = st.sidebar.multiselect(
    "Districts",
    available_districts,
    default=available_districts,
)

cycle_df = cycle_df[cycle_df["district"].isin(selected_districts)]

history_df = district_df[
    district_df["district"].isin(selected_districts)
].copy()


# ============================================================
# Cycle Status
# ============================================================

cycle_status = "unknown"

if not cycles_df.empty:
    selected_cycle_status = cycles_df[cycles_df["cycle_id"] == selected_cycle]

    if not selected_cycle_status.empty and "status" in selected_cycle_status.columns:
        cycle_status = selected_cycle_status.iloc[0]["status"]

st.info(
    f"Showing Spark aggregation for cycle {selected_cycle}. "
    f"Cycle status: {cycle_status}. "
    f"Districts received: {cycle_df['district'].nunique()}/18."
)


# ============================================================
# KPI Section
# ============================================================

st.subheader(f"Spark Aggregated Consumption - Cycle {selected_cycle}")

total_energy = cycle_df["total_energy_consumption"].sum()
avg_voltage = cycle_df["avg_voltage"].mean()
total_meters = cycle_df["total_meters"].sum()
risk_count = cycle_df[cycle_df["district_status"] != "normal"].shape[0]
district_count = cycle_df["district"].nunique()

col1, col2, col3, col4, col5 = st.columns(5)

col1.metric("Total Energy", f"{total_energy:,.2f} kWh")
col2.metric("Average Voltage", f"{avg_voltage:.2f} V")
col3.metric("Smart Meters Processed", f"{int(total_meters):,}")
col4.metric("Districts Received", f"{district_count}/18")
col5.metric("Districts With Risk", risk_count)


# ============================================================
# Map
# ============================================================

st.subheader("Tetouan District Consumption Map - Spark")

fig_map = px.scatter_mapbox(
    cycle_df,
    lat="latitude",
    lon="longitude",
    size="total_energy_consumption",
    color="district_status",
    hover_name="district",
    hover_data={
        "zone_type": True,
        "total_energy_consumption": True,
        "avg_voltage": True,
        "avg_current": True,
        "total_meters": True,
        "overload_count": True,
        "voltage_drop_count": True,
        "latitude": False,
        "longitude": False,
    },
    zoom=11,
    height=600,
    title=f"Tetouan Energy Consumption Map - Cycle {selected_cycle}",
)

fig_map.update_layout(mapbox_style="open-street-map")
fig_map.update_layout(margin={"r": 0, "t": 40, "l": 0, "b": 0})

st.plotly_chart(fig_map, use_container_width=True)


# ============================================================
# Bar Chart by District
# ============================================================

st.subheader("Energy Consumption by District")

fig_bar = px.bar(
    cycle_df.sort_values("total_energy_consumption", ascending=False),
    x="district",
    y="total_energy_consumption",
    color="zone_type",
    title=f"Spark District Consumption - Cycle {selected_cycle}",
    labels={
        "district": "District",
        "total_energy_consumption": "Energy Consumption kWh",
        "zone_type": "Zone Type",
    },
)

fig_bar.update_layout(xaxis_tickangle=-45)

st.plotly_chart(fig_bar, use_container_width=True)


# ============================================================
# Heatmap by Time / Hour
# ============================================================

st.subheader("Consumption Heatmap by Time")

heatmap_df = history_df.copy()

if "processed_at" in heatmap_df.columns:
    heatmap_df["processed_at"] = pd.to_datetime(
        heatmap_df["processed_at"],
        errors="coerce"
    )

    heatmap_df = heatmap_df.dropna(subset=["processed_at"])

    if heatmap_df.empty:
        st.warning("No valid timestamp values found for the heatmap.")
    else:
        heatmap_df["time_label"] = heatmap_df["processed_at"].dt.strftime(
            "%Y-%m-%d %H:%M"
        )

        heatmap_pivot_df = (
            heatmap_df
            .groupby(["time_label", "district"], as_index=False)
            .agg(
                total_energy_consumption=("total_energy_consumption", "sum")
            )
        )

        fig_heatmap = px.density_heatmap(
            heatmap_pivot_df,
            x="time_label",
            y="district",
            z="total_energy_consumption",
            title="Energy Consumption Heatmap by Time and District",
            labels={
                "time_label": "Time",
                "district": "District",
                "total_energy_consumption": "Consumption kWh",
            },
            color_continuous_scale=[
                [0.0, "green"],
                [0.5, "yellow"],
                [1.0, "red"],
            ],
        )

        fig_heatmap.update_layout(
            xaxis_tickangle=-45,
            coloraxis_colorbar=dict(
                title="kWh"
            )
        )

        st.plotly_chart(fig_heatmap, use_container_width=True)

else:
    st.warning("No processed_at column found for time-based heatmap.")


# ============================================================
# Real Consumption vs Simple Prediction
# ============================================================

st.subheader("Real Consumption vs Simple Prediction")

prediction_district = st.selectbox(
    "Select district for prediction curve",
    available_districts,
)

prediction_df = district_df[district_df["district"] == prediction_district].copy()
prediction_df = prediction_df.sort_values("cycle_id")

prediction_df["real_consumption"] = prediction_df["total_energy_consumption"]

prediction_df["predicted_consumption"] = (
    prediction_df["real_consumption"]
    .rolling(window=3, min_periods=1)
    .mean()
    .shift(1)
)

prediction_df["predicted_consumption"] = prediction_df["predicted_consumption"].fillna(
    prediction_df["real_consumption"]
)

fig_prediction = go.Figure()

fig_prediction.add_trace(
    go.Scatter(
        x=prediction_df["cycle_id"],
        y=prediction_df["real_consumption"],
        mode="lines+markers",
        name="Real Consumption",
    )
)

fig_prediction.add_trace(
    go.Scatter(
        x=prediction_df["cycle_id"],
        y=prediction_df["predicted_consumption"],
        mode="lines+markers",
        name="Predicted Consumption",
    )
)

fig_prediction.update_layout(
    title=f"Real vs Predicted Consumption - {prediction_district}",
    xaxis_title="Cycle ID",
    yaxis_title="Energy Consumption kWh",
)

st.plotly_chart(fig_prediction, use_container_width=True)


# ============================================================
# Spark Alerts
# ============================================================

st.subheader("Spark Alerts")

cycle_alerts = (
    alerts_df[alerts_df["cycle_id"] == selected_cycle]
    if not alerts_df.empty and "cycle_id" in alerts_df.columns
    else pd.DataFrame()
)

if cycle_alerts.empty:
    st.success("No Spark alert detected for this cycle.")
else:
    for _, row in cycle_alerts.iterrows():
        st.error(
            f"{row['district']} | {row['alert_type']} | "
            f"Consumption={row['total_energy_consumption']:.2f} kWh | "
            f"Voltage={row['avg_voltage']:.2f} V"
        )

    st.dataframe(cycle_alerts, use_container_width=True)


# ============================================================
# Voltage Monitoring
# ============================================================

st.subheader("Average Voltage by District")

fig_voltage = px.line(
    history_df.sort_values("cycle_id"),
    x="cycle_id",
    y="avg_voltage",
    color="district",
    title="Average Voltage Evolution by Cycle",
    labels={
        "cycle_id": "Cycle",
        "avg_voltage": "Average Voltage V",
        "district": "District",
    },
)

st.plotly_chart(fig_voltage, use_container_width=True)


# ============================================================
# Zone Type Analysis
# ============================================================

st.subheader("Consumption by Zone Type")

zone_type_df = (
    cycle_df
    .groupby("zone_type", as_index=False)
    .agg(
        total_energy_consumption=("total_energy_consumption", "sum"),
        avg_voltage=("avg_voltage", "mean"),
        total_meters=("total_meters", "sum"),
    )
)

fig_zone = px.pie(
    zone_type_df,
    names="zone_type",
    values="total_energy_consumption",
    title=f"Energy Consumption Share by Zone Type - Cycle {selected_cycle}",
)

st.plotly_chart(fig_zone, use_container_width=True)


# ============================================================
# Weather Data Section
# ============================================================

st.subheader("Weather Data")

if weather_df.empty:
    st.info("No weather data found yet.")
else:
    latest_weather = weather_df.tail(1).iloc[0]

    wcol1, wcol2, wcol3, wcol4 = st.columns(4)

    wcol1.metric("Temperature", f"{latest_weather.get('temperature', 0):.2f} °C")
    wcol2.metric("Humidity", f"{latest_weather.get('humidity', 0):.2f} %")
    wcol3.metric("Cloudiness", f"{latest_weather.get('cloudiness', 0):.2f} %")
    wcol4.metric("Wind Speed", f"{latest_weather.get('wind_speed', 0):.2f} km/h")

    fig_weather = px.line(
        weather_df,
        x="processed_at",
        y="temperature",
        title="Temperature Evolution",
        labels={
            "processed_at": "Time",
            "temperature": "Temperature °C",
        },
    )

    st.plotly_chart(fig_weather, use_container_width=True)

    with st.expander("Latest Weather Records"):
        st.dataframe(weather_df.tail(20), use_container_width=True)


# ============================================================
# RSS / Industrial News Section
# ============================================================

st.subheader("RSS / Technical News")

if rss_df.empty:
    st.info("No RSS / industrial news data found yet.")
else:
    latest_news = rss_df.sort_values("processed_at", ascending=False).head(10)

    for _, row in latest_news.iterrows():
        st.markdown(
            f"""
            **{row.get('title', 'No title')}**  
            District: `{row.get('district', 'unknown')}` | 
            Category: `{row.get('category', 'unknown')}` | 
            Severity: `{row.get('severity', 'unknown')}`  
            {row.get('description', '')}
            """
        )

    with st.expander("All RSS Records"):
        st.dataframe(rss_df.tail(50), use_container_width=True)


# ============================================================
# Data Quality Framework
# ============================================================

st.subheader("Data Quality Framework")

if quality_df.empty:
    st.info("No data quality reports found yet.")
else:
    current_quality = quality_df[quality_df["cycle_id"] == selected_cycle]

    if current_quality.empty:
        latest_quality = quality_df.sort_values("cycle_id").tail(1).iloc[0]
    else:
        latest_quality = current_quality.iloc[0]

    qcol1, qcol2, qcol3, qcol4, qcol5 = st.columns(5)

    qcol1.metric(
        "Quality Score",
        f"{latest_quality.get('quality_score', 0):.2f} %"
    )

    qcol2.metric(
        "Total Records",
        f"{int(latest_quality.get('total_records', 0)):,}"
    )

    qcol3.metric(
        "Invalid Records",
        f"{int(latest_quality.get('invalid_records_count', 0)):,}"
    )

    qcol4.metric(
        "Duplicates",
        f"{int(latest_quality.get('duplicate_count', 0)):,}"
    )

    qcol5.metric(
        "Status",
        str(latest_quality.get("quality_status", "unknown"))
    )

    fig_quality = px.line(
        quality_df.sort_values("cycle_id"),
        x="cycle_id",
        y="quality_score",
        title="Data Quality Score by Cycle",
        labels={
            "cycle_id": "Cycle",
            "quality_score": "Quality Score %",
        },
    )

    st.plotly_chart(fig_quality, use_container_width=True)

    if not quality_alerts_df.empty:
        cycle_quality_alerts = quality_alerts_df[
            quality_alerts_df["cycle_id"] == selected_cycle
        ]

        if cycle_quality_alerts.empty:
            st.success("No data quality alert detected for this cycle.")
        else:
            st.warning("Data quality alerts detected:")
            st.dataframe(cycle_quality_alerts, use_container_width=True)

    with st.expander("Data Quality Reports"):
        st.dataframe(quality_df, use_container_width=True)


# ============================================================
# Bias Report
# ============================================================

st.subheader("Bias / Distribution Analysis")

if bias_df.empty:
    st.info("No bias reports found yet.")
else:
    cycle_bias_df = bias_df[bias_df["cycle_id"] == selected_cycle].copy()

    if cycle_bias_df.empty:
        st.info("No bias report for selected cycle yet.")
    else:
        fig_bias = px.bar(
            cycle_bias_df.sort_values("meter_share_percent", ascending=False),
            x="district",
            y="meter_share_percent",
            color="zone_type",
            title=f"Meter Share by District - Cycle {selected_cycle}",
            labels={
                "district": "District",
                "meter_share_percent": "Meter Share %",
                "zone_type": "Zone Type",
            },
        )

        fig_bias.update_layout(xaxis_tickangle=-45)

        st.plotly_chart(fig_bias, use_container_width=True)

        with st.expander("Bias Report Table"):
            st.dataframe(cycle_bias_df, use_container_width=True)


# ============================================================
# Tables
# ============================================================

st.subheader("Spark District Aggregations")

columns = [
    "cycle_id",
    "district",
    "zone_type",
    "total_energy_consumption",
    "avg_voltage",
    "avg_current",
    "total_meters",
    "overload_count",
    "voltage_drop_count",
    "quality_score",
    "district_status",
    "processed_at",
]

existing_columns = [c for c in columns if c in cycle_df.columns]

st.dataframe(
    cycle_df[existing_columns].sort_values("total_energy_consumption", ascending=False),
    use_container_width=True,
)


with st.expander("Spark Cycle Metadata"):
    if cycles_df.empty:
        st.info("No Spark cycle metadata yet.")
    else:
        st.dataframe(cycles_df, use_container_width=True)


# ============================================================
# Footer
# ============================================================

st.caption(
    f"Auto-refresh every {refresh_seconds} seconds. "
    f"Source: Spark Structured Streaming → MongoDB. "
    f"MongoDB: {MONGO_URI} | Database: {DB_NAME}"
)
