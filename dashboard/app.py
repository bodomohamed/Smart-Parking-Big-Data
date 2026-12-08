
import os
from datetime import datetime

import plotly.express as px
import streamlit as st
import pandas as pd
from pymongo import MongoClient


# ==========================================
# 1. PAGE CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="Smart Parking Dashboard",
    page_icon="🅿️",
    layout="wide",
    initial_sidebar_state="expanded"
)

st.markdown("""
<style>
    .main {
        background-color: #f7f9fc;
    }
    div[data-testid="stMetric"] {
        background-color: white;
        padding: 18px;
        border-radius: 12px;
        border: 1px solid #e5e7eb;
    }
    h1, h2, h3 {
        color: #172554;
    }
</style>
""", unsafe_allow_html=True)


# ==========================================
# 2. MONGODB CONNECTION
# ==========================================

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://localhost:27017"
)

DATABASE_NAME = os.getenv(
    "MONGO_DATABASE",
    "smart_parking"
)


@st.cache_resource
def get_database():
    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )
    client.admin.command("ping")
    return client[DATABASE_NAME]


@st.cache_data(ttl=30)
def load_collection(collection_name):
    db = get_database()

    records = list(
        db[collection_name].find(
            {},
            {"_id": 0}
        )
    )

    return pd.DataFrame(records)


# ==========================================
# 3. LOAD DATA
# ==========================================

st.title("🅿️ Smart Parking Dashboard")

st.caption(
    "Real-time Big Data Analytics | Kafka • NiFi • Spark • MongoDB"
)

if st.sidebar.button("🔄 Refresh Dashboard", use_container_width=True):
    load_collection.clear()
    st.rerun()

st.sidebar.title("Dashboard Controls")
st.sidebar.info("Data refresh interval: 30 seconds")

try:
    db = get_database()

    parking_df = load_collection("parking_analytics")
    peak_df = load_collection("peak_hours_analytics")
    section_df = load_collection("section_analytics")
    traffic_df = load_collection("traffic_analytics")

    status_df = load_collection("parking_status")

except Exception as error:
    st.error("Unable to connect to MongoDB.")
    st.code(str(error))
    st.info(
        "Make sure MongoDB is running on localhost:27017."
    )
    st.stop()


if parking_df.empty:
    st.warning("No parking analytics data found in MongoDB.")
    st.stop()


# ==========================================
# 4. DATA PREPARATION
# ==========================================

for df in [parking_df, peak_df, traffic_df]:
    if not df.empty and "Date" in df.columns:
        df["Date"] = pd.to_datetime(
            df["Date"],
            errors="coerce"
        )

if not section_df.empty:
    section_df = section_df.sort_values(
        "Section"
    )

parking_df["Hour"] = pd.to_numeric(
    parking_df["Hour"],
    errors="coerce"
)

parking_df = parking_df.dropna(
    subset=["Date", "Hour"]
)

parking_df["Hour"] = parking_df["Hour"].astype(int)

latest = parking_df.sort_values(
    ["Date", "Hour"]
).iloc[-1]

total_spots = int(latest["Total_Spots"])
occupied = int(latest["Occupied_Spots"])
vacant = int(latest["Vacant_Spots"])
unknown = int(latest.get("Unknown_Spots", 0))

occupancy_pct = float(
    latest["Occupancy_Pct"]
)

latest_timestamp = (
    f"{latest['Date'].strftime('%Y-%m-%d')} "
    f"| {int(latest['Hour']):02d}:00"
)


# ==========================================
# 5. SIDEBAR INFORMATION
# ==========================================

st.sidebar.success("MongoDB Connected")

st.sidebar.markdown("---")

st.sidebar.metric(
    "Stored Parking Events",
    f"{len(status_df):,}"
)

st.sidebar.metric(
    "Analytics Records",
    f"{len(parking_df):,}"
)

st.sidebar.caption(
    f"Latest analytics bucket: {latest_timestamp}"
)


# ==========================================
# 6. MAIN PARKING METRICS
# ==========================================

st.header("Parking Overview")

st.caption(
    f"Latest observed parking snapshot: {latest_timestamp}"
)

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Total Capacity",
    f"{total_spots:,}"
)

col2.metric(
    "Occupied Spots",
    f"{occupied:,}",
    delta=f"{occupancy_pct:.2f}% occupancy"
)

col3.metric(
    "Vacant Spots",
    f"{vacant:,}"
)

col4.metric(
    "Unknown Spots",
    f"{unknown:,}"
)

st.markdown("---")


# ==========================================
# 7. PARKING OCCUPANCY CHART
# ==========================================

st.header("📊 Parking Occupancy Over Time")

if not parking_df.empty:

    occupancy_chart = parking_df.copy()

    occupancy_chart["Date_Hour"] = (
        occupancy_chart["Date"].dt.strftime("%Y-%m-%d")
        + " "
        + occupancy_chart["Hour"].astype(str).str.zfill(2)
        + ":00"
    )

    occupancy_chart = occupancy_chart.sort_values(
        ["Date", "Hour"]
    )

    occupancy_chart = occupancy_chart.set_index(
        "Date_Hour"
    )

    chart_columns = [
        "Occupied_Spots",
        "Vacant_Spots",
        "Unknown_Spots"
    ]

    for column in chart_columns:
        if column not in occupancy_chart.columns:
            occupancy_chart[column] = 0

    st.line_chart(
        occupancy_chart[chart_columns],
        use_container_width=True
    )

    st.caption(
        "Shows occupied, vacant and unknown spots "
        "for each observed date/hour."
    )


# ==========================================
# 8. PEAK HOURS
# ==========================================

st.markdown("---")
st.header("⏰ Peak Parking Hours")

if not peak_df.empty:

    peak_df["Hour"] = pd.to_numeric(
        peak_df["Hour"],
        errors="coerce"
    )

    peak_summary = (
        peak_df.groupby("Hour")[
            "Occupied_Spot_Readings"
        ]
        .sum()
        .reset_index()
        .sort_values("Hour")
    )

    if not peak_summary.empty:

        peak_hour = peak_summary.loc[
            peak_summary["Occupied_Spot_Readings"].idxmax()
        ]

        c1, c2 = st.columns(2)

        c1.metric(
            "Peak Hour",
            f"{int(peak_hour['Hour']):02d}:00"
        )

        c2.metric(
            "Occupied Spot Readings",
            f"{int(peak_hour['Occupied_Spot_Readings']):,}"
        )

        peak_chart = peak_summary.set_index("Hour")

        st.bar_chart(
            peak_chart,
            use_container_width=True
        )

else:
    st.info("No peak hours data available.")


# ==========================================
# 9. SECTION ANALYTICS
# ==========================================

st.markdown("---")
st.header("📍 Parking Section Analytics")

if not section_df.empty:

    display_columns = [
        "Section",
        "Occupied",
        "Vacant",
        "Unknown",
        "Occupancy_Pct",
        "Avg_Duration",
        "Rare_Usage_Rank"
    ]

    available_columns = [
        c for c in display_columns
        if c in section_df.columns
    ]

    st.dataframe(
        section_df[available_columns],
        use_container_width=True,
        hide_index=True
    )

    
    st.subheader("Section Occupancy Comparison")

    occupancy_plot = section_df.sort_values(
        "Occupancy_Pct",
        ascending=True
    ).copy()

    fig_occupancy = px.bar(
        occupancy_plot,
        x="Occupancy_Pct",
        y="Section",
        orientation="h",
        text=occupancy_plot["Occupancy_Pct"].map(
            lambda x: f"{x:.1f}%"
        ),
        color="Occupancy_Pct",
        color_continuous_scale="Teal",
        title="Occupancy Rate by Parking Zone",
        labels={
            "Occupancy_Pct": "Occupancy (%)",
            "Section": "Parking Zone"
        }
    )

    fig_occupancy.update_traces(
        textposition="outside",
        cliponaxis=False
    )

    fig_occupancy.update_layout(
        height=350,
        showlegend=False,
        xaxis=dict(
            range=[0, max(100, occupancy_plot["Occupancy_Pct"].max() * 1.15)],
            ticksuffix="%",
            showgrid=True
        ),
        yaxis=dict(
            title="",
            categoryorder="total ascending"
        ),
        coloraxis_showscale=False,
        margin=dict(l=20, r=70, t=65, b=30)
    )

    st.plotly_chart(
        fig_occupancy,
        use_container_width=True
    )

    st.subheader("Average Parking Duration")

    duration_plot = section_df.dropna(
        subset=["Avg_Duration"]
    ).sort_values(
        "Avg_Duration",
        ascending=True
    ).copy()

    if not duration_plot.empty:

        fig_duration = px.bar(
            duration_plot,
            x="Avg_Duration",
            y="Section",
            orientation="h",
            text=duration_plot["Avg_Duration"].map(
                lambda x: f"{x:.2f} hrs"
            ),
            color="Avg_Duration",
            color_continuous_scale="Blues",
            title="Average Stay Duration by Zone",
            labels={
                "Avg_Duration": "Average Duration (Hours)",
                "Section": "Parking Zone"
            }
        )

        fig_duration.update_traces(
            textposition="outside",
            cliponaxis=False
        )

        fig_duration.update_layout(
            height=350,
            showlegend=False,
            yaxis=dict(
                title="",
                categoryorder="total ascending"
            ),
            coloraxis_showscale=False,
            margin=dict(l=20, r=90, t=65, b=30)
        )

        st.plotly_chart(
            fig_duration,
            use_container_width=True
        )
    else:
        st.info("No parking duration data available.")


    

    


# ==========================================
# 10. TRAFFIC ANALYTICS
# ==========================================

st.markdown("---")
st.header("🚗 Cars Entering vs Leaving")

if not traffic_df.empty:

    traffic_df["Hour"] = pd.to_numeric(
        traffic_df["Hour"],
        errors="coerce"
    )

    traffic_summary = (
        traffic_df.groupby("Hour")[
            ["Cars_Entered", "Cars_Exited"]
        ]
        .sum()
        .reset_index()
        .sort_values("Hour")
    )

    total_entered = int(
        traffic_df["Cars_Entered"].sum()
    )

    total_exited = int(
        traffic_df["Cars_Exited"].sum()
    )

    c1, c2 = st.columns(2)

    c1.metric(
        "Total Cars Entered",
        f"{total_entered:,}"
    )

    c2.metric(
        "Total Cars Exited",
        f"{total_exited:,}"
    )

    traffic_chart = traffic_summary.set_index(
        "Hour"
    )

    st.bar_chart(
        traffic_chart,
        use_container_width=True
    )

else:
    st.info("No traffic analytics data available.")


# ==========================================
# 11. RAW ANALYTICS TABLE
# ==========================================

st.markdown("---")
st.header("📋 Parking Analytics Records")

with st.expander("View Detailed Parking Analytics"):

    st.dataframe(
        parking_df.sort_values(
            ["Date", "Hour"],
            ascending=False
        ),
        use_container_width=True,
        hide_index=True
    )


# ==========================================
# 12. FOOTER
# ==========================================

st.markdown("---")

st.caption(
    "Smart Parking Big Data Project "
)

st.caption(
    f"Dashboard generated at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
)
