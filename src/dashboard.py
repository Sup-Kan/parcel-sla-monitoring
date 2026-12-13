#!/usr/bin/env python3
"""F05: compact Streamlit view over F02/F03/F04 HDFS serving tables."""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from pyspark.sql import functions as F

from dashboard_logic import kpi_level_for_filters
from storage.spark import create_spark

st.set_page_config(page_title="PROJECT 16 | Logistics SLA", layout="wide")


def arguments():
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--status", default=os.getenv("P16_STATUS"), required=not bool(os.getenv("P16_STATUS")))
    parser.add_argument("--late", default=os.getenv("P16_LATE"), required=not bool(os.getenv("P16_LATE")))
    parser.add_argument("--kpi", default=os.getenv("P16_KPI"), required=not bool(os.getenv("P16_KPI")))
    parser.add_argument("--hub-stats", default=os.getenv("P16_HUB_STATS"), required=not bool(os.getenv("P16_HUB_STATS")))
    parser.add_argument("--hub", default=os.getenv("P16_HUB"), required=not bool(os.getenv("P16_HUB")))
    parser.add_argument("--local-output-dir", default="results/F05/L")
    return parser.parse_known_args()[0]


def save_local_snapshot(local_output_dir: str, counts: dict, late_count: int, late: pd.DataFrame,
                        kpi: pd.DataFrame, hubs: pd.DataFrame, backlog: int, latest_event_time,
                        selected_day: str, selected_region: str, selected_service: str) -> None:
    destination = Path(local_output_dir).expanduser()
    destination.mkdir(parents=True, exist_ok=True)
    snapshot = {
        "saved_at_utc": datetime.now(timezone.utc).isoformat(),
        "latest_event_time": latest_event_time,
        "filters": {"day": selected_day, "region": selected_region, "service_type": selected_service},
        "status_counts": counts,
        "late_parcel_count": late_count,
        "open_hub_backlog": backlog,
    }
    temporary_json = destination / ".dashboard_snapshot.json.tmp"
    temporary_json.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(temporary_json, destination / "dashboard_snapshot.json")
    for filename, frame in (("late_parcels.csv", late), ("delivery_kpi.csv", kpi), ("hub_stats.csv", hubs)):
        temporary_csv = destination / f".{filename}.tmp"
        frame.to_csv(temporary_csv, index=False, encoding="utf-8-sig")
        os.replace(temporary_csv, destination / filename)


@st.cache_resource
def get_spark():
    return create_spark("PROJECT_16_F05_Dashboard")


@st.cache_data(ttl=60, show_spinner="Đang đọc Serving từ HDFS...")
def load_filter_options(kpi_path: str):
    spark = get_spark()
    kpi = spark.read.parquet(kpi_path).filter(F.col("level") == "day_region_service")
    return {
        "days": [r[0] for r in kpi.select("day").distinct().orderBy("day").collect() if r[0]],
        "regions": [r[0] for r in kpi.select("region").distinct().orderBy("region").collect() if r[0]],
        "services": [r[0] for r in kpi.select("service_type").distinct().orderBy("service_type").collect() if r[0]],
    }


@st.cache_data(ttl=60, show_spinner="Đang đọc Serving từ HDFS...")
def load_snapshot(status_path: str, late_path: str, kpi_path: str, hub_stats_path: str,
                  hub_path: str, selected_day: str, selected_region: str, selected_service: str):
    spark = get_spark()
    status = spark.read.parquet(status_path)
    counts = {row["final_status"]: row["count"] for row in status.groupBy("final_status").count().collect()}
    latest_event_time = status.agg(F.max("final_event_time").alias("value")).first()["value"]
    late_source = spark.read.parquet(late_path)
    hubs = spark.read.parquet(hub_path)
    destination_regions = hubs.select(F.col("hub_id").alias("_dest_hub"), "region")
    late_source = late_source.join(destination_regions, late_source.dest_hub == destination_regions._dest_hub, "left")
    if selected_region != "Tất cả":
        late_source = late_source.filter(F.col("region") == selected_region)
    if selected_service != "Tất cả":
        late_source = late_source.filter(F.col("service_type") == selected_service)
    late_count = late_source.count()
    late = late_source.limit(1000).toPandas()
    kpi_frame = spark.read.parquet(kpi_path)
    level, _ = kpi_level_for_filters(selected_day, selected_region, selected_service)
    kpi = kpi_frame.filter(F.col("level") == level)
    for column, selected in (("day", selected_day), ("region", selected_region), ("service_type", selected_service)):
        if selected != "Tất cả":
            kpi = kpi.filter(F.col(column) == selected)
    kpi = kpi.limit(100).toPandas()
    hub_stats = spark.read.parquet(hub_stats_path)
    top_hubs = hub_stats.orderBy(F.col("dwell_p95_h").desc_nulls_last()).limit(20).toPandas()
    backlog = hub_stats.agg(F.sum("n_open").alias("value")).first()["value"] or 0
    return counts, late_count, late, kpi, top_hubs, int(backlog), latest_event_time


args = arguments()
st.title("Giám sát vận chuyển và giao hàng")
st.caption("Serving đọc từ HDFS; dữ liệu mô phỏng, Spark 3.5.3. Làm mới theo khoảng chọn.")
with st.sidebar:
    refresh = st.select_slider("Làm mới (giây)", options=[60, 120, 180, 240, 300], value=60)
    options = load_filter_options(args.kpi)
    selected_day = st.selectbox("Ngày giao", ["Tất cả", *options["days"]])
    selected_region = st.selectbox("Vùng đích", ["Tất cả", *options["regions"]])
    selected_service = st.selectbox("Loại dịch vụ", ["Tất cả", *options["services"]])

@st.fragment(run_every=f"{refresh} seconds")
def live_view():
    counts, late_count, late, kpi, hubs, backlog, latest_event_time = load_snapshot(
        args.status, args.late, args.kpi, args.hub_stats, args.hub,
        selected_day, selected_region, selected_service,
    )
    save_local_snapshot(args.local_output_dir, counts, late_count, late, kpi, hubs, backlog,
                        latest_event_time, selected_day, selected_region, selected_service)
    row = kpi.iloc[0].to_dict() if len(kpi) == 1 else {}
    delivered = counts.get("DELIVERED", 0)
    a, b, c, d, e, f = st.columns(6)
    a.metric("Tổng kiện", f"{sum(counts.values()):,}")
    b.metric("Đã giao", f"{delivered:,}")
    c.metric("Đúng hạn", "—" if row.get("on_time_rate") is None else f"{row['on_time_rate']:.1%}")
    d.metric("Đã quá SLA", f"{late_count:,}")
    e.metric("FAILED / RETURNED", f"{counts.get('FAILED', 0):,} / {counts.get('RETURNED', 0):,}")
    f.metric("Backlog mở tại hub", f"{backlog:,}")
    st.caption(f"Thời điểm tracking mới nhất trong snapshot: {latest_event_time or 'chưa có'}")
    st.caption(f"Bản kết quả local: {args.local_output_dir}")
    st.subheader("KPI giao hàng")
    if len(kpi):
        st.dataframe(kpi, hide_index=True, width="stretch")
    else:
        st.info("Không có KPI cho bộ lọc đã chọn.")
    left, right = st.columns(2)
    with left:
        st.subheader("Hub có p95 dwell cao")
        if len(hubs):
            chart = alt.Chart(hubs).mark_bar().encode(
                x=alt.X("hub_id:N", sort=alt.SortField(field="dwell_p95_h", order="descending"),
                        axis=alt.Axis(labelAngle=-30, labelOverlap=False, labelFontSize=9, labelAlign="center")),
                y=alt.Y("dwell_p95_h:Q", title="p95 dwell (giờ)"),
                tooltip=["hub_id:N", "dwell_p95_h:Q"],
            )
            st.altair_chart(chart, width="stretch")
            st.dataframe(hubs, hide_index=True, width="stretch")
    with right:
        st.subheader("Danh sách kiện trễ (tối đa 1.000)")
        st.dataframe(late, hide_index=True, width="stretch")
        if len(late):
            st.download_button("Tải danh sách CSV", late.to_csv(index=False).encode("utf-8"), "late_parcels.csv", "text/csv")

live_view()
