import os
from datetime import timedelta
from pathlib import Path

import psycopg
import streamlit as st
from dotenv import load_dotenv


@st.fragment(run_every=1)
def show_tables(database, dsn, tables):
    if not dsn:
        st.error(f"Set {database.upper()}_URL to connect to {database}.")
        return

    try:
        with psycopg.connect(dsn, connect_timeout=2) as connection:
            titles = [title for title, _, _ in tables]
            if database == "warehouse_db":
                titles.append("Tick Price")
            tabs = st.tabs(titles)
            for tab, (_, table, ordering) in zip(tabs, tables):
                query = f"SELECT * FROM {table}"
                params = ()
                if table != "tick_price":
                    try:
                        position_id = read_position_id(tab, table)
                    except ValueError:
                        tab.error("Enter a positive position ID within the PostgreSQL BIGINT range.")
                        continue
                    if position_id is not None:
                        query += " WHERE position_id = %s"
                        params = (position_id,)
                query += f" ORDER BY {ordering} LIMIT 100"
                with connection.execute(query, params) as cursor:
                    rows = cursor.fetchall()
                    data = {
                        column.name: [row[index] for row in rows]
                        for index, column in enumerate(cursor.description)
                    }
                tab.dataframe(data, hide_index=True)
            if database == "warehouse_db":
                with tabs[-1]:
                    show_tick_charts(connection)
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
        st.warning(f"Initialize {database} with pg/init_db.sql.")
    except psycopg.Error:
        st.error(f"Could not load trading data. Check {database} and its connection URL.")


def show_tick_charts(connection):
    with connection.execute("""
        SELECT DISTINCT symbol FROM mart_tick_price
        WHERE interval_seconds IN (5, 10)
        ORDER BY symbol
    """) as cursor:
        symbols = [symbol for symbol, in cursor.fetchall()]
    if not symbols:
        st.info("No tick-price windows yet.")
        return

    symbol = st.selectbox("Symbol", symbols, key="target_tick_symbol")
    for tab, (interval, minutes, candle_width) in zip(st.tabs(["5s", "10s"]), ((5, 5, 6), (10, 60, 2))):
        duration = timedelta(minutes=minutes)
        limit = duration // timedelta(seconds=interval)

        with connection.execute("""
            WITH latest AS (
                SELECT symbol, interval_seconds, window_end
                FROM mart_tick_price
                WHERE symbol = %s AND interval_seconds = %s
                ORDER BY window_start DESC
                LIMIT 1
            )
            SELECT price.window_start,
                   bid_open, bid_high, bid_low, bid_close,
                   spread_avg, spread_min, spread_max
            FROM latest JOIN mart_tick_price AS price USING (symbol, interval_seconds)
            WHERE price.window_start >= latest.window_end - %s
              AND price.window_start < latest.window_end
            ORDER BY price.window_start DESC
            LIMIT %s
        """, (symbol, interval, duration, limit)) as cursor:
            columns = [column.name for column in cursor.description[1:]]
            rows = cursor.fetchall()

        if not rows:
            tab.info(f"No {interval}s windows for {symbol} yet.")
            continue

        points = [
            {
                "window_start": timestamp.isoformat(),
                **{
                    name: float(value) if value is not None else None
                    for name, value in zip(columns, values)
                },
            }
            for timestamp, *values in reversed(rows)
        ]


        tab.vega_lite_chart(spec=tick_chart(points, candle_width), width="stretch")


def tick_chart(points, candle_width):
    time = {"field": "window_start", "type": "temporal", "title": "Window start"}
    time_axis = {**time, "scale": {"nice": False}}
    bid = {"type": "quantitative", "title": "Bid price", "scale": {"zero": False}}
    spread = {"type": "quantitative", "title": "Spread (bps)"}
    return {
        "data": {"values": points},
        "vconcat": [
            {
                "height": 260,
                "encoding": {
                    "x": {**time_axis, "axis": None},
                    "color": {
                        "condition": {"test": "datum.bid_close >= datum.bid_open", "value": "#14866d"},
                        "value": "#d74b55",
                    },
                    "tooltip": [time, *[
                        {"field": f"bid_{field}", "type": "quantitative", "title": field.title()}
                        for field in ("open", "high", "low", "close")
                    ]],
                },
                "layer": [
                    {"mark": "rule", "encoding": {
                        "y": {**bid, "field": "bid_low"}, "y2": {"field": "bid_high"},
                    }},
                    {"mark": {"type": "bar", "size": candle_width}, "encoding": {
                        "y": {**bid, "field": "bid_open"}, "y2": {"field": "bid_close"},
                    }},
                    {
                        "transform": [{"filter": "datum.bid_open === datum.bid_close"}],
                        "mark": {"type": "tick", "orient": "horizontal", "size": candle_width},
                        "encoding": {"y": {**bid, "field": "bid_close"}},
                    },
                ],
            },
            {
                "title": "Average spread and min–max range",
                "height": 115,
                "encoding": {
                    "x": {**time_axis, "axis": {"format": "%H:%M:%S"}},
                    "tooltip": [time, *[
                        {"field": f"spread_{field}", "type": "quantitative", "title": f"{label} (bps)"}
                        for field, label in (("avg", "Average"), ("min", "Minimum"), ("max", "Maximum"))
                    ]],
                },
                "layer": [
                    {"mark": {"type": "area", "opacity": 0.2}, "encoding": {
                        "y": {**spread, "field": "spread_min"}, "y2": {"field": "spread_max"},
                    }},
                    {"mark": {"type": "line", "point": True}, "encoding": {
                        "y": {**spread, "field": "spread_avg"},
                    }},
                ],
            },
        ],
        "resolve": {"scale": {"x": "shared"}},
    }


def save_position_filter(widget_key):
    st.session_state["position_filter"] = st.session_state[widget_key]


def read_position_id(tab, table):
    widget_key = f"position_filter_{table}"
    st.session_state[widget_key] = st.session_state.get("position_filter", "")
    position_filter = tab.text_input(
        "Position ID",
        placeholder="All positions",
        key=widget_key,
        on_change=save_position_filter,
        args=(widget_key,),
    ).strip()
    if not position_filter:
        return None

    position_id = int(position_filter)
    if not 1 <= position_id <= 2**63 - 1:
        raise ValueError("Position ID is outside the supported range.")
    return position_id


def source_page():
    st.title("Source DB")

    tables = (
        ("Position", "position", "open_time DESC, position_id DESC"),
        ("Orders", "orders", "request_time DESC, order_id DESC"),
        ("Deal", "deal", "execute_time DESC, deal_id DESC"),
        ("Tick Price", "tick_price", "tick_time DESC, symbol"),
    )
    dsn = os.environ.get("SOURCE_DB_URL")
    show_tables("source_db", dsn, tables)


def warehouse_page():
    st.title("Warehouse DB")
    tables = (("fct_trade", "fct_trade", "flink_write_time DESC, deal_id DESC"),)
    show_tables("warehouse_db", os.environ.get("WAREHOUSE_DB_URL"), tables)


load_dotenv(Path(__file__).resolve().with_name(".env"))
st.set_page_config(layout="wide")
page = st.navigation([
    st.Page(source_page, title="Source DB", default=True),
    st.Page(warehouse_page, title="Warehouse DB", url_path="warehouse_db"),
])
page.run()
