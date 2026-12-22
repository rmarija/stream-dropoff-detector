import pandas as pd
import streamlit as st

import config
import database

st.set_page_config(page_title="Stream Drop-off Detector", layout="wide")
st.title("Where do viewers give up?")


def query(sql, params=()):
    connection = database.connect()
    try:
        return pd.read_sql_query(sql, connection, params=params)
    finally:
        connection.close()


@st.fragment(run_every=3)  # refreshes every 3 seconds
def view():
    types = query(
        "SELECT event_type, COUNT(*) AS total FROM events GROUP BY event_type"
    )
    totals = dict(zip(types.event_type, types.total))
    abandoned = int(totals.get("VIEWING_ABANDONED", 0))
    finished = int(totals.get("VIEWING_FINISHED", 0))
    scenes = query("""
        SELECT json_extract(payload, '$.payload.title') AS Movie,
               json_extract(payload, '$.payload.from_minute') || '-' ||
               json_extract(payload, '$.payload.to_minute') AS Minutes,
               json_extract(payload, '$.payload.viewer_count') AS "Viewers lost at detection",
               event_timestamp AS "Detected at (UTC)"
        FROM critical_scenes ORDER BY event_timestamp DESC
    """)

    a, b, c = st.columns(3)
    a.metric("Viewings started", int(totals.get("VIEWING_STARTED", 0)))
    b.metric("Abandoned", f"{abandoned / max(abandoned + finished, 1):.0%}")
    c.metric("Critical scenes", len(scenes))

    st.subheader("Critical scenes")
    st.dataframe(scenes, hide_index=True)

    movies = query("""
        SELECT DISTINCT title_id, json_extract(payload, '$.payload.title') AS title
        FROM events ORDER BY title
    """)
    if movies.empty:
        st.info("No data yet. Start consumer.py and producer.py.")
        return

    st.subheader("When do viewers leave?")
    title = st.selectbox("Movie", movies.title)
    title_id = movies.loc[movies.title == title, "title_id"].iloc[0]
    st.bar_chart(
        query(
            """
        SELECT json_extract(payload, '$.payload.minute') / ? * ? AS "Movie minute",
               COUNT(*) AS "Viewers who left"
        FROM events
        WHERE event_type = 'VIEWING_ABANDONED' AND title_id = ?
        GROUP BY 1
    """,
            (config.SEGMENT_MINUTES, config.SEGMENT_MINUTES, title_id),
        ),
        x="Movie minute",
        y="Viewers who left",
    )


view()
