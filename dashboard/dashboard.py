#!/usr/bin/env python3
import json
import logging
import os
import sys
import uuid
import bisect
from collections import defaultdict
from datetime import datetime

import streamlit as st
from confluent_kafka import Consumer, KafkaError
from dateutil import parser 
import pytz

# --- CONFIGURATION & LOGGING ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stderr)]
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
TOPIC = 'news_feed'

st.set_page_config(
    page_title="Live News Dashboard",
    page_icon="📰",
    layout="wide"
)

# --- KAFKA PERSISTENCE ---
@st.cache_resource
def get_kafka_consumer(session_id: str):
    config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': f'news-dashboard-{session_id}',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
    }
    consumer = Consumer(config)
    consumer.subscribe([TOPIC])
    return consumer

# --- APP LOGIC ---
def main():
    st.title("📰 Real-time News Aggregator")
    
    # Initialize Session States
    if 'news_items' not in st.session_state:
        st.session_state.news_items = []      
    if 'source_counts' not in st.session_state:
        st.session_state.source_counts = defaultdict(int)
    if 'seen_links' not in st.session_state:
        st.session_state.seen_links = set()
    if 'session_id' not in st.session_state:
        st.session_state.session_id = str(uuid.uuid4())[:8]

    # Sidebar
    with st.sidebar:
        st.header("Settings")
        refresh_rate = st.slider("Update frequency (seconds)", 1, 10, 3)
        if st.button("Clear Dashboard"):
            st.session_state.news_items = []
            st.session_state.source_counts = defaultdict(int)
            st.session_state.seen_links = set()
            st.rerun()

    metrics_container = st.empty()

    @st.fragment(run_every=refresh_rate)
    def news_feed_ui():
        consumer = get_kafka_consumer(st.session_state.session_id)
        
        # 1. Fetch & Sort-Insert
        for _ in range(30): 
            msg = consumer.poll(0.1)
            if msg is None: break
            if msg.error(): continue
            
            try:
                data = json.loads(msg.value().decode('utf-8'))
                link = data.get('link')
                source = data.get('source', 'unknown').upper()
                
                if link and link not in st.session_state.seen_links:
                    # --- THE FIX: DEFAULT TO 1980 IF NO DATE ---
                    try:
                        pub_str = data.get('published', '')
                        if not pub_str:
                            raise ValueError("Empty date")
                        
                        dt = parser.parse(pub_str)
                        if dt.tzinfo is None: dt = pytz.UTC.localize(dt)
                        ts = dt.timestamp()
                    except:
                        # Set to Jan 1st, 1980 (Approx 315532800 seconds after epoch)
                        # This ensures it stays at the bottom of a reverse-chronological list
                        ts = 315532800.0 
                    
                    data['unix_ts'] = ts
                    
                    # Binary insertion (Negative TS for Descending order)
                    current_keys = [-x['unix_ts'] for x in st.session_state.news_items]
                    idx = bisect.bisect_left(current_keys, -ts)
                    
                    st.session_state.news_items.insert(idx, data)
                    st.session_state.seen_links.add(link)
                    st.session_state.source_counts[source] += 1
                    
            except Exception as e:
                logger.error(f"Error: {e}")

        # 2. Dynamic Metrics
        with metrics_container.container():
            active_sources = sorted(st.session_state.source_counts.items())
            cols = st.columns(len(active_sources) + 1)
            cols[0].metric("Total Articles", len(st.session_state.news_items))
            for i, (name, count) in enumerate(active_sources):
                cols[i+1].metric(name, count)
            st.divider()

        # 3. Render News Feed
        st.subheader("Latest Stories")
        if not st.session_state.news_items:
            st.info("Listening for new articles...")
        
        
        for news in st.session_state.news_items[:25]:
            with st.container(border=True):
                c1, c2 = st.columns([0.85, 0.15])
                with c1:
                    # Clean up display if date is missing
                    display_date = news.get('published', 'No Date Provided')
                    st.caption(f"{news.get('source', '').upper()} | {display_date}")
                    st.markdown(f"#### {news.get('title')}")
                with c2:
                    st.link_button("Read", news.get('link', '#'), use_container_width=True)

    news_feed_ui()

if __name__ == "__main__":
    main()