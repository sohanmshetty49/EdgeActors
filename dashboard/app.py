"""EdgeActors Mission Control: a live view of the Raspberry Pi, its actors, migrations and the ML analysis.

Run with:  python3 -m streamlit run app.py   (from the dashboard folder)

The page itself is live.html. It reads the ThingSpeak channels straight from the browser and refreshes
every 15 seconds, so the animations keep running between updates instead of the page reloading.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import streamlit as st
import streamlit.components.v1 as components

PAGE = Path(__file__).with_name("live.html")

st.set_page_config(page_title="EdgeActors Mission Control", page_icon="📡", layout="wide",
                   initial_sidebar_state="collapsed")
st.markdown("""<style>
  .block-container { padding: 0.6rem 0.6rem 0 0.6rem; max-width: 100%; }
  header[data-testid="stHeader"] { background: transparent; }
  iframe { border-radius: 14px; }
</style>""", unsafe_allow_html=True)


def secret(name: str) -> str:
    """A setting from Streamlit secrets or the environment, so keys never live in the code."""
    try:
        value = st.secrets.get(name, "")
    except Exception:  # no secrets file
        value = ""
    return str(value or os.environ.get(name, ""))


with st.sidebar:
    st.header("Settings")
    pi_channel = st.number_input("Pi channel ID", min_value=1, value=int(secret("THINGSPEAK_PI_CHANNEL") or 3629874),
                                 step=1)
    pi_key = st.text_input("Pi channel Read API Key", value=secret("THINGSPEAK_READ_KEY_PI"), type="password",
                           help="Leave empty if the channel is public.")
    pred_channel = st.number_input("Predictions channel ID (0 = off)", min_value=0,
                                   value=int(secret("THINGSPEAK_PREDICTIONS_CHANNEL") or 0), step=1)
    pred_key = st.text_input("Predictions Read API Key", value=secret("THINGSPEAK_READ_KEY_PREDICTIONS"),
                             type="password", help="Leave empty if the channel is public.")
    minutes = st.select_slider("Time window", options=[15, 30, 60, 120, 180, 360], value=60,
                               format_func=lambda m: f"{m} min" if m < 60 else f"{m // 60} h")
    tz_name = st.text_input("Time zone", value="America/Los_Angeles")
    mock = st.toggle("Preview with simulated data", value=False,
                     help="For trying the page without the Pi; it is clearly labelled as simulated.")

config = {
    "piChannel": int(pi_channel), "piKey": pi_key, "predChannel": int(pred_channel), "predKey": pred_key,
    "minutes": int(minutes), "tz": tz_name, "mock": bool(mock),
}
html = PAGE.read_text(encoding="utf-8").replace(
    "<script>\nconst CFG", f"<script>window.EA_CONFIG = {json.dumps(config)};</script>\n<script>\nconst CFG", 1)
components.html(html, height=1720, scrolling=True)
