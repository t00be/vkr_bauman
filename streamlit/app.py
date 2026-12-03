"""Интерфейс инженера: сводка, инциденты, проверки и утверждение правил качества."""
import base64
import html
import json
import os
from contextlib import contextmanager
from urllib.parse import quote
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import requests
import streamlit as st
import streamlit.components.v1 as components

MOSCOW = ZoneInfo("Europe/Moscow")

AIRFLOW_API = os.environ.get("AIRFLOW_API_URL", "http://airflow:8080")
AIRFLOW_PASSWORD_FILE = os.environ.get("AIRFLOW_ADMIN_PASSWORD_FILE", "")

SCENARIOS = {"clean": {"label": "Чистая партия",
                       "hint": "Проверки проходят, продажи публикуются",
                       "primary": False},
             "bad": {"label": "Нарушение DQ",
                     "hint": "DQ-инцидент, разбор Hermes, предложение правила",
                     "primary": True},
             "missing": {"label": "Сбой ETL",
                         "hint": "Нет таблицы в источнике, ETL-инцидент",
                         "primary": False},
             "retail": {"label": "Полная партия",
                        "hint": "5000 чеков учебного источника",
                        "primary": False},
             "dirty": {"label": "Грязная партия",
                       "hint": "нет канала, неизвестный канал, задержка выгрузки",
                       "primary": False}}

TASK_STATES = {"success": ("ok", "✓ Успех"),
               "failed": ("bad", "✕ Сбой"),
               "upstream_failed": ("bad", "✕ Выше по графу"),
               "running": ("info", "Выполняется"),
               "queued": ("wait", "В очереди"),
               "scheduled": ("wait", "Запланирована"),
               "deferred": ("wait", "Отложена"),
               "skipped": ("muted", "Пропущена"),
               "up_for_retry": ("wait", "Повтор")}
RUN_FINISHED = {"success", "failed"}

STYLE = """
<style>
    :root {
        --parchment: #F6F3F1;
        --parchment-deep: #EFEAE6;
        --periwinkle: #CFDAF5;
        --sky: #A0B5EB;
        --mint: #A7FCCD;
        --coral: #FF9473;
        --gold: #ECDA98;
        --crimson: #F37A0A;
        --off-black: #242424;
        --ink: #000000;
        --graphite: #4E4D4D;
        --smoke: #797776;
        --ash: #CECAC8;
        --hairline: #E4DFDA;
        --lake-blue: #2B59D1;
        --mono: 'ABC Diatype Mono', ui-monospace, SFMono-Regular, Menlo, Consolas, 'Cascadia Mono', monospace;
        --serif: 'Untitled Serif', ui-serif, Georgia, Cambria, 'Times New Roman', Times, serif;
    }
    html, body, .stApp, [data-testid="stAppViewContainer"] {
        font-family: var(--mono);
        background: var(--parchment);
        color: var(--off-black);
        -webkit-font-smoothing: antialiased;
        text-rendering: optimizeLegibility;
    }
    .stApp {color: var(--off-black);}
    header[data-testid="stHeader"] {background: transparent; border-bottom: none;}
    footer {visibility: hidden;}
    .block-container {max-width: 1432px; padding: 3.5rem 2.5rem 4rem;}

    h1, h2, h3, h4 {font-family: var(--serif); font-weight: 400; color: var(--off-black);}

    .eyebrow {
        display: flex;
        align-items: center;
        justify-content: space-between;
        gap: 16px;
        flex-wrap: wrap;
        padding: 0 0 12px;
        border-bottom: 1px solid var(--ash);
        font-size: .75rem;
        letter-spacing: -0.025em;
        text-transform: uppercase;
        color: var(--smoke);
    }
    .eyebrow b {font-weight: 500; color: var(--off-black);}
    .eyebrow-left {display: inline-flex; align-items: center; gap: 8px;}
    .eyebrow-left svg {display: block;}

    .hero {
        display: flex;
        align-items: flex-end;
        gap: 24px;
        flex-wrap: wrap;
        padding: 40px 0 32px;
    }
    .hero-copy h1 {
        margin: 0;
        font-family: var(--serif);
        font-size: 48px;
        line-height: 1.2;
        font-weight: 400;
        letter-spacing: -0.96px;
        color: var(--off-black);
    }
    .hero-copy p {
        margin: 10px 0 0;
        font-size: 16px;
        line-height: 1.35;
        letter-spacing: -0.4px;
        color: var(--graphite);
    }
    .status-chip {
        margin-left: auto;
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 10px 20px;
        border: 1px solid var(--ash);
        border-radius: 9999px;
        background: var(--parchment);
        font-size: 12px;
        font-weight: 500;
        line-height: 1.2;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--off-black);
        white-space: nowrap;
    }
    .status-dot {width: 8px; height: 8px; border-radius: 50%; display: inline-block;}
    .status-chip.ok .status-dot {background: var(--mint); box-shadow: inset 0 0 0 1px #7BC79B;}
    .status-chip.warn .status-dot {background: var(--gold); box-shadow: inset 0 0 0 1px #C9B266;}
    .status-chip.idle .status-dot {background: var(--ash);}

    .tab-desc {
        max-width: 820px;
        margin: 0 0 20px !important;
        font-size: 14px;
        line-height: 1.35;
        letter-spacing: -0.28px;
        color: var(--graphite);
    }
    .segmented {display: flex; flex-wrap: wrap; gap: 8px; margin: 0 0 8px;}
    .segmented a.seg {
        display: inline-block;
        padding: 11px 24px;
        border: 1px solid var(--ash);
        border-radius: 100px;
        background: transparent;
        color: var(--off-black) !important;
        text-decoration: none !important;
        font-size: 14px;
        font-weight: 500;
        line-height: 1.2;
        letter-spacing: -0.02em;
        text-transform: uppercase;
        transition: background-color .2s ease, border-color .2s ease, color .2s ease;
    }
    .segmented a.seg:hover {border-color: var(--off-black); text-decoration: none !important;}
    .segmented a.seg.active {
        background: var(--off-black);
        border-color: var(--off-black);
        color: var(--parchment) !important;
    }

    .section-head {margin: 40px 0 20px; padding-top: 24px; border-top: 1px solid var(--ash);}
    .section-head h2 {
        margin: 0;
        font-family: var(--serif);
        font-size: 32px;
        line-height: 1.2;
        font-weight: 400;
        letter-spacing: -0.64px;
    }
    .section-note {
        max-width: 820px;
        margin: 8px 0 0;
        font-size: 14px;
        line-height: 1.35;
        letter-spacing: -0.28px;
        color: var(--smoke);
    }

    [data-testid="stMetric"] {
        background: var(--parchment);
        border: 1px solid var(--ash);
        border-radius: 32px;
        padding: 24px 28px 22px;
        transition: border-color .2s ease;
    }
    [data-testid="stMetric"]:hover {border-color: var(--off-black);}
    [data-testid="stMetricLabel"] p {
        margin-bottom: .35rem;
        font-family: var(--mono);
        font-size: 12px !important;
        font-weight: 500;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--smoke);
    }
    [data-testid="stMetricValue"] {
        font-family: var(--serif);
        font-size: 40px;
        font-weight: 400;
        line-height: 1.2;
        letter-spacing: -0.8px;
        font-variant-numeric: tabular-nums;
        color: var(--off-black);
    }
    [data-testid="stMetricDelta"] {
        font-family: var(--mono);
        font-size: 12px;
        letter-spacing: -0.033em;
        color: var(--smoke);
    }

    .stButton button,
    [data-testid="stBaseButton-primary"],
    [data-testid="stBaseButton-secondary"] {
        border-radius: 100px;
        border: 1px solid transparent;
        font-family: var(--mono);
        font-size: 14px;
        font-weight: 500;
        line-height: 1.2;
        letter-spacing: -0.02em;
        text-transform: uppercase;
        min-height: 46px;
        padding: 14px 28px;
        transition: background-color .2s ease, color .2s ease, border-color .2s ease;
    }
    .stApp .stButton button p,
    .stApp [data-testid="stBaseButton-primary"] p,
    .stApp [data-testid="stBaseButton-secondary"] p {color: inherit; font-size: 14px;}
    .stApp [data-testid="stBaseButton-primary"],
    .stApp .stButton button[kind="primary"] {
        background: var(--lake-blue);
        border-color: var(--lake-blue);
        color: #FFFFFF;
    }
    .stApp [data-testid="stBaseButton-primary"]:hover,
    .stApp .stButton button[kind="primary"]:hover {
        background: #234BB4;
        border-color: #234BB4;
        color: #FFFFFF;
    }
    .stApp [data-testid="stBaseButton-secondary"],
    .stApp .stButton button[kind="secondary"] {
        background: transparent;
        border-color: var(--off-black);
        color: var(--off-black);
    }
    .stApp [data-testid="stBaseButton-secondary"]:hover,
    .stApp .stButton button[kind="secondary"]:hover {
        background: var(--off-black);
        border-color: var(--off-black);
        color: var(--parchment);
    }

    .stApp [class*="st-key-scenario_"] button {
        padding: 14px 16px;
        font-size: 13px;
        white-space: nowrap;
    }
    .stApp [class*="st-key-scenario_"] {
        text-align: center;
    }

    [class*="st-key-rule_card_"] {
        background: var(--parchment) !important;
        border: 1px solid var(--ash) !important;
        border-radius: 40px !important;
        padding: 32px 36px 28px !important;
        margin-bottom: 16px;
        transition: border-color .2s ease;
    }
    [class*="st-key-rule_card_"]:hover {border-color: var(--off-black) !important;}
    [class*="st-key-rule_card_"] [data-testid="stMarkdownContainer"] p {
        margin: 0;
        font-size: 16px;
        line-height: 1.4;
        letter-spacing: -0.4px;
        color: var(--graphite);
    }
    .rule-head {display: flex; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 14px;}
    .rule-number {
        font-family: var(--serif);
        font-size: 24px;
        font-weight: 400;
        letter-spacing: -0.48px;
        color: var(--off-black);
    }
    .rule-source {
        margin-left: auto;
        font-size: 12px;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--smoke);
    }
    .stApp [class*="st-key-rule_card_"] [data-testid="stBaseButton-secondary"],
    .stApp [class*="st-key-rule_card_"] .stButton button[kind="secondary"] {
        background: transparent;
        border-color: var(--off-black);
        color: var(--off-black);
    }
    .stApp [class*="st-key-rule_card_"] [data-testid="stBaseButton-secondary"]:hover,
    .stApp [class*="st-key-rule_card_"] .stButton button[kind="secondary"]:hover {
        background: var(--off-black);
        color: var(--parchment);
    }

    [data-testid="stExpander"] {
        overflow: hidden;
        border: 1px solid var(--ash);
        border-radius: 24px;
        background: var(--parchment);
        transition: border-color .2s ease;
    }
    [data-testid="stExpander"]:hover {border-color: var(--off-black);}
    [data-testid="stExpander"] summary {
        padding: 20px 28px;
        font-family: var(--mono);
        font-size: 14px;
        font-weight: 500;
        letter-spacing: -0.28px;
        color: var(--off-black);
        transition: background-color .2s ease;
    }
    [data-testid="stExpander"] summary:hover {background: var(--parchment-deep);}
    [data-testid="stExpander"] [data-testid="stExpanderDetails"] {
        padding: 0 28px 26px;
    }
    [data-testid="stExpander"] [data-testid="stMarkdownContainer"] p {
        font-size: 16px;
        line-height: 1.4;
        letter-spacing: -0.4px;
        color: var(--graphite);
    }
    [data-testid="stExpander"] [data-testid="stMarkdownContainer"] strong {
        font-weight: 500;
        color: var(--off-black);
    }

    [data-testid="stDataFrame"] {
        overflow: hidden;
        border: 1px solid var(--ash);
        border-radius: 24px;
        background: var(--parchment);
    }

    .pill {
        display: inline-flex;
        align-items: center;
        gap: 7px;
        padding: 5px 14px;
        border: 1px solid var(--ash);
        border-radius: 9999px;
        background: transparent;
        font-family: var(--mono);
        font-size: 12px;
        font-weight: 500;
        line-height: 1.2;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--off-black);
        vertical-align: middle;
    }
    .pill::before {
        content: "";
        width: 7px;
        height: 7px;
        border-radius: 50%;
        background: var(--ash);
    }
    .pill.ok::before {background: var(--mint); box-shadow: inset 0 0 0 1px #7BC79B;}
    .pill.bad::before {background: var(--coral);}
    .pill.wait::before {background: var(--gold); box-shadow: inset 0 0 0 1px #C9B266;}
    .pill.info::before {background: var(--sky);}
    .pill.muted::before {background: var(--ash);}

    .empty-state {
        padding: 40px;
        border: 1px solid var(--ash);
        border-radius: 40px;
        background: var(--parchment);
        text-align: left;
    }
    .empty-icon {
        width: 48px;
        height: 48px;
        display: flex;
        align-items: center;
        justify-content: center;
        margin: 0 0 20px;
        border: 1px solid var(--ash);
        border-radius: 50%;
        background: var(--parchment);
    }
    .empty-title {
        margin: 0 0 8px;
        font-family: var(--serif);
        font-size: 24px;
        font-weight: 400;
        letter-spacing: -0.48px;
        color: var(--off-black);
    }
    .empty-hint {
        max-width: 640px;
        margin: 0;
        font-family: var(--mono);
        font-size: 16px;
        line-height: 1.4;
        letter-spacing: -0.4px;
        color: var(--graphite);
    }

    .raw-details {margin-top: 20px; padding-top: 16px; border-top: 1px solid var(--ash);}
    [data-testid="stExpander"] .raw-details summary {
        display: flex;
        align-items: center;
        padding: 0;
        cursor: pointer;
        list-style: none;
        font-size: 12px;
        font-weight: 500;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--smoke);
        background: transparent;
        transition: color .18s ease;
    }
    .raw-details summary::-webkit-details-marker {display: none;}
    .raw-details summary::after {
        content: "→";
        margin-left: 8px;
        font-size: 12px;
        transition: transform .2s ease;
    }
    .raw-details[open] summary::after {transform: rotate(90deg);}
    [data-testid="stExpander"] .raw-details summary:hover {
        color: var(--off-black);
        background: transparent;
    }
    .raw-details pre {
        margin: 14px 0 8px;
        padding: 20px;
        border: 1px solid var(--ash);
        border-radius: 20px;
        background: var(--parchment-deep);
        color: var(--off-black);
        font-family: var(--mono);
        font-size: 13px;
        line-height: 1.5;
        white-space: pre-wrap;
        overflow-wrap: anywhere;
    }
    .raw-run {
        margin: 4px 0 0;
        font-size: 12px;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--smoke);
    }

    [data-testid="stCode"] pre, .stCode pre {
        border: 1px solid var(--ash);
        border-radius: 20px;
        background: var(--parchment-deep);
        font-family: var(--mono);
        font-size: 13px;
        line-height: 1.55;
        color: var(--off-black);
    }
    [data-testid="stAlert"] {
        border: 1px solid var(--ash);
        border-radius: 24px;
        background: var(--parchment);
        color: var(--off-black);
    }
    [data-testid="stAlert"] p {
        font-family: var(--mono);
        font-size: 14px;
        letter-spacing: -0.28px;
        color: var(--graphite);
    }
    [data-testid="stToast"] {
        border: 1px solid var(--ash);
        border-radius: 100px;
        background: var(--parchment);
        color: var(--off-black);
        box-shadow: rgba(0, 0, 0, .1) 0 0 10px 0;
    }
    [data-testid="stToast"] p {
        font-family: var(--mono);
        font-size: 12px;
        letter-spacing: -0.033em;
        text-transform: uppercase;
        color: var(--off-black);
    }
    [data-testid="stCaptionContainer"] p, .stCaption p {
        font-size: 14px;
        letter-spacing: -0.28px;
        color: var(--smoke);
    }

    button:focus-visible, summary:focus-visible, a:focus-visible {
        outline: 2px solid var(--lake-blue);
        outline-offset: 3px;
    }

    .rule-source a, .row a {color: var(--lake-blue); text-decoration: none;}
    .rule-source a:hover {text-decoration: underline;}

    @keyframes rise {
        from {opacity: 0; transform: translateY(6px);}
        to {opacity: 1; transform: translateY(0);}
    }
    .hero, .eyebrow {animation: rise .4s ease both;}

    @media (max-width: 900px) {
        .block-container {padding: 2.5rem 1.25rem 3rem;}
        .hero {padding: 28px 0 24px; gap: 16px;}
        .hero-copy h1 {font-size: 34px; letter-spacing: -0.68px;}
        .status-chip {margin-left: 0; width: 100%; justify-content: center;}
        .section-head h2 {font-size: 26px;}
        [data-testid="stMetricValue"] {font-size: 32px;}
        .segmented a.seg {padding: 10px 18px; font-size: 13px;}
        .hero, .eyebrow, [data-testid="stMetric"] {animation: none;}
        [class*="st-key-summary_metrics"] [data-testid="stHorizontalBlock"] {
            flex-wrap: wrap !important;
            gap: .75rem;
        }
        [class*="st-key-summary_metrics"] [data-testid="stColumn"] {
            flex: 1 1 100% !important;
            width: 100% !important;
            min-width: 100% !important;
        }
    }

    @media (prefers-reduced-motion: reduce) {
        *, *::before, *::after {
            animation: none !important;
            transition: none !important;
            scroll-behavior: auto !important;
        }
    }
</style>
"""

REFERENCES = {"payment_type_id": "dwh.payment_types",
              "customer_id": "dwh.customers",
              "product_id": "dwh.products",
              "store_id": "dwh.stores"}

RUN_STATES = {"success": "✓ Успех",
              "failed": "✕ Сбой",
              "running": "⏳ Выполняется",
              "queued": "⏳ В очереди",
              "upstream_failed": "✕ Выше по графу"}

INVESTIGATION_STATES = {"delivered": ("ok", "Разобран"),
                        "pending": ("wait", "Разбор в очереди"),
                        "sending": ("info", "Отправляется"),
                        "failed": ("bad", "Разбор не удался"),
                        "delivery_uncertain": ("wait", "Доставка не подтверждена")}

INVESTIGATION_STATUS = {"delivered": "✓ Разобран",
                        "pending": "⏳ В очереди",
                        "sending": "⏳ Отправляется",
                        "failed": "✕ Не удался",
                        "delivery_uncertain": "⏳ Не подтверждён"}

INCIDENT_KINDS = {"ETL_FAILURE": "Сбой ETL", "DQ_VIOLATION": "Качество"}

METRIC_LABELS = {"missing_required": "Пропуски",
                 "duplicate_sale": "Дубли",
                 "unknown_customer": "Неизв. клиент",
                 "unknown_product": "Неизв. товар",
                 "unknown_payment_type": "Неизв. оплата",
                 "invalid_payment": "Неверная оплата",
                 "channel_null": "Нет канала",
                 "channel_unknown": "Неизв. канал",
                 "sync_delay": "Задержка выгрузки"}

APP_ICON = ('<svg width="18" height="18" viewBox="0 0 28 28" fill="none" stroke="#242424" '
            'stroke-width="2" stroke-linecap="round" stroke-linejoin="round">'
            '<path d="M4 19.5 10 13l4.2 4.2L24 7.5"/>'
            '<path d="M18.5 7.5H24v5.5"/></svg>')

EMPTY_ICON = ('<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="#797776" '
              'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round">'
              '<path d="M4 13h4l2 3h4l2-3h4"/>'
              '<path d="M6 5h12l2 8v4a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2v-4l2-8Z"/></svg>')


@contextmanager
def database(name="sales_demo"):
    connection = psycopg2.connect(host="postgres", dbname=name, user="postgres")
    try:
        with connection, connection.cursor() as cursor:
            yield cursor
    finally:
        connection.close()


@st.cache_data(ttl=10, show_spinner=False)
def load_runs():
    with database("airflow") as cur:
        cur.execute("""SELECT dag_id,run_id,state,execution_date,start_date
                       FROM dag_run ORDER BY execution_date DESC LIMIT 12""")
        return cur.fetchall()


@st.cache_data(ttl=10, show_spinner=False)
def load_sales_runs():
    with database("airflow") as cur:
        cur.execute("SELECT run_id FROM dag_run WHERE dag_id='load_sales'")
        return {row[0] for row in cur.fetchall()}


@st.cache_data(ttl=10, show_spinner=False)
def load_incidents():
    with database() as cur:
        cur.execute("""SELECT i.incident_id,i.dag_id,i.run_id,i.task_id,i.kind,i.details,i.recorded_at,
                              j.status,j.result
                       FROM obs.incidents i
                       LEFT JOIN LATERAL (SELECT status,result FROM obs.investigations
                                          WHERE incident_id=i.incident_id
                                          ORDER BY investigation_id DESC LIMIT 1) j ON true
                       ORDER BY i.recorded_at DESC LIMIT 30""")
        return cur.fetchall()


@st.cache_data(ttl=10, show_spinner=False)
def load_checks():
    with database() as cur:
        cur.execute("""SELECT batch_id,metrics,checked_at,first_sale_at,last_sale_at
                       FROM obs.dq_results ORDER BY checked_at DESC LIMIT 20""")
        return cur.fetchall()


@st.cache_data(ttl=10, show_spinner=False)
def load_rules():
    with database() as cur:
        cur.execute("""SELECT r.rule_id,r.asset,r.rule_type,r.column_name,r.params,r.threshold,r.status,
                              r.proposed_by,r.proposed_at,r.approved_at,i.dag_id,i.run_id,
                              (SELECT coalesce(sum(e.value::int), 0)
                               FROM obs.dq_results d, jsonb_each_text(d.metrics) e(key, value)
                               WHERE e.key LIKE 'rule:' || r.rule_id || ':%') AS hits
                       FROM obs.dq_rules r
                       LEFT JOIN obs.investigations j ON j.investigation_id=r.proposed_by
                       LEFT JOIN obs.incidents i ON i.incident_id=j.incident_id
                       ORDER BY r.rule_id DESC""")
        return cur.fetchall()


def set_rule_status(rule_id, status):
    with database() as cur:
        cur.execute("""UPDATE obs.dq_rules
                       SET status=%s, approved_at=CASE WHEN %s='approved' THEN now() END
                       WHERE rule_id=%s AND status='pending'
                       RETURNING rule_id""",
                    (status, status, rule_id))
        changed = cur.fetchone() is not None
    load_rules.clear()
    return changed


def msk(value):
    if value is None:
        return "—"
    aware = value.astimezone(MOSCOW) if value.tzinfo else value
    return aware.strftime("%d.%m %H:%M")


def msk_naive(value):
    if value is None:
        return None
    if value.tzinfo is None:
        return value
    return value.astimezone(MOSCOW).replace(tzinfo=None)


def count_recent_incidents(incidents, hours=24):
    threshold = datetime.now(MOSCOW) - timedelta(hours=hours)
    total = 0
    for incident in incidents:
        recorded_at = incident[6]
        if recorded_at is None:
            continue
        aware = (recorded_at.astimezone(MOSCOW) if recorded_at.tzinfo
                 else recorded_at.replace(tzinfo=MOSCOW))
        if aware > threshold:
            total += 1
    return total


def describe_rule(rule):
    _, asset, rule_type, column, params, threshold, *_ = rule
    if rule_type == "not_null":
        return f"В {asset} поле {column} не должно быть пустым, допустимо нарушений: {threshold}"
    if rule_type == "unique":
        return f"В {asset} значения {column} должны быть уникальны, допустимо нарушений: {threshold}"
    if rule_type == "accepted_values":
        values = ", ".join(map(str, params["values"]))
        return (f"В {asset} поле {column} принимает только значения: {values}, "
                f"допустимо нарушений: {threshold}")
    if rule_type == "non_negative":
        return f"В {asset} поле {column} не должно быть отрицательным, допустимо нарушений: {threshold}"
    if rule_type == "foreign_key":
        return (f"В {asset} значение {column} должно существовать в справочнике "
                f"{REFERENCES[column]}, допустимо нарушений: {threshold}")
    columns = ", ".join(params["columns"])
    return f"В {asset} должны присутствовать колонки: {columns}, допустимо нарушений: {threshold}"


def pill(style, text):
    return f'<span class="pill {style}">{text}</span>'


def section_header(title, note=None):
    note_html = f'<p class="section-note">{note}</p>' if note else ""
    st.markdown(f'<div class="section-head"><h2>{title}</h2>{note_html}</div>', unsafe_allow_html=True)


def empty_state(title, hint):
    st.markdown(f'<div class="empty-state"><div class="empty-icon">{EMPTY_ICON}</div>'
                f'<p class="empty-title">{title}</p><p class="empty-hint">{hint}</p></div>',
                unsafe_allow_html=True)


TABLE_TEMPLATE = """<!doctype html>
<html><head><meta charset="utf-8"><style>
    body {margin: 0; padding: 0; background: #F6F3F1; color: #242424;
          font-family: 'ABC Diatype Mono', ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;}
    .wrap {border: 1px solid #CECAC8; border-radius: 24px; background: #F6F3F1;
           padding: 4px 24px; overflow: auto;}
    table {width: 100%; border-collapse: collapse; font-size: 14px; letter-spacing: -0.28px;}
    th {text-align: left; font-weight: 500; font-size: 12px; letter-spacing: -0.033em;
        text-transform: uppercase; color: #797776; padding: 16px 12px 12px;
        border-bottom: 1px solid #CECAC8; cursor: pointer; user-select: none; white-space: nowrap;}
    th:hover {color: #242424;}
    th .arrow {font-size: 9px; margin-left: 6px;}
    td {padding: 15px 12px; border-bottom: 1px solid #E4DFDA; color: #242424; vertical-align: top;}
    tr:last-child td {border-bottom: none;}
    td.nowrap {white-space: nowrap;}
    tbody tr:hover td {background: #EFEAE6;}
    .selectable tbody tr {cursor: pointer;}
    .selectable tbody tr.selected td {background: rgba(207, 218, 245, .55);}
    a {color: #2B59D1; text-decoration: none;}
    a:hover {text-decoration: underline;}
</style></head><body>
<div class="wrap"><table><thead id="h"></thead><tbody id="b"></tbody></table></div>
<script>
    const DATA = __DATA__;
    const state = {key: DATA.defaultSort ? DATA.defaultSort.key : null,
                   asc: DATA.defaultSort ? !!DATA.defaultSort.asc : true,
                   selected: DATA.selected === undefined ? null : DATA.selected};
    document.body.classList.toggle("selectable", !!DATA.selectable);
    if (DATA.maxHeight) { document.querySelector(".wrap").style.maxHeight = DATA.maxHeight; }
    const esc = s => String(s).replace(/[&<>"]/g,
        m => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[m]));
    const value = (row, col) => row[col.key] === undefined || row[col.key] === null ? "" : row[col.key];
    const sortValue = (row, col) => col.numeric && row[col.numeric] !== undefined
        ? Number(row[col.numeric]) : String(value(row, col));
    function render() {
        const rows = DATA.rows.map((row, index) => Object.assign({}, row, {_i: index}));
        if (state.key) {
            const col = DATA.columns.find(c => c.key === state.key);
            rows.sort((a, b) => {
                const va = sortValue(a, col), vb = sortValue(b, col);
                const cmp = typeof va === "number" ? va - vb : va.localeCompare(vb);
                return state.asc ? cmp : -cmp;
            });
        }
        document.getElementById("h").innerHTML = "<tr>" + DATA.columns.map(c =>
            `<th data-k="${c.key}"${c.width ? ` style="width:${c.width}"` : ""}>${c.label}<span class="arrow">` +
            `${state.key === c.key ? (state.asc ? "▲" : "▼") : ""}</span></th>`).join("") + "</tr>";
        document.getElementById("b").innerHTML = rows.map(row =>
            `<tr data-i="${row._i}"${state.selected === row._i ? ' class="selected"' : ""}>` +
            DATA.columns.map(col => {
                const text = esc(value(row, col));
                const url = col.link ? row[col.link] : null;
                const cell = url ? `<a href="${esc(url)}" target="_blank" rel="noopener">${text}</a>` : text;
                return `<td${col.nowrap ? ' class="nowrap"' : ""}>${cell}</td>`;
            }).join("") + "</tr>").join("");
        document.querySelectorAll("th").forEach(th => th.onclick = () => {
            const key = th.getAttribute("data-k");
            if (state.key === key) { state.asc = !state.asc; }
            else { state.key = key; state.asc = true; }
            render();
        });
        document.querySelectorAll("tbody a").forEach(a => a.onclick = e => e.stopPropagation());
        if (DATA.selectable) {
            document.querySelectorAll("tbody tr").forEach(tr => tr.onclick = () => {
                const anchor = window.parent.document.createElement("a");
                anchor.href = "/?tab=" + DATA.navSlug + "&incident=" + tr.getAttribute("data-i");
                anchor.target = "_self";
                window.parent.document.body.appendChild(anchor);
                anchor.click();
                anchor.remove();
            });
        }
    }
    render();
</script></body></html>
"""


def clickable_table(columns,
                    rows,
                    selectable=False,
                    selected=None,
                    default_sort=None,
                    nav_slug="",
                    max_height=None):
    natural = 50 * len(rows) + 66
    height = natural
    wrap_height = None
    if max_height and natural > max_height:
        height = max_height
        wrap_height = f"{max_height - 10}px"
    payload = json.dumps({"columns": columns,
                          "rows": rows,
                          "selectable": selectable,
                          "selected": selected,
                          "defaultSort": default_sort,
                          "navSlug": nav_slug,
                          "maxHeight": wrap_height},
                         ensure_ascii=False).replace("</", "<\\/")
    return components.html(TABLE_TEMPLATE.replace("__DATA__", payload),
                           height=height,
                           scrolling=False)


AIRFLOW_UI = "http://127.0.0.1:18080"


def airflow_run_url(dag_id, run_id, task_id=None):
    url = f"{AIRFLOW_UI}/dags/{dag_id}/grid?dag_run_id={quote(str(run_id), safe='')}"
    if task_id:
        url = f"{url}&task_id={quote(str(task_id), safe='')}"
    return url


def airflow_password():
    try:
        return Path(AIRFLOW_PASSWORD_FILE).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def airflow_auth_header():
    # Пароль стенда содержит символы вне latin-1, поэтому заголовок собираем в UTF-8.
    credentials = f"admin:{airflow_password()}".encode("utf-8")
    token = base64.b64encode(credentials).decode("ascii")
    return {"Authorization": f"Basic {token}"}


def trigger_scenario(scenario):
    run_id = f"ui_{scenario}_{datetime.now(MOSCOW):%Y%m%d_%H%M%S}"
    try:
        response = requests.post(f"{AIRFLOW_API}/api/v1/dags/load_sales/dagRuns",
                                 json={"dag_run_id": run_id, "conf": {"scenario": scenario}},
                                 headers=airflow_auth_header(),
                                 timeout=20)
    except requests.RequestException as error:
        return None, f"Airflow недоступен: {error.__class__.__name__}."
    if response.status_code == 409:
        return run_id, ("Запуск с таким идентификатором уже создан — "
                        "откройте его в Airflow.")
    if response.status_code >= 300:
        return None, f"Airflow отклонил запуск: HTTP {response.status_code}."
    return run_id, None


def load_run_progress(run_id):
    with database("airflow") as cur:
        cur.execute("SELECT state FROM dag_run WHERE run_id=%s", (run_id,))
        row = cur.fetchone()
        cur.execute("""SELECT task_id,state FROM task_instance
                       WHERE run_id=%s ORDER BY task_id""", (run_id,))
        return (row[0] if row else None), cur.fetchall()


@st.cache_data(ttl=15, show_spinner=False)
def load_results():
    with database() as cur:
        cur.execute("""SELECT count(*),count(*) FILTER (WHERE kind='ETL_FAILURE'),
                              count(*) FILTER (WHERE kind='DQ_VIOLATION')
                       FROM obs.incidents""")
        incidents_total, incidents_etl, incidents_dq = cur.fetchone()
        cur.execute("""SELECT count(*),count(*) FILTER (WHERE j.status='delivered'),
                              percentile_cont(0.5) WITHIN GROUP (
                                  ORDER BY EXTRACT(EPOCH FROM (j.updated_at - i.recorded_at)))
                                  FILTER (WHERE j.status='delivered')
                       FROM obs.investigations j JOIN obs.incidents i USING (incident_id)""")
        investigations_total, investigations_delivered, latency = cur.fetchone()
        cur.execute("""SELECT count(*),count(*) FILTER (
                           WHERE EXISTS (SELECT 1 FROM jsonb_each_text(metrics) e
                                         WHERE e.value::int <> 0))
                       FROM obs.dq_results""")
        checks_total, checks_violated = cur.fetchone()
    return {"incidents_total": incidents_total,
            "incidents_etl": incidents_etl,
            "incidents_dq": incidents_dq,
            "investigations_total": investigations_total,
            "investigations_delivered": investigations_delivered,
            "latency": latency,
            "checks_total": checks_total,
            "checks_violated": checks_violated}


CHART_COLORS = ["#2B59D1", "#A0B5EB", "#F37A0A", "#A7FCCD", "#ECDA98"]
CHANNEL_LABELS = {"counter": "Касса", "kiosk": "Киоск", "mobile_app": "Приложение",
                  "delivery_app": "Доставка"}


def chart_style(figure, height=300):
    figure.update_layout(height=height, margin=dict(l=0, r=0, t=8, b=0),
                         paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                         font=dict(family="ui-monospace, SFMono-Regular, monospace", size=12,
                                   color="#242424"),
                         legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0))
    figure.update_xaxes(showgrid=False, linecolor="#E4DFDA")
    figure.update_yaxes(gridcolor="#E4DFDA", zeroline=False)
    return figure


@st.cache_data(ttl=30, show_spinner=False)
def load_boards():
    with database() as cur:
        cur.execute("""SELECT sales_date, sales_channel, receipts, revenue, avg_check
                       FROM dwh.v_sales_daily ORDER BY sales_date""")
        daily = cur.fetchall()
        cur.execute("""SELECT store, city, receipts, revenue, avg_check
                       FROM dwh.v_store_performance ORDER BY revenue DESC""")
        stores = cur.fetchall()
    return daily, stores


def money(value, compact=False):
    if compact and abs(value) >= 1_000_000:
        return f"{value / 1_000_000:.2f}".replace(".", ",") + " млн ₽"
    return f"{value:,.0f}".replace(",", " ") + " ₽"


def checks_table(checks, run_ids):
    columns = [{"key": "checked", "label": "Проверено (Мск)", "numeric": "checked_ts", "nowrap": True},
               {"key": "batch", "label": "Партия", "width": "22%", "link": "batch_url"},
               {"key": "status", "label": "Статус", "nowrap": True},
               {"key": "total", "label": "Нарушений", "numeric": "total"}]
    columns += [{"key": key, "label": label, "numeric": key} for key, label in METRIC_LABELS.items()]
    columns.append({"key": "period", "label": "Продажи за период"})
    rows = []
    for batch_id, metrics, checked_at, first_sale, last_sale in checks:
        row = {"checked": msk_naive(checked_at).strftime("%d.%m.%Y %H:%M") if checked_at else "—",
               "checked_ts": checked_at.timestamp() if checked_at else 0,
               "batch": batch_id,
               "status": "✕ Нарушения" if any(metrics.values()) else "✓ Чисто",
               "total": sum(metrics.values()),
               "period": f"{msk(first_sale)} – {msk(last_sale)}"}
        if batch_id in run_ids:
            row["batch_url"] = airflow_run_url("load_sales", batch_id)
        for key in METRIC_LABELS:
            row[key] = metrics.get(key)
        rows.append(row)
    return columns, rows


def rule_checks_table(checks, run_ids):
    columns = [{"key": "checked", "label": "Проверено (Мск)", "numeric": "checked_ts"},
               {"key": "batch", "label": "Партия", "link": "batch_url"},
               {"key": "rule", "label": "Правило №", "numeric": "rule"},
               {"key": "type", "label": "Тип"},
               {"key": "column", "label": "Колонка"},
               {"key": "violations", "label": "Нарушений", "numeric": "violations"}]
    rows = []
    for batch_id, metrics, checked_at, _, _ in checks:
        for key, value in metrics.items():
            if not key.startswith("rule:"):
                continue
            parts = key.split(":")
            if len(parts) < 4:
                continue
            try:
                rule_id = int(parts[1])
            except ValueError:
                continue
            rows.append({"checked": msk_naive(checked_at).strftime("%d.%m.%Y %H:%M") if checked_at else "—",
                         "checked_ts": checked_at.timestamp() if checked_at else 0,
                         "batch": batch_id,
                         "batch_url": (airflow_run_url("load_sales", batch_id)
                                       if batch_id in run_ids else None),
                         "rule": rule_id,
                         "type": parts[2],
                         "column": ":".join(parts[3:]),
                         "violations": value})
    return columns, rows


def rules_history_table(decided):
    columns = [{"key": "no", "label": "№", "numeric": "no", "nowrap": True},
               {"key": "rule", "label": "Правило", "width": "48%"},
               {"key": "decision", "label": "Решение", "nowrap": True},
               {"key": "proposed", "label": "Предложено (Мск)", "numeric": "proposed_ts", "nowrap": True},
               {"key": "approved", "label": "Утверждено (Мск)", "numeric": "approved_ts", "nowrap": True}]
    rows = []
    for rule in decided:
        rows.append({"rule": describe_rule(rule),
                     "no": rule[0],
                     "decision": "✓ Утверждено" if rule[6] == "approved" else "✕ Отклонено",
                     "proposed": msk(rule[8]),
                     "proposed_ts": rule[8].timestamp() if rule[8] else 0,
                     "approved": msk(rule[9]),
                     "approved_ts": rule[9].timestamp() if rule[9] else 0})
    return columns, rows


def render_incident(incident):
    (incident_id, dag_id, run_id, task_id, kind, details,
     recorded_at, inv_status, result) = incident
    kind_label = INCIDENT_KINDS.get(kind, kind)
    label = f"№{incident_id} {kind_label}: {dag_id} / {task_id} — {msk(recorded_at)}"
    with st.expander(label, expanded=True):
        if inv_status:
            status_style, status_text = INVESTIGATION_STATES.get(inv_status, ("info", inv_status))
        else:
            status_style, status_text = "muted", "не запускался"
        st.markdown(f"Разбор Hermes: {pill(status_style, status_text)}", unsafe_allow_html=True)
        if result:
            st.markdown(f"**Причина.** {result.get('reason') or 'не указана'}")
            st.markdown(f"**Место.** {result.get('place') or 'не указано'}")
            if result.get("evidence"):
                st.code(result["evidence"], language=None)
            st.markdown(f"**Что проверить.** {result.get('action') or 'не указано'}")
            proposal = result.get("proposal")
            if proposal:
                proposal_rule = proposal.get("rule_id", "—")
                proposal_pill = pill("info", f"Правило №{proposal_rule}")
                st.markdown(f"{proposal_pill} Предложено — на вкладке «Правила».",
                            unsafe_allow_html=True)
        detail_text = str(details or "Детали не переданы.")
        detail_lines = [line for line in detail_text.splitlines() if line.strip()]
        raw_details = html.escape("\n".join(detail_lines))
        raw_run = html.escape(str(run_id or "—"))
        st.markdown(f'<details class="raw-details"><summary>Детали инцидента</summary>'
                    f'<pre>{raw_details}</pre><p class="raw-run">Запуск: {raw_run}</p></details>',
                    unsafe_allow_html=True)


def render_pending_rule(rule):
    rule_id = rule[0]
    source_id = rule[7] if rule[7] is not None else "—"
    source_html = f"Из разбора №{source_id}, {msk(rule[8])}"
    if rule[10] and rule[11]:
        source_url = airflow_run_url(rule[10], rule[11])
        source_html = f'Из <a href="{source_url}" target="_blank">разбора №{source_id}</a>, {msk(rule[8])}'
    with st.container(key=f"rule_card_{rule_id}"):
        st.markdown(f'<div class="rule-head">{pill("wait", "Ждёт решения")}'
                    f'<span class="rule-number">Правило №{rule_id}</span>'
                    f'<span class="rule-source">{source_html}</span></div>',
                    unsafe_allow_html=True)
        st.markdown(describe_rule(rule))
        approve_col, reject_col = st.columns(2, gap="small")
        approve_clicked = approve_col.button("Утвердить",
                                             key=f"approve_{rule_id}",
                                             type="primary",
                                             use_container_width=True)
        reject_clicked = reject_col.button("Отклонить", key=f"reject_{rule_id}", use_container_width=True)
        if approve_clicked:
            if set_rule_status(rule_id, "approved"):
                st.session_state["flash"] = f"Правило №{rule_id} утверждено"
                st.rerun()
            st.warning("Правило уже обработано — обновите страницу.")
        if reject_clicked:
            if set_rule_status(rule_id, "rejected"):
                st.session_state["flash"] = f"Правило №{rule_id} отклонено"
                st.rerun()
            st.warning("Правило уже обработано — обновите страницу.")


@st.fragment(run_every="4s")
def render_run_progress(run_id):
    dag_state, tasks = load_run_progress(run_id)
    if dag_state is None:
        st.markdown(f"Прогон `{run_id}` ещё не появился в Airflow.", unsafe_allow_html=True)
        return
    style, label = TASK_STATES.get(dag_state, ("wait", dag_state))
    st.markdown(f'{pill(style, label)} Прогон <code>{run_id}</code> · обновляется каждые 4 с',
                unsafe_allow_html=True)
    for task_id, task_state in tasks:
        task_style, task_label = TASK_STATES.get(task_state or "", ("muted", "не запускалась"))
        st.markdown(f'{pill(task_style, task_label)} <code>{task_id}</code>', unsafe_allow_html=True)
    if not tasks:
        st.caption("Задачи ещё не созданы — планировщик обрабатывает запуск.")
    if dag_state in RUN_FINISHED:
        st.markdown(f"[Открыть запуск в Airflow →]"
                    f"({airflow_run_url('load_sales', run_id)})")
        st.caption("Результат партии — на вкладке «Проверки», "
                   "инцидент и разбор — на «Инцидентах».")


st.set_page_config(page_title="Наблюдаемость продаж", layout="wide")
st.markdown(STYLE, unsafe_allow_html=True)

runs = load_runs()
incidents = load_incidents()
checks = load_checks()
rules = load_rules()

pending_count = sum(1 for rule in rules if rule[6] == "pending")
recent_incidents = count_recent_incidents(incidents)
latest_violated = any(checks[0][1].values()) if checks else False

flash_message = st.session_state.pop("flash", None)
if flash_message:
    st.toast(flash_message)

if checks and latest_violated:
    status_style, status_text = "warn", "Есть нарушения"
elif checks:
    status_style, status_text = "ok", "Данные в норме"
else:
    status_style, status_text = "idle", "Проверок ещё нет"

st.markdown(f'<div class="eyebrow"><span class="eyebrow-left">{APP_ICON}'
            f'<b>Data Observability</b> · MVP</span>'
            f'<span>ВКР · МГТУ им. Н.Э. Баумана</span></div>',
            unsafe_allow_html=True)

st.markdown(f'<div class="hero"><div class="hero-copy"><h1>Наблюдаемость продаж</h1>'
            f'<p>Журнал ETL, качества данных и разборов агента Hermes</p></div>'
            f'<div class="status-chip {status_style}"><span class="status-dot"></span>'
            f'{status_text}</div></div>',
            unsafe_allow_html=True)

nav_slugs = {"Сводка": "summary", "Доски": "boards", "Результаты": "results",
            "Инциденты": "incidents", "Проверки": "checks", "Правила": "rules",
            "О системе": "about"}
slug_labels = {value: key for key, value in nav_slugs.items()}
current_tab = st.query_params.get("tab", "summary")
if current_tab not in slug_labels:
    current_tab = "summary"
nav_html = "".join(
    f'<a class="seg{" active" if slug == current_tab else ""}" href="/?tab={slug}">{label}</a>'
    for label, slug in nav_slugs.items())
tab_descriptions = {
    "summary": "Общее состояние стенда: инциденты за сутки, правила на утверждении, "
               "результат последней партии и последние запуски DAG Airflow.",
    "boards": "Три аналитические доски по витринам хранилища: выручка и каналы продаж, "
              "рестораны и территории, качество данных и инциденты.",
    "results": "Сводные показатели стенда для оценки: инциденты, доля разобранных, "
               "скорость реакции агента, эффект утверждённых правил и состояние партий.",
    "about": "Как устроен стенд: контуры, роль агента Hermes, границы ответственности и ограничения "
             "демонстрационных данных.",
    "incidents": "Сбои ETL и нарушения качества данных. Клик по строке открывает разбор Hermes — "
                 "вероятную причину, доказательства из лога и рекомендации. Имена DAG и задачи ведут в Airflow.",
    "checks": "Проверки качества каждой партии продаж. Партия — один запуск load_sales: чеки, позиции "
              "и оплаты до публикации в хранилище. Нарушения блокируют публикацию.",
    "rules": "Правила качества данных. Hermes предлагает правило после разбора инцидента, "
             "вы утверждаете или отклоняете его. Утверждённые исполняются на каждой следующей партии."}
st.markdown(f'<p class="tab-desc">{tab_descriptions[current_tab]}</p>', unsafe_allow_html=True)
st.markdown(f'<nav class="segmented">{nav_html}</nav>', unsafe_allow_html=True)
if current_tab == "summary":
    with st.container(key="summary_metrics"):
        metric_columns = st.columns(3, gap="medium")
        metric_columns[0].metric("Инцидентов за 24 часа", recent_incidents)
        metric_columns[1].metric("Правил на утверждении", pending_count)
        if checks:
            metric_columns[2].metric("Последняя партия",
                                     "Нарушения" if latest_violated else "Чисто",
                                     delta=msk(checks[0][2]),
                                     delta_color="off")
        else:
            metric_columns[2].metric("Последняя партия", "—")

    section_header("Демонстрационные сценарии",
                   "Запуск load_sales одной кнопкой. Сценарий передаётся в conf запуска, "
                   "результат — на вкладках «Проверки» и «Инциденты».")
    scenario_columns = st.columns(len(SCENARIOS), gap="small")
    for column, (scenario, spec) in zip(scenario_columns, SCENARIOS.items()):
        clicked = column.button(spec["label"],
                                key=f"scenario_{scenario}",
                                type="primary" if spec["primary"] else "secondary",
                                use_container_width=True)
        column.caption(spec["hint"])
        if clicked:
            run_id, error = trigger_scenario(scenario)
            if error:
                st.session_state["run_error"] = error
            else:
                st.session_state["active_run"] = run_id
                st.session_state["run_error"] = None
            st.rerun()

    run_error = st.session_state.get("run_error")
    if run_error:
        st.error(run_error)
    active_run = st.session_state.get("active_run")
    if active_run:
        render_run_progress(active_run)

    section_header("Последние запуски", f"Записей: {len(runs)}. Сортировка — по клику на заголовок, "
                                         "клик по DAG открывает запуск в Airflow.")
    if runs:
        run_rows = []
        for row in runs:
            started = row[4] or row[3]
            run_rows.append({"dag": row[0],
                             "dag_url": airflow_run_url(row[0], row[1]),
                             "start": msk(started),
                             "start_ts": started.timestamp() if started else 0,
                             "state": RUN_STATES.get(row[2], row[2]),
                             "run": row[1]})
        clickable_table([{"key": "dag", "label": "DAG", "link": "dag_url", "width": "22%"},
                         {"key": "start", "label": "Старт (Мск)", "numeric": "start_ts", "nowrap": True},
                         {"key": "state", "label": "Состояние", "nowrap": True},
                         {"key": "run", "label": "Запуск"}],
                        run_rows)
    else:
        empty_state("Запусков пока нет", "Запустите load_sales — история запусков появится здесь.")

if current_tab == "incidents":
    section_header("Журнал инцидентов", f"Записей: {len(incidents)}. Сортировка — по клику на заголовок, "
                                        "клик по строке — разбор ниже, клик по DAG или задаче — Airflow.")
    if not incidents:
        empty_state("Инцидентов нет",
                    "Запустите load_sales со сценарием bad — нарушение качества появится здесь "
                    "вместе с разбором Hermes.")
    else:
        incident_rows = []
        sorted_incidents = sorted(incidents, key=lambda item: item[0])
        for row in sorted_incidents:
            incident_rows.append({"no": row[0],
                                  "start": msk(row[6]),
                                  "start_ts": row[6].timestamp() if row[6] else 0,
                                  "type": INCIDENT_KINDS.get(row[4], row[4]),
                                  "dag": row[1],
                                  "dag_url": airflow_run_url(row[1], row[2]),
                                  "task": row[3],
                                  "task_url": airflow_run_url(row[1], row[2], row[3]),
                                  "разбор": INVESTIGATION_STATUS.get(row[7], row[7] or "— Нет разбора")})
        selected_incident = st.query_params.get("incident")
        selected_index = (int(selected_incident) if selected_incident
                          and selected_incident.isdigit()
                          and int(selected_incident) < len(sorted_incidents) else None)
        clickable_table([{"key": "no", "label": "№", "numeric": "no"},
                         {"key": "start", "label": "Время (Мск)", "numeric": "start_ts", "nowrap": True},
                         {"key": "type", "label": "Тип", "nowrap": True},
                         {"key": "dag", "label": "DAG", "link": "dag_url"},
                         {"key": "task", "label": "Задача", "link": "task_url"},
                         {"key": "разбор", "label": "Разбор Hermes", "nowrap": True}],
                        incident_rows,
                        selectable=True,
                        selected=selected_index,
                        default_sort={"key": "no", "asc": True},
                        nav_slug="incidents")
        if selected_index is not None:
            section_header("Разбор Hermes", f"Инцидент №{sorted_incidents[selected_index][0]}.")
            render_incident(sorted_incidents[selected_index])

if current_tab == "checks":
    section_header("Партии", f"Проверок: {len(checks)}. Сортировка — по клику на заголовок.")
    if checks:
        run_ids = load_sales_runs()
        check_columns, check_rows = checks_table(checks, run_ids)
        clickable_table(check_columns,
                        check_rows,
                        default_sort={"key": "checked", "asc": False},
                        max_height=420)
        rule_columns, rule_rows = rule_checks_table(checks, run_ids)
        section_header("Проверки правил", "Счётчики утверждённых правил по партиям.")
        if not rule_rows:
            st.caption("Утверждённые правила ещё не проверялись — счётчики появятся после следующей партии.")
        else:
            clickable_table(rule_columns,
                            rule_rows,
                            default_sort={"key": "checked", "asc": False},
                            max_height=360)
    else:
        empty_state("Проверок ещё не было",
                    "Запустите load_sales — check_sales запишет метрики партии сюда.")

if current_tab == "boards":
    daily, stores = load_boards()
    if not daily:
        empty_state("Витрины пусты",
                    "Загрузите партию продаж — витрины dwh.v_sales_daily и dwh.v_store_performance "
                    "заполнятся из слоя dwh.")
    else:
        revenue = sum(float(row[3]) for row in daily)
        receipts = sum(row[2] for row in daily)
        violated = sum(1 for check in checks[:10] if any(check[1].values()))
        with st.container(key="board_metrics"):
            header_columns = st.columns(4, gap="medium")
            header_columns[0].metric("Выручка, млн ₽",
                                     f"{revenue / 1_000_000:.2f}".replace(".", ","),
                                     delta="слой dwh", delta_color="off")
            header_columns[1].metric("Чеков", f"{receipts:,}".replace(",", " "))
            header_columns[2].metric("Средний чек", money(revenue / receipts) if receipts else "—")
            header_columns[3].metric("Партий с нарушениями", f"{violated} из {len(checks[:10])}",
                                     delta="журнал obs.dq_results", delta_color="off")

        section_header("Доска 1. Выручка и каналы продаж",
                       "Витрина dwh.v_sales_daily: выручка по дням и каналам, средний чек.")
        by_day, by_channel = {}, {}
        for sales_date, channel, channel_receipts, channel_revenue, avg_check in daily:
            by_day.setdefault(sales_date, {})[channel] = float(channel_revenue)
            bucket = by_channel.setdefault(channel, {"revenue": 0.0, "receipts": 0,
                                                     "avg": float(avg_check or 0)})
            bucket["revenue"] += float(channel_revenue)
            bucket["receipts"] += channel_receipts
        days = sorted(by_day)
        revenue_figure = go.Figure()
        for index, channel in enumerate(CHANNEL_LABELS):
            revenue_figure.add_bar(x=days, y=[by_day[day].get(channel, 0) for day in days],
                                   name=CHANNEL_LABELS[channel],
                                   marker_color=CHART_COLORS[index % len(CHART_COLORS)])
        revenue_figure.update_layout(barmode="stack")
        revenue_figure.update_xaxes(tickformat="%d.%m")
        channel_figure = px.bar(
            x=[CHANNEL_LABELS.get(channel, channel) for channel in by_channel],
            y=[bucket["revenue"] / 1_000_000 for bucket in by_channel.values()],
            labels={"x": "Канал", "y": "млн ₽"},
            color=[CHANNEL_LABELS.get(channel, channel) for channel in by_channel],
            color_discrete_sequence=CHART_COLORS)
        channel_figure.update_layout(showlegend=False)
        left, right = st.columns([3, 2], gap="large")
        left.plotly_chart(chart_style(revenue_figure, 320), use_container_width=True)
        right.plotly_chart(chart_style(channel_figure, 320), use_container_width=True)
        st.caption("Стек выручки по дням; справа — вклад канала продаж за весь период витрины.")

        section_header("Доска 2. Рестораны и территории",
                       "Витрина dwh.v_store_performance: выручка, число чеков и средний чек.")
        store_figure = px.bar(x=[float(row[3]) / 1_000_000 for row in stores],
                              y=[f"{row[0]} · {row[1]}" for row in stores],
                              orientation="h", labels={"x": "млн ₽", "y": ""},
                              color_discrete_sequence=["#2B59D1"])
        store_figure.update_layout(yaxis={"autorange": "reversed"})
        store_table = [{"Ресторан": f"{row[0]}, {row[1]}", "Чеков": row[2],
                        "Выручка": money(row[3], compact=True),
                        "Доля": f"{float(row[3]) / revenue:.1%}"} for row in stores]
        left, right = st.columns([3, 2], gap="large")
        left.plotly_chart(chart_style(store_figure, 320), use_container_width=True)
        with right:
            st.dataframe(store_table, hide_index=True, use_container_width=True)
        st.caption("Сравнение ресторанов по выручке витрины; доля считается от общей выручки.")

        section_header("Доска 3. Качество данных и инциденты",
                       "Журнал obs.dq_results, obs.incidents и obs.dq_rules в разрезе партий.")
        metric_totals = {}
        for check in checks:
            for key, value in check[1].items():
                if key.startswith("rule:"):
                    continue
                label = METRIC_LABELS.get(key, key)
                metric_totals[label] = metric_totals.get(label, 0) + int(value)
        kind_totals = {}
        for incident in incidents:
            kind_totals[INCIDENT_KINDS.get(incident[4], incident[4])] = \
                kind_totals.get(INCIDENT_KINDS.get(incident[4], incident[4]), 0) + 1
        if metric_totals:
            metric_figure = px.bar(x=list(metric_totals.values()),
                                   y=list(metric_totals),
                                   orientation="h",
                                   labels={"x": "Нарушений", "y": ""},
                                   color_discrete_sequence=["#F37A0A"])
            metric_figure.update_layout(yaxis={"autorange": "reversed"})
            kind_figure = px.bar(x=list(kind_totals),
                                 y=list(kind_totals.values()),
                                 labels={"x": "Тип инцидента", "y": "Инцидентов"},
                                 color_discrete_sequence=["#2B59D1"])
            left, right = st.columns(2, gap="large")
            left.plotly_chart(chart_style(metric_figure, 300), use_container_width=True)
            right.plotly_chart(chart_style(kind_figure, 300), use_container_width=True)
            st.caption("Слева — сумма нарушений по метрикам проверок за последние партии, "
                       "справа — инциденты журнала по типам.")
        else:
            st.caption("Проверок ещё не было: запустите load_sales, чтобы наполнить журнал.")

if current_tab == "results":
    results = load_results()
    decided_rules = [rule for rule in rules if rule[6] != "pending"]
    approved_count = sum(1 for rule in rules if rule[6] == "approved")
    rejected_count = sum(1 for rule in rules if rule[6] == "rejected")
    rule_hits = sum(rule[12] for rule in rules)
    latency = results["latency"]
    latency_text = f"{latency:.0f} с" if latency is not None else "—"
    delivered_share = (f"из {results['investigations_total']}"
                       if results["investigations_total"] else "разборов нет")

    with st.container(key="results_metrics"):
        first_row = st.columns(3, gap="medium")
        first_row[0].metric("Инцидентов", results["incidents_total"],
                            delta=f"ETL {results['incidents_etl']} · качество {results['incidents_dq']}",
                            delta_color="off")
        first_row[1].metric("Разобрано агентом", results["investigations_delivered"],
                            delta=delivered_share, delta_color="off")
        first_row[2].metric("Медиана реакции", latency_text,
                            delta="от инцидента до готового разбора", delta_color="off")
        second_row = st.columns(3, gap="medium")
        second_row[0].metric("Партий проверено", results["checks_total"],
                             delta=f"с нарушениями {results['checks_violated']}", delta_color="off")
        second_row[1].metric("Правил утверждено", approved_count,
                             delta=f"ждёт {len([r for r in rules if r[6] == 'pending'])} · "
                                   f"отклонено {rejected_count}", delta_color="off")
        second_row[2].metric("Срабатываний правил", rule_hits,
                             delta="сумма нарушений утверждённых правил", delta_color="off")

    section_header("Эффект правил", "Сколько нарушений поймало каждое правило качества данных.")
    if decided_rules:
        columns = [{"key": "no", "label": "№", "numeric": "no", "nowrap": True},
                   {"key": "rule", "label": "Правило", "width": "52%"},
                   {"key": "decision", "label": "Решение", "nowrap": True},
                   {"key": "hits", "label": "Срабатываний", "numeric": "hits"}]
        rows = [{"no": rule[0],
                 "rule": describe_rule(rule),
                 "decision": "✓ Утверждено" if rule[6] == "approved" else "✕ Отклонено",
                 "hits": rule[12]} for rule in decided_rules]
        clickable_table(columns, rows, default_sort={"key": "no", "asc": True}, max_height=320)
    else:
        st.caption("Правила ещё не предлагались — эффект появится после первого решения.")

    section_header("Сценарии демонстрации",
                   "Каждое воспроизведение запускает load_sales с conf-параметром сценария.")
    scenario_rows = [{"name": spec["label"],
                      "scenario": scenario,
                      "result": spec["hint"]} for scenario, spec in SCENARIOS.items()]
    clickable_table([{"key": "name", "label": "Сценарий", "nowrap": True},
                     {"key": "scenario", "label": "conf", "nowrap": True},
                     {"key": "result", "label": "Ожидаемый результат"}],
                    scenario_rows)
    st.caption("Показатели рассчитаны по текущему журналу стенда и не являются статистически "
               "репрезентативной выборкой.")

if current_tab == "about":
    section_header("Что делает система",
                   "Сквозная цепочка от источника до расследования инцидента.")
    st.markdown("""
Источник продаж → Airflow (`load_sales`, `load_references`) → слои `raw` / `staging` / `dwh` в PostgreSQL →
проверки качества (`check_sales`) → журнал наблюдаемости `obs.*` → агент Hermes собирает свидетельства из лога
и формулирует гипотезу → инженер утверждает или отклоняет предложенное правило → следующая партия исполняет
утверждённые правила.
""")
    section_header("Контуры", "Что за что отвечает.")
    st.markdown("""
- **Airflow 2.10.5** — оркестрация ETL, логи попыток, идентификаторы запусков.
- **PostgreSQL 17.6** — `retail_source` (источник), `sales_demo` (`raw`, `staging`, `dwh`, `obs`), `airflow` (служебная).
- **LiteLLM** — шлюз к модели `incident-analysis`, ключ провайдера хранится в `.env`.
- **Hermes Agent 0.23.3** — разбор инцидентов по скиллу `airflow-incident`, доступ только чтение.
- **Streamlit 1.41** — журнал и доски: сводка, доски, результаты, инциденты, проверки, правила.
- **Telegram** — доставка алертов и ответов агента через внутренний Xray-шлюз.
""")
    section_header("Границы ответственности агента",
                   "Что агент делает сам, а что остаётся за инженером.")
    st.markdown("""
- Читает инцидент, лог попытки, схему и историю проверок — только чтение, без произвольного SQL.
- Формулирует гипотезу с цитатой из лога; цитата сверяется с файлом лога перед сохранением разбора.
- Предлагает правило качества, но не активирует его: включение — решение инженера.
- Не правит ETL-код, не перезапускает задачи и не исправляет данные.
- Вывод агента — гипотеза с ограничениями, а не доказанная причинно-следственная связь.
""")
    section_header("Ограничения стенда", "Что важно помнить при оценке результатов.")
    st.markdown("""
- Данные синтетические: 1000 чеков учебной партии, шесть магазинов, два контрольных чека.
- Объём истории мал, поэтому метрики показывают работоспособность цепочки, а не качество модели.
- Аутентификация Airflow отключена (`AIRFLOW__WEBSERVER__AUTHENTICATE=false`), порт слушает только
  127.0.0.1; стенд не предназначен для публикации в сеть.
- Внешних запросов к LLM без ключа нет: без `DEEPSEEK_API_KEY` разбор не выполнится, инцидент останется
  в очереди.
""")
    st.caption(f"Стенд vkr-mvp · Airflow {AIRFLOW_UI} · Streamlit {st.__version__} · "
               f"описание запуска — mvp/README.md")

if current_tab == "rules":
    pending_rules = [rule for rule in rules if rule[6] == "pending"]
    decided_rules = [rule for rule in rules if rule[6] != "pending"]
    if not rules:
        empty_state("Предложений пока нет",
                    "После разбора DQ-инцидента Hermes предложит правило — оно появится здесь "
                    "и будет ждать вашего решения.")
    else:
        section_header("Ждут решения", f"Предложений: {len(pending_rules)}. Решение применяется сразу.")
        if pending_rules:
            for rule in pending_rules:
                render_pending_rule(rule)
        else:
            st.caption("Очередь пуста — все предложенные правила рассмотрены.")
        section_header("История решений", "Утверждённые и отклонённые правила.")
        if decided_rules:
            history_columns, history_rows = rules_history_table(decided_rules)
            clickable_table(history_columns,
                            history_rows,
                            default_sort={"key": "no", "asc": True},
                            max_height=360)
        else:
            st.caption("Решений пока нет — история появится после первого решения.")

components.html('<script>window.parent.document.querySelectorAll("nav.segmented a")'
                '.forEach(a => { a.target = "_self"; a.rel = ""; });</script>', height=0)
