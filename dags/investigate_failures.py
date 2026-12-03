import html
import json
import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
import requests
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python import PythonOperator
from psycopg2.extras import Json

from attempt_evidence import attempt_evidence
from dq_rules import validate_proposal
from retail_database import database
from vkr_failure_callback import MessengerFailureCallback

LOGGER = logging.getLogger(__name__)
CLASSES = {"Schema", "Data Quality", "Connection", "Permission", "OOM", "ImportError", "FileSystem", "Config",
           "Unknown"}


def investigate(identity):
    instructions = Path("/opt/airflow/airflow-incident.md").read_text()
    messages = [{"role": "system", "content": instructions}, {"role": "user", "content": json.dumps(identity)}]
    response = requests.post("http://hermes:8642/v1/chat/completions",
                             headers={"Authorization": "Bearer " + os.environ["HERMES_API_KEY"]},
                             json={"model": "hermes-agent", "messages": messages, "stream": False},
                             timeout=(5, 150))
    response.raise_for_status()
    content = response.json()["choices"][0]["message"]["content"].strip()
    result = json.loads(content.removeprefix("```json").removesuffix("```").strip())
    expected = attempt_evidence(Path(conf.get("logging", "base_log_folder")), **identity)
    if expected["status"] != "found" and result == expected:
        reason = ("Файл лога попытки не найден." if result["status"] == "log_missing"
                  else "В доступном фрагменте лога строка исключения не найдена.")
        return dict(kind="Unknown",
                    reason=reason,
                    evidence="",
                    place="",
                    action="Проверить полный лог попытки в Airflow.")
    if not isinstance(result, dict) or result.get("kind") not in CLASSES:
        raise ValueError("Invalid investigation class or missing log")
    for key in ("reason", "action", "evidence", "place"):
        if not isinstance(result.get(key), str) or len(result[key]) > 1000 or (key != "place" and not result[key]):
            raise ValueError("Incomplete investigation")
    if expected["status"] != "found" or any(result.get(k) != expected[k] for k in ("receipt", "place", "evidence")):
        raise ValueError("Unconfirmed evidence")
    proposal = result.get("proposal")
    if proposal is not None:
        try:
            proposal = validate_proposal(proposal)
        except ValueError as error:
            LOGGER.warning("Предложение правила отклонено валидатором: %s", error)
            proposal = None
    verified = {key: result[key] for key in ("kind", "reason", "action", "evidence", "place")}
    if proposal is not None:
        verified["proposal"] = proposal
    return verified


def process_incident():
    with database() as cur:
        cur.execute("""UPDATE obs.investigations SET status='delivery_uncertain',updated_at=now()
                       WHERE status='sending' AND updated_at < now()-interval '5 minutes'""")
        cur.execute("""SELECT j.investigation_id,i.dag_id,i.run_id,i.task_id,j.try_number,j.result,j.attempts
                       FROM obs.investigations j JOIN obs.incidents i USING (incident_id)
                       WHERE j.status IN ('pending','ready') AND j.next_attempt_at <= now()
                       ORDER BY j.next_attempt_at,j.investigation_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED""")
        row = cur.fetchone()
        if not row:
            return
        job_id, dag_id, run_id, task_id, attempt, result, attempts = row
        if result is None:
            identity = dict(dag_id=dag_id, run_id=run_id, task_id=task_id, try_number=attempt)
            try:
                result = investigate(identity)
            except (requests.RequestException, ValueError, KeyError, IndexError, TypeError, AttributeError) as error:
                cur.execute("""UPDATE obs.investigations SET attempts=attempts+1, status=%s, last_error=%s,
                               next_attempt_at=now()+interval '1 minute', updated_at=now() WHERE investigation_id=%s""",
                            ("failed" if attempts >= 2 else "pending", type(error).__name__, job_id))
                LOGGER.warning("Investigation %s could not be verified: %s", job_id, type(error).__name__)
                return
            proposal = result.get("proposal")
            if proposal is not None:
                cur.execute("""INSERT INTO obs.dq_rules (asset,column_name,rule_type,params,threshold,proposed_by)
                               VALUES (%s,%s,%s,%s,%s,%s)
                               ON CONFLICT (asset,column_name,rule_type,params) DO NOTHING
                               RETURNING rule_id""",
                            (proposal["asset"], proposal["column_name"], proposal["rule_type"],
                             Json(proposal["params"]), proposal["threshold"], job_id))
                row = cur.fetchone()
                if row:
                    proposal["rule_id"] = row[0]
            cur.execute("""UPDATE obs.investigations SET result=%s,status='ready',attempts=attempts+1,
                           last_error=NULL,updated_at=now() WHERE investigation_id=%s""",
                        (Json(result), job_id))

    with database() as cur:
        cur.execute("""UPDATE obs.investigations SET status='sending',updated_at=now()
                       WHERE investigation_id=%s AND status='ready' RETURNING chat_id,alert_message_id""",
                    (job_id,))
        target = cur.fetchone()
    if not target:
        return
    fields = {key: html.escape(value) for key, value in result.items() if isinstance(value, str)}
    blocks = [f"<b>Разбор · {fields['kind']}</b>", fields["reason"]]
    if fields["evidence"]:
        blocks.append(f"<pre>{fields['evidence']}</pre>")
    if fields["place"]:
        blocks.append(f"<b>Место:</b> {fields['place']}")
    blocks.append(f"<b>Что проверить:</b> {fields['action']}")
    proposal = result.get("proposal")
    if proposal is not None and proposal.get("rule_id"):
        blocks.append(f"<b>Предложено правило качества №{proposal['rule_id']}</b> "
                      f"({proposal['rule_type']} · {proposal['asset']} · {proposal['column_name']}) — "
                      "ожидает утверждения в obs.dq_rules.")
    try:
        _, reply_id = MessengerFailureCallback()._send_to_telegram("\n\n".join(blocks), LOGGER, reply_to=target)
    except Exception:
        with database() as cur:
            cur.execute("""UPDATE obs.investigations SET status='delivery_uncertain',updated_at=now()
                           WHERE investigation_id=%s""",
                        (job_id,))
        raise
    with database() as cur:
        cur.execute("""UPDATE obs.investigations SET status='delivered',reply_message_id=%s,updated_at=now()
                       WHERE investigation_id=%s""",
                    (reply_id, job_id))


with DAG("investigate_failures",
         start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
         schedule="* * * * *",
         catchup=False,
         max_active_runs=1):
    PythonOperator(task_id="investigate_and_reply",
                   python_callable=process_incident,
                   execution_timeout=timedelta(minutes=5))
