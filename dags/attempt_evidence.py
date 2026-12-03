"""Read the diagnostic lines of one retail ETL task attempt."""
import hashlib
import re
from pathlib import Path

IDENTIFIER = re.compile(r"[A-Za-z0-9_:+.=@-]{1,250}")
EXCEPTION = re.compile(r"^[\w.]+(?:Error|Exception|Violation|UndefinedTable|UndefinedColumn):|^psycopg2\.errors\.\w+:")
SECRET = re.compile(r"(?i)(?:\b(?:token|password|secret|api[_-]?key)\s*[=:]\s*\S+|"
                    r"\w+://[^/\s]+:[^/\s]+@|\bsk-[\w-]+|\bbot\d+:[\w-]+)")


def attempt_evidence(root: Path, dag_id: str, run_id: str, task_id: str, try_number: int) -> dict:
    """Read exception lines and frame locations from the identified Airflow attempt."""
    if dag_id not in {"load_sales", "load_references"} or try_number < 1:
        raise ValueError("Unsupported DAG or attempt")
    if not all(IDENTIFIER.fullmatch(value) for value in (run_id, task_id)):
        raise ValueError("Invalid task or run identifier")
    path = (root / f"dag_id={dag_id}" / f"run_id={run_id}" / f"task_id={task_id}" / f"attempt={try_number}.log")
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError("Invalid log path")
    try:
        with path.open("rb") as stream:
            stream.seek(max(0, stream.seek(0, 2) - 131072))
            lines = stream.read().decode("utf-8", errors="replace").splitlines()
    except FileNotFoundError:
        return {"status": "log_missing"}
    errors = []
    frames = []
    for line in lines:
        if EXCEPTION.match(line):
            errors.append(SECRET.sub("***", line)[:900])
        elif line.lstrip().startswith('File "/opt/airflow/dags/'):
            frames.append(line.strip()[:240])
    if not errors:
        return {"status": "no_exception_line"}
    evidence = errors[-1]
    return {"status": "found",
            "evidence": evidence,
            "place": frames[-1] if frames else "",
            "receipt": hashlib.sha256(evidence.encode()).hexdigest()}

