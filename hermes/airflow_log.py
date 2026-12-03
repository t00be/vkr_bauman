"""Expose one read-only Airflow tool to Hermes."""
from pathlib import Path

from mcp.server.mcpserver import MCPServer

from attempt_evidence import attempt_evidence

server = MCPServer("airflow")


@server.tool()
def get_task_log(dag_id: str, run_id: str, task_id: str, try_number: int) -> dict:
    """Read exception lines and frame locations from the identified Airflow attempt."""
    return attempt_evidence(Path("/airflow-logs"), dag_id, run_id, task_id, try_number)


if __name__ == "__main__":
    server.run()
