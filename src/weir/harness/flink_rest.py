import json
import urllib.parse
import urllib.request
from typing import Any, cast


class FlinkRest:
    """A small client for the Flink REST API, built on urllib only."""

    def __init__(self, base_url: str = "http://127.0.0.1:8081") -> None:
        self._base = base_url.rstrip("/")

    def _request(self, path: str, method: str = "GET") -> Any:
        request = urllib.request.Request(f"{self._base}{path}", method=method)
        with urllib.request.urlopen(request, timeout=10) as response:
            body = response.read()
        return json.loads(body) if body else {}

    def overview(self) -> dict[str, Any]:
        return cast(dict[str, Any], self._request("/overview"))

    def taskmanager_ids(self) -> set[str]:
        reply = self._request("/taskmanagers")["taskmanagers"]
        return {str(tm["id"]) for tm in reply}

    def jobs(self) -> list[dict[str, Any]]:
        return cast(list[dict[str, Any]], self._request("/jobs/overview")["jobs"])

    def job(self, job_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], self._request(f"/jobs/{job_id}"))

    def checkpoints(self, job_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], self._request(f"/jobs/{job_id}/checkpoints"))

    def _vertex(self, job_id: str, vertex_name_prefix: str) -> dict[str, Any]:
        vertices = self.job(job_id)["vertices"]
        matches = [v for v in vertices if str(v["name"]).startswith(vertex_name_prefix)]
        if not matches:
            names = [v["name"] for v in vertices]
            raise LookupError(f"no vertex name starts with {vertex_name_prefix!r}; have {names}")
        return cast(dict[str, Any], matches[0])

    def input_watermarks(self, job_id: str, vertex_name_prefix: str) -> dict[str, str]:
        """Current input watermark per subtask of the first vertex matching the name prefix."""
        vertex = self._vertex(job_id, vertex_name_prefix)
        reply = self._request(f"/jobs/{job_id}/vertices/{vertex['id']}/watermarks")
        return {str(item["id"]): str(item["value"]) for item in reply}

    def vertex_metric(
        self,
        job_id: str,
        vertex_name_prefix: str,
        metric_suffix: str,
        absent: str | None = None,
    ) -> list[str]:
        """One value per subtask of the first vertex whose name starts with the prefix.

        The metric is picked by name suffix, because Flink prefixes subtask metrics with
        the operator name. PyFlink publishes a Python counter only after its first update, so a
        counter that stays at zero is missing; `absent` is what to report for it (default: raise).
        """
        vertex = self._vertex(job_id, vertex_name_prefix)
        found: list[str] = []
        for subtask in range(int(vertex["parallelism"])):
            where = f"vertex {vertex['name']!r} subtask {subtask}"
            base = f"/jobs/{job_id}/vertices/{vertex['id']}/subtasks/{subtask}/metrics"
            candidates = [m["id"] for m in self._request(base) if m["id"].endswith(metric_suffix)]
            if not candidates and absent is not None:
                found.append(absent)
                continue
            if not candidates:
                raise LookupError(f"no metric ends with {metric_suffix!r} on {where}")
            if len(candidates) > 1:
                raise LookupError(
                    f"{len(candidates)} metrics end with {metric_suffix!r} on {where}: {candidates}"
                )
            metric = candidates[0]
            reply = self._request(f"{base}?{urllib.parse.urlencode({'get': metric})}")
            if not reply:
                raise LookupError(f"empty reply for metric {metric!r} on {where}")
            found.append(str(reply[0]["value"]))
        return found

    def job_metric(self, job_id: str, name: str) -> str | None:
        """A job-level metric such as numRestarts, or None if the job does not report it."""
        reply = self._request(f"/jobs/{job_id}/metrics?{urllib.parse.urlencode({'get': name})}")
        return str(reply[0]["value"]) if reply else None

    def cancel(self, job_id: str) -> None:
        self._request(f"/jobs/{job_id}?mode=cancel", method="PATCH")
