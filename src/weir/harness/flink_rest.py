import json
import urllib.parse
import urllib.request
from typing import Any, cast


class FlinkRest:
    """A small client for the Flink REST API, built on urllib only."""

    def __init__(self, base_url: str = "http://localhost:8081") -> None:
        self._base = base_url.rstrip("/")

    def _request(self, path: str, method: str = "GET") -> Any:
        request = urllib.request.Request(f"{self._base}{path}", method=method)
        with urllib.request.urlopen(request, timeout=10) as response:
            body = response.read()
        return json.loads(body) if body else {}

    def overview(self) -> dict[str, Any]:
        return cast(dict[str, Any], self._request("/overview"))

    def jobs(self) -> list[dict[str, Any]]:
        return cast(list[dict[str, Any]], self._request("/jobs/overview")["jobs"])

    def job(self, job_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], self._request(f"/jobs/{job_id}"))

    def checkpoints(self, job_id: str) -> dict[str, Any]:
        return cast(dict[str, Any], self._request(f"/jobs/{job_id}/checkpoints"))

    def vertex_metric(self, job_id: str, vertex_name_prefix: str, metric_suffix: str) -> list[str]:
        """One value per subtask of the first vertex whose name starts with the prefix.

        The metric is picked by name suffix, because Flink prefixes subtask metrics with
        the operator name.
        """
        vertices = self.job(job_id)["vertices"]
        matches = [v for v in vertices if str(v["name"]).startswith(vertex_name_prefix)]
        if not matches:
            names = [v["name"] for v in vertices]
            raise LookupError(f"no vertex name starts with {vertex_name_prefix!r}; have {names}")
        vertex = matches[0]
        found: list[str] = []
        for subtask in range(int(vertex["parallelism"])):
            where = f"vertex {vertex['name']!r} subtask {subtask}"
            base = f"/jobs/{job_id}/vertices/{vertex['id']}/subtasks/{subtask}/metrics"
            candidates = [m["id"] for m in self._request(base) if m["id"].endswith(metric_suffix)]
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

    def cancel(self, job_id: str) -> None:
        self._request(f"/jobs/{job_id}?mode=cancel", method="PATCH")
