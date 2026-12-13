import base64
import json
import os
import sys
import time
import unittest
import uuid
from urllib.request import Request, urlopen

sys.path.insert(0, "/opt/airflow/dags")
from airflow.providers.mysql.hooks.mysql import MySqlHook


DAG_ID = "hw07_medal_counts_denys_kniaziev"
API = os.getenv("AIRFLOW_TEST_API_URL", "http://airflow-webserver:8080") + "/api/v1"
AUTH = base64.b64encode(b"admin:local_admin").decode()


def request(path, data=None, method=None):
    req = Request(
        API + path,
        data=json.dumps(data).encode() if data is not None else None,
        method=method,
        headers={
            "Authorization": "Basic " + AUTH,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    with urlopen(req, timeout=30) as response:
        return json.load(response)


@unittest.skipUnless(
    os.getenv("RUN_AIRFLOW_INTEGRATION") == "1",
    "Set RUN_AIRFLOW_INTEGRATION=1 to run scheduled DAG scenarios.",
)
class ScheduledDagTests(unittest.TestCase):
    def test_random_all_branches_and_stale_record(self):
        hook = MySqlHook(mysql_conn_id="mysql_hw07")
        source_counts = dict(hook.get_records(
            "SELECT medal, COUNT(*) FROM olympic_dataset.athlete_event_results "
            "WHERE medal IN ('Bronze','Silver','Gold') GROUP BY medal"
        ))
        self.assertEqual(source_counts, {"Bronze": 3, "Silver": 4, "Gold": 5})
        request(f"/dags/{DAG_ID}", {"is_paused": False}, "PATCH")
        summaries = []
        prefix = uuid.uuid4().hex[:8]
        scenarios = [
            ("random", None, 5, "success"),
            ("bronze", "Bronze", 5, "success"),
            ("silver", "Silver", 5, "success"),
            ("gold", "Gold", 5, "success"),
            ("stale", "Gold", 35, "failed"),
        ]
        for name, medal, seconds, expected_state in scenarios:
            with self.subTest(scenario=name):
                run_id = f"verify_{prefix}_{name}"
                conf = {"delay_seconds": seconds}
                if medal is not None:
                    conf["medal"] = medal
                request(f"/dags/{DAG_ID}/dagRuns", {"dag_run_id": run_id, "conf": conf})
                deadline = time.monotonic() + 180
                while True:
                    run = request(f"/dags/{DAG_ID}/dagRuns/{run_id}")
                    if run["state"] in ("success", "failed"):
                        break
                    if time.monotonic() > deadline:
                        self.fail(f"DAG run timed out: {run_id}")
                    time.sleep(1)
                tasks = request(f"/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances")["task_instances"]
                states = {task["task_id"]: task["state"] for task in tasks}
                self.assertEqual(run["state"], expected_state, states)
                successful_branches = [
                    task for task, state in states.items()
                    if task.startswith("calc_") and state == "success"
                ]
                self.assertEqual(len(successful_branches), 1, states)
                selected = successful_branches[0].removeprefix("calc_")
                if medal is not None:
                    self.assertEqual(selected, medal)
                for other in ("Bronze", "Silver", "Gold"):
                    self.assertEqual(
                        states[f"calc_{other}"], "success" if other == selected else "skipped"
                    )
                self.assertEqual(states["generate_delay"], "success")
                self.assertEqual(
                    states["check_for_correctness"],
                    "success" if expected_state == "success" else "failed",
                )
                latest = hook.get_first(
                    "SELECT id,medal_type,`count`,created_at FROM medal_counts "
                    "ORDER BY created_at DESC,id DESC LIMIT 1"
                )
                self.assertEqual(latest[1:3], (selected, source_counts[selected]))
                summaries.append({
                    "scenario": name, "run_id": run_id, "medal": selected,
                    "delay_seconds": seconds, "state": run["state"], "tasks": states,
                    "record_id": latest[0], "count": latest[2],
                    "created_at": latest[3].isoformat(),
                })
                print(f"SCENARIO {name}: {selected}, delay={seconds}s, DAG={run['state']}", flush=True)
        print("SCENARIO_SUMMARY=" + json.dumps(summaries), flush=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
