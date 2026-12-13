import sys
import unittest
from decimal import Decimal
from unittest.mock import patch

sys.path.insert(0, "/opt/airflow/dags")
from airflow.models import DagBag
from medal_tasks import branch_for_medal, generate_delay, is_fresh, is_stale, pick_medal


class MedalTaskTests(unittest.TestCase):
    def test_random_choice_and_all_branches(self):
        for medal in ("Bronze", "Silver", "Gold"):
            with patch("medal_tasks.random.choice", return_value=medal) as choice:
                self.assertEqual(pick_medal(), medal)
                choice.assert_called_once()
            self.assertEqual(pick_medal(medal), medal)
            self.assertEqual(branch_for_medal(medal), f"calc_{medal}")
        with self.assertRaises(ValueError):
            pick_medal("Copper")

    def test_delay_calls_sleep(self):
        with patch("medal_tasks.time.sleep") as sleep:
            generate_delay(35)
            sleep.assert_called_once_with(35)
        with self.assertRaises(ValueError):
            generate_delay(-1)

    def test_freshness_boundary(self):
        for value in (Decimal("0"), Decimal("29.999999"), Decimal("30")):
            self.assertTrue(is_fresh(value))
            self.assertFalse(is_stale(value))
        for value in (Decimal("-0.000001"), Decimal("30.000001"), Decimal("35")):
            self.assertFalse(is_fresh(value))
            self.assertTrue(is_stale(value))

    def test_dag_shape_and_join(self):
        bag = DagBag("/opt/airflow/dags", include_examples=False)
        self.assertEqual(bag.import_errors, {})
        dag = bag.get_dag("hw07_medal_counts_denys_kniaziev")
        self.assertEqual(len(dag.tasks), 8)
        branches = {"calc_Bronze", "calc_Silver", "calc_Gold"}
        self.assertEqual(dag.get_task("pick_medal_task").downstream_task_ids, branches)
        self.assertEqual(dag.get_task("generate_delay").upstream_task_ids, branches)
        self.assertEqual(
            dag.get_task("generate_delay").trigger_rule, "none_failed_min_one_success",
        )
        self.assertEqual(dag.get_task("check_for_correctness").retries, 0)
        self.assertEqual(dag.max_active_runs, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
