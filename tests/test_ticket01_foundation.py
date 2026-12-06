import os
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Ticket01FoundationTests(unittest.TestCase):
    def test_gitignore_excludes_secrets_venvs_volumes_and_scratch(self):
        gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
        lines = {line.strip() for line in gitignore.splitlines() if line.strip() and not line.startswith("#")}
        for expected in (".env", ".venv/", "venv/", ".scratch/", "__pycache__/"):
            self.assertIn(expected, lines, f"Missing {expected} in .gitignore")

    def test_env_example_has_template_keys_without_old_hardcoded_password(self):
        env_text = (ROOT / ".env.example").read_text(encoding="utf-8")
        keys = {
            line.split("=", 1)[0].strip()
            for line in env_text.splitlines()
            if "=" in line and not line.strip().startswith("#")
        }
        required = {
            "SIM_SEED",
            "SIM_PROFILE",
            "CAVITATION_THRESHOLD_BAR",
            "DIRTY_MISSING_PCT",
            "DIRTY_OUT_OF_RANGE_PCT",
            "DIRTY_FORMAT_PCT",
            "MYSQL_ROOT_PASSWORD",
            "MYSQL_DATABASE",
            "MYSQL_USER",
            "MYSQL_PASSWORD",
            "AIRFLOW_ADMIN_USER",
            "AIRFLOW_ADMIN_PASSWORD",
            "FLASK_PORT",
        }
        self.assertTrue(required <= keys, f"Missing keys in .env.example: {required - keys}")
        self.assertNotIn("pid2b_root", env_text)

    def test_compose_has_all_core_services_including_flask_and_no_hardcoded_password(self):
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        for svc in (
            "mqtt:",
            "kafka:",
            "mongodb:",
            "mysql:",
            "mqtt-kafka-bridge:",
            "kafka-mongo-writer:",
            "simulator:",
            "spark-streaming:",
            "airflow:",
            "dashboard:",
        ):
            self.assertIn(svc, compose, f"Service {svc} missing from docker-compose.yml")
        self.assertNotIn("pid2b_root", compose)
        self.assertIn("./src/dags:", compose)
        self.assertIn("./src/sql/init.sql:", compose)
        self.assertIn("AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION", compose)
        self.assertIn("spark_checkpoints:/opt/spark/work-dir", compose)
        sim_block = re.search(r"  simulator:\n([\s\S]*?)\n  spark-streaming:", compose)
        self.assertIsNotNone(sim_block)
        self.assertIn("mongodb:\n        condition: service_healthy", sim_block.group(1))

    def test_sql_master_data_and_star_schema_relations(self):
        sql = (ROOT / "src" / "sql" / "init.sql").read_text(encoding="utf-8")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS dim_machine[\s\S]*?location\s+VARCHAR")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS master_thresholds[\s\S]*?dry_run_consecutive_cycles")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS master_thresholds[\s\S]*?critical_current_max_a")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS master_thresholds[\s\S]*?critical_motor_temp_max_c")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS dim_time[\s\S]*?date_wib\s+DATE")
        self.assertIn("CREATE TABLE IF NOT EXISTS fact_machine_daily", sql)
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS fact_alert[\s\S]*?event_time\s+DATETIME")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS fact_alert[\s\S]*?detected_at\s+DATETIME")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS fact_alert[\s\S]*?FOREIGN KEY\s*\(time_key\)")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS fact_alert[\s\S]*?FOREIGN KEY\s*\(machine_id\)")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS fact_alert[\s\S]*?FOREIGN KEY\s*\(failure_code\)")
        self.assertRegex(sql, r"CREATE TABLE IF NOT EXISTS fact_downtime_event[\s\S]*?FOREIGN KEY\s*\(time_key\)")
        self.assertEqual(len(re.findall(r"'PUMP-0[1-5]-(?:PS|PD|FLOW|MOTOR)'", sql)), 20)

    def test_config_module_reads_env_without_hardcoded_password(self):
        from src.config import mysql_config

        old = {k: os.environ.get(k) for k in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DB")}
        try:
            os.environ["MYSQL_HOST"] = "db.local"
            os.environ["MYSQL_USER"] = "tester"
            os.environ["MYSQL_PASSWORD"] = "secret_from_env"
            os.environ["MYSQL_DB"] = "pid2b_test"
            cfg = mysql_config()
            self.assertEqual(cfg["host"], "db.local")
            self.assertEqual(cfg["user"], "tester")
            self.assertEqual(cfg["password"], "secret_from_env")
            self.assertEqual(cfg["database"], "pid2b_test")
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v


if __name__ == "__main__":
    unittest.main()
