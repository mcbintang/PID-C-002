"""Test the verification command against disposable Airflow metadata."""
import os
import subprocess
import sys
from datetime import timedelta
from tempfile import TemporaryDirectory


def main():
    with TemporaryDirectory() as folder:
        os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = f"sqlite:///{folder}/metadata.db"
        os.environ["VERIFY_DAG_TIMEOUT"] = "0"
        subprocess.run(["airflow", "db", "migrate"], stdout=subprocess.DEVNULL, check=True)
        from airflow.models import DagBag
        from airflow.utils import timezone
        from airflow.utils.session import create_session
        from airflow.utils.types import DagRunType
        dag = DagBag(include_examples=False).get_dag("pid2b_etl")
        end = timezone.utcnow().replace(minute=0, second=0, microsecond=0)
        start = end - timedelta(hours=1)
        def check(expected):
            code = subprocess.run([sys.executable, "-m", "scripts.verify_e2e", "scheduled"]).returncode
            assert (code == 0) == expected, f"scheduled gate returned {code}, expected pass={expected}"
        def create(kind, date):
            with create_session() as session:
                run = dag.create_dagrun(run_type=kind, execution_date=date, state="success",
                                        data_interval=(date, date + timedelta(hours=1)), session=session)
                for task in run.get_task_instances(session=session):
                    task.state = "success"
                return run.run_id
        create(DagRunType.MANUAL, start + timedelta(seconds=1))
        create(DagRunType.SCHEDULED, start - timedelta(hours=1))
        check(False)
        run_id = create(DagRunType.SCHEDULED, start)
        from airflow.models import TaskInstance
        for state, expected in [("failed", False), ("success", True)]:
            with create_session() as session:
                session.query(TaskInstance).filter_by(dag_id=dag.dag_id, run_id=run_id, task_id="batch_etl").update({"state": state})
            check(expected)
        print("PASS scheduled run gate rejects manual, stale and failed-task runs")


if __name__ == "__main__":
    main()

