"""Optional Airflow 3.x integration; install the project on each worker."""
import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
     catchup=False, max_active_runs=1, tags=['portfolio', 'data-quality'])
def reliable_ingestion():
    @task(retries=2, retry_delay=timedelta(minutes=1))
    def ingest():
        from airflow.exceptions import AirflowFailException
        from pipeline import DataQualityError, run_pipeline

        try:
            result = run_pipeline(Path(os.environ['PIPELINE_INPUT']), Path(os.environ['PIPELINE_DB']))
        except DataQualityError as exc:
            raise AirflowFailException(str(exc)) from exc
        logging.info('Ingestion completed: %s', result)
        return result

    ingest()


reliable_ingestion()
