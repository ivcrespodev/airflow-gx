import logging

import pendulum
import numpy as np
import pandas as pd
# DAG and task decorators for interfacing with the TaskFlow API
from airflow.decorators import (
    dag,
    task,
)
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from great_expectations_provider.operators.validate_dataframe import (
    GXValidateDataFrameOperator,
)
import great_expectations.expectations as gxe
from great_expectations import ExpectationSuite
from scipy.stats import linregress

logger = logging.getLogger(__name__)


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    default_args={
        "retries": 2,
    },
    tags=["dynamic_dag__model_train"],
)
def {{ dag_name }}():
    """### Trip Duration Model Pipeline
    Validates data quality, trains a linear regression model,
    and conditionally deploys based on RMSE performance.
    """
    datasets_base = Variable.get(
        "datasets_base", "work_zone/data_science_project/datasets"
    )
    vendor_name = "{{ vendor_name }}"
    start_task = EmptyOperator(task_id="start")

    data_quality_task = GXValidateDataFrameOperator(
        task_id="data_quality",
        configure_dataframe=lambda: pd.read_parquet(
            f"s3://{Variable.get('bucket_name')}/{datasets_base}/"
            f"{vendor_name}/train.parquet"
        ),
        configure_expectations=lambda context: context.suites.add_or_update(
            ExpectationSuite(
                name="trip-data-expectation-suite",
                expectations=[
                    gxe.ExpectColumnValuesToBeBetween(
                        column="passenger_count",
                        min_value=1,
                        max_value=6,
                    )
                ],
            )
        ),
        # ephemeral context avoids creating a persistent one in the Airflow instance
        context_type="ephemeral",
        # SUMMARY format provides a summary of validation results
        result_format="SUMMARY",
    )

    @task
    def train_and_evaluate(bucket_name: str, vendor_name: str):
        """Trains and evaluates a regression model for a vendor."""

        datasets_base = Variable.get(
            "datasets_base", "work_zone/data_science_project/datasets"
        )
        datasets_path = f"s3://{bucket_name}/{datasets_base}"

        train = pd.read_parquet(f"{datasets_path}/{vendor_name}/train.parquet")
        test = pd.read_parquet(f"{datasets_path}/{vendor_name}/test.parquet")

        # create inputs and outputs for train and test
        X_train = train[["distance"]].to_numpy()[:, 0]
        X_test = test[["distance"]].to_numpy()[:, 0]

        y_train = train[["trip_duration"]].to_numpy()[:, 0]
        y_test = test[["trip_duration"]].to_numpy()[:, 0]

        # train the model
        model = linregress(X_train, y_train)

        # evaluate the model
        y_pred_test = model.slope * X_test + model.intercept
        performance = np.sqrt(np.average((y_pred_test - y_test) ** 2))
        logger.info("--- performance RMSE ---")
        logger.info(f"test: {performance:.2f}")

        return performance

    def _is_deployable(ti):
        """Determines whether the model meets the deployment threshold."""

        performance = ti.xcom_pull(task_ids="train_and_evaluate")

        if performance < 500:
            logger.info(f"is deployable: {performance}")
            return "deploy"
        else:
            logger.info("is not deployable")
            return "notify"

    is_deployable_task = BranchPythonOperator(
        task_id="is_deployable",
        python_callable=_is_deployable,
        do_xcom_push=False,
    )

    @task
    def deploy():
        logger.info("Deploying...")

    @task
    def notify(message):
        logger.info(f"{message}. Notify to mail: admin@{{ vendor_name }}.com")

    end_task = EmptyOperator(task_id="end", trigger_rule="all_done")

    # Define task execution order
    (
        start_task
        >> data_quality_task
        >> train_and_evaluate(
            bucket_name=Variable.get("bucket_name"),
            vendor_name="{{ vendor_name }}",
        )
        >> is_deployable_task
        >> [deploy(), notify("Not deployed")]
        >> end_task
    )


dag_{{ dag_name }} = {{ dag_name }}()
