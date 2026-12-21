# Import DAG from the Airflow 3 Task SDK
from airflow.sdk import DAG
 
# BashOperator runs a shell command as a task
from airflow.providers.standard.operators.bash import BashOperator
 
# datetime tells Airflow from which date the DAG may run
from datetime import datetime
 
# The ML project folder inside the container (docker-compose.override.yml mounts it here)
PROJECT = "/usr/local/airflow/project"
 
# The California housing data on Kaggle (public, no login needed)
KAGGLE_URL = "https://www.kaggle.com/api/v1/datasets/download/camnugent/california-housing-prices"
 
 
# -----------------------------
# Step 1: Define the DAG (Workflow)
# -----------------------------
with DAG(
    dag_id="house_price_pipeline",    # Name shown in the Airflow UI
    start_date=datetime(2026, 1, 1),  # First date the DAG is allowed to run
    schedule=None,                    # Run only when you click Trigger
    catchup=False,                    # Do not create runs for past dates
    tags=["mlops", "module-05"],      # Labels to filter DAGs in the UI
) as dag:
 
    # -----------------------------
    # Step 2: One task per pipeline step; each runs a script from src/
    # -----------------------------
    # Download the Kaggle zip with curl (as in Part 1) and unzip it into data/
    download_data = BashOperator(
        task_id="download_data",
        bash_command=(
            "curl -sL -o data/housing.zip " + KAGGLE_URL
            + " && python -m zipfile -e data/housing.zip data/"
            + " && rm data/housing.zip"
        ),
        cwd=PROJECT,
    )
 
    # Explore the raw data and write reports/eda_report.html
    eda_report = BashOperator(
        task_id="eda_report",
        bash_command="python src/eda.py",
        cwd=PROJECT,
    )
 
    preprocess = BashOperator(
        task_id="preprocess",
        bash_command="python src/preprocess.py",
        cwd=PROJECT,
    )
 
    feature_engineering = BashOperator(
        task_id="feature_engineering",
        bash_command="python src/features.py",
        cwd=PROJECT,
    )
 
    split_data = BashOperator(
        task_id="split_data",
        bash_command="python src/split.py",
        cwd=PROJECT,
    )
 
    # Save the new data version with DVC and upload it to S3
    version_data = BashOperator(
        task_id="version_data",
        bash_command="dvc add data/housing.csv data/processed && dvc push",
        cwd=PROJECT,
    )
 
    # Train 9 models and log them to MLflow on your laptop
    train_models = BashOperator(
    task_id="train_models",
    bash_command="python src/train.py",
    cwd=PROJECT,
    env={
        "MLFLOW_TRACKING_URI": "http://host.docker.internal:5000"
    },
)
 
    # -----------------------------
    # Step 3: The order of the tasks
    # -----------------------------
    download_data >> eda_report >> preprocess >> feature_engineering >> split_data >> version_data >> train_models
