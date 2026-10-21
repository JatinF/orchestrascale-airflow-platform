import os
from pathlib import Path

HOME = Path(__file__).resolve().parents[1] / ".airflow-home"
HOME.mkdir(exist_ok=True)
os.environ["AIRFLOW_HOME"] = str(HOME)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
os.environ["AIRFLOW__LOGGING__LOGGING_LEVEL"] = "ERROR"
