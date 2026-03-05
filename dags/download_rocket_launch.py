import json
import pathlib
from datetime import datetime, timedelta
import requests

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


with DAG(
    dag_id='download_rocket_launch',
    start_date=datetime.now() - timedelta(days=14),
    schedule=None,
    catchup=False,
) as dag:

    download_launches = BashOperator(
        task_id='download_launches',
        bash_command="""
        mkdir -p /opt/airflow/images &&
        curl -L -o /opt/airflow/images/launches.json \
        'https://ll.thespacedevs.com/2.0.0/launch/upcoming'
        """,
    )

    def _get_pictures():
        images_dir = pathlib.Path("/opt/airflow/images")
        images_dir.mkdir(parents=True, exist_ok=True)

        with open(images_dir / "launches.json") as f:
            launches = json.load(f)

        image_urls = [
            launch["image"]
            for launch in launches["results"]
            if launch.get("image")
        ]

        for image_url in image_urls:
            try:
                response = requests.get(image_url, timeout=15)
                response.raise_for_status()

                image_filename = image_url.split("/")[-1]
                target_file = images_dir / image_filename

                with open(target_file, "wb") as img_file:
                    img_file.write(response.content)

                print(f"Downloaded image to {target_file}")

            except requests.exceptions.RequestException as e:
                print(f"Could not download {image_url}: {e}")

    get_pictures_task = PythonOperator(
        task_id="get_pictures",
        python_callable=_get_pictures,
    )

    notify = BashOperator(
        task_id='notify',
        bash_command="echo 'There are now $(ls /opt/airflow/images | wc -l) images'",
    )

    download_launches >> get_pictures_task >> notify