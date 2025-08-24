from datetime import datetime, timedelta
import os
import zipfile
from airflow.decorators import dag, task
from hdfs import InsecureClient
import kaggle

# ------------------- Constants -------------------
KAGGLE_DATASET = 'olistbr/brazilian-ecommerce'
DATASET_DIR = '/tmp/olist_data'
HDFS_DIR = '/user/data/olist'

# ------------------- DAG Definition -------------------
@dag(
    schedule=None,  # manual run only
    catchup=False,
    tags=["kaggle", "hdfs"],
    default_args={
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
    },
)
def kaggle_to_hdfs():

    @task()
    def download_dataset():
        """Download the Kaggle dataset as ZIP."""
        os.makedirs(DATASET_DIR, exist_ok=True)

        # ✅ Ensure Kaggle API uses mounted credentials
        os.environ['KAGGLE_CONFIG_DIR'] = '/opt/airflow/.kaggle'

        kaggle.api.authenticate()
        kaggle.api.dataset_download_files(
            KAGGLE_DATASET,
            path=DATASET_DIR,
            unzip=False
        )
        print(f"Downloaded dataset to {DATASET_DIR}")

    @task()
    def extract_zip():
        """Extract all ZIP files in the dataset directory."""
        for file in os.listdir(DATASET_DIR):
            if file.endswith(".zip"):
                zip_path = os.path.join(DATASET_DIR, file)
                with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                    zip_ref.extractall(DATASET_DIR)
                os.remove(zip_path)
                print(f"Extracted and removed {zip_path}")

    @task()
    def upload_to_hdfs():
        """Upload extracted files to HDFS."""
        client = InsecureClient('http://namenode:9870', user='root')
        client.makedirs(HDFS_DIR)
        for file in os.listdir(DATASET_DIR):
            file_path = os.path.join(DATASET_DIR, file)
            if os.path.isfile(file_path):
                with open(file_path, 'rb') as f:
                    client.write(f'{HDFS_DIR}/{file}', f, overwrite=True)
                print(f"Uploaded {file} to HDFS at {HDFS_DIR}/{file}")

    @task()
    def validate_hdfs_file():
        """Validate the file exists in HDFS."""
        client = InsecureClient('http://namenode:9870', user='root')
        try:
            client.status(f'{HDFS_DIR}/olist_order_items_dataset.csv')
            print("✅ File exists in HDFS.")
        except Exception as e:
            print(f"❌ File validation failed: {e}")

    # ------------------- Pipeline -------------------
    download_dataset() >> extract_zip() >> upload_to_hdfs() >> validate_hdfs_file()


# Instantiate DAG
dag = kaggle_to_hdfs()
