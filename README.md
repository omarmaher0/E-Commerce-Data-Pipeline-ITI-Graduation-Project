# E-Commerce-Data-Pipeline
This project provides an end-to-end Data engineering and Data Warehousing solution for Olist, a Brazilian e-commerce platform. Developed as part of our graduation project at the Information Technology Institute (ITI), it integrates modern big data tools and practices to transform raw transactional data and real-time log streams into meaningful business insights

## 📚 Contents

1. 📌 Business Case
2. 📁 Data Source
3. 🧰 Tools and Technologies Used
4. 🧱 Data Pipeline Architecture
5. 🗄️ OLTP Database Description
6. 📊 OLAP Dimensional Modeling (DWH)
7. ⚙️ ETL and Data Flow
8. 🧪 Data Validation and Quality
9. 📈 Dashboards and Reports
10. 🚀 How to Run the Project
11. ✅ Future Improvements

## 📌 (1/11) Business Case
The primary objective of this project is to provide data-driven insights that optimize Olist’s business operations and improve strategic decision-making. This includes analyzing historical batch data (from the Olist e-commerce dataset) to understand sales performance trends, customer purchasing behavior, and product category success. The project evaluates delivery and shipping performance to reduce delays and enhance logistics efficiency. Geographic sales distribution across Brazilian states is examined to inform marketing and expansion strategies, while seller performance is assessed to support platform growth and seller retention. In addition to batch analysis, the project simulates real-time streaming data using Python Faker, generating logs and user activity events (such as product views, clicks, purchases, and session logs). These are sent through Apache Kafka, processed with Spark Structured Streaming, and stored in HDFS and PostgreSQL to enable real-time monitoring, trend analysis, and alerting—creating a comprehensive view of both historical and live operational metrics.

## 📦 (2/11) Data Source
The project combines both batch and streaming data sources:

Batch Data comes from the [Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) on Kaggle, which includes structured CSV files covering orders, customers, products, sellers, payments, reviews, and geolocation data. This data is processed using Apache Spark and stored in HDFS before being modeled in PostgreSQL as a data warehouse.

Streaming Data is generated in real time using Python's Faker library and served via FastAPI. It simulates user activities and purchase logs, which are sent to Kafka topics. Spark Structured Streaming processes these logs to enrich insights and enable real-time analysis.

## 🧰 (3/11) Tools and Technologies Used:
- Apache Kafka – For real-time ingestion of streaming data such as user activity and logs
- Python – To generate synthetic user activity and system logs for streaming input
- Apache Spark – For batch ETL processing and real-time stream processing using Structured Streaming
- HDFS – Distributed file storage system used to store raw and processed batch/streaming data
- Parquet – Columnar storage format used in HDFS for efficient read/write operations
- PostgreSQL – Used as the Data Warehouse (DWH) to store transformed and modeled data for reporting and analysis
 - Apache Spark – For performing ETL (Extract, Transform, Load) operations, including data cleaning, transformation, and writing processed data into the data warehouse.
- Apache Airflow – Orchestrates all pipeline tasks including batch ETL, streaming, and dbt workflows
- Power BI – Used to visualize analytical insights and generate business dashboards from the DWH
- Streamlit – Visualizes system metrics and job health (e.g., Spark, Kafka, Airflow) for observability
- Email Notifications – Sends alerts (e.g., on DAG or job failures) using SMTP configuration (e.g., Gmail)
- Docker – Containerizes all components to ensure environment consistency and portability
- Docker Compose – Manages service orchestration and networking across multiple 

## (4/11) 🧱 Data Pipeline Architecture

!['Data Pipeline Architecture.png'](./Images/Structure.jpg)


## 🚀 (10/11) How to Run the Project

#### System Requirements
 - Ensure you have at least 10 GB of free disk space
 -  Have a minimum of 8 GB of available RAM
 -  A stable internet connection is required for downloading dependencies and datasets

 10.  🚀 How to Run the Project

###  Clone the Repository
```bash
git clone https://github.com/MohammedHameds/E-Commerce-Data-Pipeline.git
cd E-Commerce-Data-Pipeline

```
### 🔑 Configure Kaggle API Credentials

Before starting, download your Kaggle API credentials and extract the username and key.

Update the dc.yaml file under the services airflow-webserver and airflow-scheduler with your values:
```
- KAGGLE_USERNAME=your_kaggle_username
- KAGGLE_KEY=your_kaggle_key


instead of this 
- KAGGLE_USERNAME=muhammedhamed
- KAGGLE_KEY=5c7fdc17516bee367c2cc3aa53572fa6

```
### Start the Environment
```bash
# Start all services
docker compose -f dc.yaml up -d

# Verify services are running
docker ps
```
### Included Services

> **Note:** When starting the environment, it may take up to **10 minutes** for all services to be ready. Please be patient.

| Service                 | Port(s)       | Description                                    | Access URL                                       |
|-------------------------|--------------|-----------------------------------------------|------------------------------------------------|
| **Kafka UI**           | 8090         | Web-based Kafka management interface         | [http://localhost:8090](http://localhost:8090) |
| **Airflow Webserver**  | 8089         | Airflow Web UI for DAG orchestration         | [http://localhost:8089](http://localhost:8089) |
| **pgAdmin**            | 8085         | PostgreSQL database administration tool      | [http://localhost:8085](http://localhost:8085) |
| **Streamlit App**      | 8501         | Interactive Streamlit dashboard               | [http://localhost:8501](http://localhost:8501) |
| **Jupyter Notebook**   | 8888         | PySpark Notebook environment                 | [http://localhost:8888](http://localhost:8888) |
| **Spark Master**       | 8080, 7077   | Spark cluster master                          | [http://localhost:8080](http://localhost:8080) |
| **Spark Worker**       | 8081         | Spark Worker node                             | [http://localhost:8081](http://localhost:8081) |
| **Hadoop NameNode**    | 9870, 9000   | HDFS NameNode Web UI                          | [http://localhost:9870](http://localhost:9870) |
| **Hadoop DataNode**    | 9864         | HDFS DataNode Web UI                          | [http://localhost:9864](http://localhost:9864) |
| **Postgres (General)** | 5432         | PostgreSQL database for metadata              |  [http://localhost:5432](http://localhost:5432)                            |


### 🔐 Set Permissions

Run the following commands in PowerShell after starting the environment:

```powershell
# Grant full access to the shared folder
icacls shared /grant "Everyone:(OI)(CI)F" /T

# Set HDFS root directory permissions
docker exec -it namenode hdfs dfs -chmod 777 /

# Access the NameNode container
docker exec -it namenode bash

# Create a user directory (example: /user/data)
hdfs dfs -mkdir -p /user/data

# List /user directory (if it exists)
hdfs dfs -ls /user

# If /user/data exists, you'll see something like:
# Found 1 items
# drwxr-xr-x   - root supergroup          0 2025-08-20 16:35 /user/data

# Change permissions recursively
hdfs dfs -chmod -R 777 /user/data

# Exit the container
exit
```

### 🌐 Access Airflow Web UI

After starting all services, open **Airflow UI** in your browser: http://localhost:8089/


Login with the following credentials:
- Username: admin
- Password: admin

![Airflow Login](Images/2.png)

### ▶️ Trigger the DAG

Once logged in to Airflow:

1. Go to the DAGs tab.
2. Find the DAG named **`kaggle_to_hdfs`**.
3. Click the Trigger DAG button to start the workflow.

This DAG will:
- Download the E-Commerce Olist dataset from Kaggle.
- Write the data into HDFS under `/user/data`.

![Trigger DAG](Images/3.png)
<br>
![Trigger DAG](Images/4.png)
<br>
![Trigger DAG](Images/11.png)


### ▶️ Run Kafka Producers

To simulate real-time data streaming, run the **`Both.ipynb`** notebook located in the `scripts` folder.

1. Open the notebook: scripts/Kafka Producers Both.ipynb
2. Execute all cells to start sending messages to Kafka topics  sessions 
```
You can select num of session to be generated from this part
if __name__ == "__main__":
    for _ in range(2):  # Simulate multiple user sessions
        simulate_session()
```
![SparkStream](Images/12.png)


#### ⚠️ If you encounter import errors, ensure the following Python libraries are installed:

```bash
pip install kafka-python faker 
```

### ✅ Verify Data in Kafka UI

1. Open **Kafka UI** at: http://localhost:8090/
2. Login (if required) and navigate to the **Topics** section.
3. You should see the following topics:
- `ecom_events`
- `ecom_transactions`

If these topics contain messages, the data has been successfully produced to Kafka.

![Kafka Topics](Images/5.png)


### ▶️ Run PySpark Streaming and Save Data to HDFS

1. Open **Jupyter Notebook** at:http://localhost:8888/
2. Navigate to the file: notebooks/Write All Data in HDFS.ipynb
3. Copy or upload this notebook to your PySpark environment.
4. Run the cell to:
- Start **Spark Streaming**.
- Read data from **Kafka topics** (`ecom_events`, `ecom_transactions`).
- Send data to **Streamlit** for real-time visualization.
- Save the raw streaming data into **HDFS** for further processing.

The data will be stored in the HDFS path:/user/data/

> **⚠️ Note:** If the streaming data stops due to session timeout or inactivity, re-run the **Kafka producer script** (`Kafka Producers Both.ipynb`) to generate new data. This ensures that Spark Streaming continues to receive data in real time.

### ✅ Streamlit Dashboard for Real-Time Data

1. Open the Streamlit dashboard in your browser: http://localhost:8085/login?next=/
2. Visualize real-time data for: Events and Transactions
3. Apply **multiple filters** to analyze the data dynamically.

![Streamlit Dashboard](Images/6.png)

### ✅ Open Postgres Admin UI

1. Open Postgres Admin UI in your browser:http://localhost:8085/
2. Login with the following credentials:
- Username: `admin@admin.com`
- Password: `admin`

![Postgres Admin UI](Images/7.png)

### ✅ Register Postgres Server in pgAdmin

1. In **pgAdmin**, click: Servers → Register → Server

2. Fill in the details:

- **General Tab:**
  - **Name:** `postgres_general`

- **Connection Tab:**
  - **Host name/address:** `postgres_general`
  - **Username:** `admin`
  - **Password:** `admin`

3. Click **Save** to register the server

### 🗄️ Create a New Database (`mydb`)
and open a new query, then take the SQL code from the `scripts` folder and run it in PostgreSQL
![Postgres SQL Code](Images/8.png)


### 🔄 Run ETL Process in PySpark
- Go back to PySpark (Jupyter Notebook)
- Open the `ETL HDFS To Postgres.ipynb` file from the `scripts` folder.
- Execute all the cells in the notebook.
- This will transform the data and write it into the Data Warehouse (PostgreSQL).
![DWH](Images/9.png)
![Postgres](Images/13.png)