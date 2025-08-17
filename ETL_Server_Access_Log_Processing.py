from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable
import pendulum
from datetime import timedelta
import requests

base_path = '/root/airflow/dags/'
input_file =  base_path + 'web-server-access-log.txt'
extract_data = base_path + 'extracted_data.txt'
transform_data = base_path + 'transformed_data.txt'
output_data = base_path + 'capitalized.txt'

def download_file():
   url = 'https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Apache%20Airflow/Build%20a%20DAG%20using%20Airflow/web-server-access-log.txt'
   response = requests.get(url)
   response.raise_for_status()
   with open(input_file, 'w') as file:
      file.write(response.text)
   print(f"File downloaded successfully: {input_file}")

def extract():
   global input_file
   print('Extract data')
   with open(input_file, 'r') as in_file, open(extract_data, 'w') as out_file:
      for line in in_file:
         fields = line.split('#')
         if len(fields) >= 5:
            timestamp = fields[0]
            visitorid = fields[3]
            out_file.write(timestamp + '#' + visitorid + '\n')

def transform():
   global extract_data, transform_data
   print('Transform data')
   with open(extract_data, 'r') as in_file, open(transform_data, 'w') as out_file:
      for line in in_file:
         process_line = line.upper()
         out_file.write(process_line)

def load():
   global transform_data, output_data
   print('Load data')
   with open(transform_data, 'r') as in_file, open(output_data, 'w') as out_file:
      for line in in_file:
         out_file.write(line)
   print(f"Loaded data from {transform_data} to {output_data}")

def check():
   global output_data
   print('Check data')
   with open(output_data, 'r') as file:
      for line in file:
         print(line.strip())

dag = DAG(
    dag_id='ETL_Server_Access_Log_Processing'
)
dag.description = 'My second DAG'
dag.start_date = pendulum.today().subtract(days=1)
dag.schedule_interval = "0 0 * * *"
dag.catchup = False
dag.default_args = {
    'owner': 'Kostya',
    'email': ['unkor.net@gmail.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

execute_download_file=PythonOperator(
   task_id='download_file',
   python_callable=download_file,
   dag=dag
)

execute_extract=PythonOperator(
   task_id='extract',
   python_callable=extract,
   dag=dag
)

execute_transform=PythonOperator(
   task_id='transform',
   python_callable=transform,
   dag=dag
)

execute_load=PythonOperator(
   task_id='load',
   python_callable=load,
   dag=dag
)

execute_check=PythonOperator(
   task_id='check',
   python_callable=check,
   dag=dag
)

execute_download_file >> execute_extract >> execute_transform >> execute_load >> execute_check
