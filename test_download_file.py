import requests

base_path = '/root/airflow/dags/'
input_file =  base_path + 'web-server-access-log.txt'

def download_file():
   url = 'https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Apache%20Airflow/Build%20a%20DAG%20using%20Airflow/web-server-access-log.txt'
   response = requests.get(url)
   response.raise_for_status()
   with open(input_file, 'w') as file:
      file.write(response.text)
   print(f"File downloaded successfully: {input_file}")
   
if __name__ == '__main__':
   download_file()

'''   
def transform():
   global input_file
   print('Extract data')
   with open(input_file, 'r') as file, open(extract_data, 'w') as out_file:
      for line in file:
         fields = line.split(':')
''' 