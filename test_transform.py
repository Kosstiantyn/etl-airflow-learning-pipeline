base_path = '/root/airflow/dags/'
input_file =  base_path + 'web-server-access-log.txt'
extract_data = base_path + 'extracted_data.txt'
transform_data = base_path + 'transformed_data.txt'

def transform():
   global extract_data, transform_data
   print('Transform data')
   with open(extract_data, 'r') as in_file, open(transform_data, 'w') as out_file:
      for line in in_file:
         process_line = line.upper()
         out_file.write(process_line)

if __name__ == '__main__':
   transform()