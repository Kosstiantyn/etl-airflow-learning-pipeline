base_path = '/root/airflow/dags/'
input_file =  base_path + 'web-server-access-log.txt'
extract_data = base_path + 'extracted_data.txt'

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
            
if __name__ == '__main__':
   extract()