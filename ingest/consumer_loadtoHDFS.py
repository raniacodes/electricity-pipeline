from kafka import KafkaConsumer
import pyarrow as pa
from pyarrow import fs
import pyarrow.parquet as pq
import time
import sys

bulk = []
num_Lines = 50
batch_num = 0

try:
    #Connecting to the kafka topic
    consumer = KafkaConsumer(
        sys.argv[1],
        bootstrap_servers='localhost:9092',
        group_id='electricity-hdfs-group-1',
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda v: v.decode('utf-8')
    )

    #Connecting to the HDFS
    hdfs = fs.HadoopFileSystem(
        host='hd-master',
        port=9820
    )

    print("waiting for kafka messages...")

    #Reading the messages from kafka
    for message in consumer:

        bulk.append({"Val": message.value})

        #Writes every 50 readings to the HDFS
        if len(bulk) >= num_Lines:

            table = pa.Table.from_pylist(bulk)

            batch_num += 1

            filename = (
                "/user/hadoopuser/electricity_project/streaming/"
                f"kafka_batch_{int(time.time())}_{batch_num}.parquet"
            )

            with hdfs.open_output_stream(filename) as f:
                pq.write_table(table, f, compression='snappy')

            print("Saved", len(bulk), "readings to HDFS")

            bulk = []

except KeyboardInterrupt:
    print("Consumer stopped")

except Exception as e:
    print("Consumer error:", e)
