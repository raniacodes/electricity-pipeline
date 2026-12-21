from kafka import KafkaProducer
import sys
import time
import os

#Directory for the incoming meter files
SPOOL = "/home/hadoopuser/electricity_project/spool"
PROCESSED = SPOOL + "/processed"

try:
    #Defining Kafka producer
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: v.encode('utf-8')
    )

    print("Monitoring spool directory...")

    #Loop to check new files
    while True:

        for filename in os.listdir(SPOOL):

            if filename.endswith(".txt"):

                filepath = SPOOL + "/" + filename

                print("Processing:", filename)

                #Reading the electricity file
                with open(filepath, "r") as file:

                    for line in file:

                        #Skipping the header and any empty lines
                        if line.startswith("LOG_ID") or not line.strip():
                            continue

                        #Sending the reading to Kafka
                        producer.send(
                            sys.argv[1],
                            value=line.rstrip("\r\n")
                        )

                producer.flush()

                #Moving the processed file
                os.rename(filepath, PROCESSED + "/" + filename)

                print("Sent:", filename)

        time.sleep(2)

except KeyboardInterrupt:
    print("Producer stopped")

except Exception as e:
    print("Kafka error:", e)

producer.close()
