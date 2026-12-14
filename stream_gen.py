# -*- coding: utf-8 -*-
import csv
import json
import random
import time
import subprocess

CSV_FILE = "/home/vboxuser/train.csv"
TOPIC = "safeleak-rcd-topic"
KAFKA_CONTAINER = "kafka-kraft-single"
KAFKA_BROKER = "kafka:9092"

def main():
    rows = []
    with open(CSV_FILE, mode='r', encoding='cp1251') as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(row)

    print(f"Loaded {len(rows)} rows. Starting stream...")

    producer_cmd = [
        "sudo", "docker", "exec", "-i", KAFKA_CONTAINER,
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", KAFKA_BROKER,
        "--topic", TOPIC,
        "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
    ]
    
    process = subprocess.Popen(producer_cmd, stdin=subprocess.PIPE, text=True)

    i = 1
    try:
        while True:
            row = random.choice(rows)
            
            # Inject business error every 5th and 7th message
            log_tag = "ERROR_ROW"
            if i % 5 == 0:
                row["total_power"] = "-100.0"
            elif i % 7 == 0:
                row["timestamp"] = "not-a-date"
            else:
                log_tag = "VALID_ROW"

            json_str = json.dumps(row, ensure_ascii=False)

            # Inject broken JSON every 24th message
            if i % 24 == 0:
                json_str = json_str[:-1]
                log_tag = "BROKEN_JSON"

            print(f"[#{i}] [{log_tag}] {json_str[:80]}...")
            
            process.stdin.write(json_str + "\n")
            process.stdin.flush()

            i += 1
            time.sleep(0.5)

    except KeyboardInterrupt:
        print("\nStopping generator...")
    finally:
        process.stdin.close()
        process.wait()

if __name__ == "__main__":
    main()