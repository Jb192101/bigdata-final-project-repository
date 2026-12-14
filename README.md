# bigdata-final-project-repository

Датасет: https://huggingface.co/datasets/haayan/safeleak-rcd

Прежде, чем поднимать контейнеры, стоит поменять адреса в docker-compose для Clickhouse, где это необходимо (по типу 192.168.*).

Данные для входа в Apache Airflow:

login: airflow

password: airflow

Команды на поднятие стенда:
```
sudo su
docker compose -f docker-compose-clickhouse-airflow-kafka.yaml up -d
```

Все DDL скрипты по поднятию стенда Clickhouse лежат в init.sql. Все DAG-и уже есть в airflow/dags.

Команда на создание топика:
```
docker exec -it kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic safeleak-rcd-topic \
  --partitions 3 \
  --replication-factor 1
```

Прежде чем запустить stream_gen.py, надо убедиться что файл train.csv со всеми данными по датасету лежит в нужном месте. По умолчанию путь до него это /home/vboxuser/train.csv. Т.к. имя пользователя может отличаться, стоит его подкорректировать (эта информация лежит в константе CSV_FILE).

Также предварительно в Apache Airflow надо создать соединения click_test и kafka_default:

Тут в поле password (для click_test) тоже надо вписать admin.

![click_test](images/00_configs_for_click_test.png)

![kafka_default](images/01_configs_for_kafka_default.png)

```
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "clickhouse_safeleak_group_dag",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest",
  "enable.auto.commit": "false"
}
```

Запуск потокового генератора:
```
python3 stream_gen.py
```