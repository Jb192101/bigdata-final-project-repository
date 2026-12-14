import logging

def check_kafka_message(message):
    val = message.value()
    if val:
        logging.info(f"Taken signal from Kafka: partition={message.partition()}, offset={message.offset()}")
        return True
    return False

def process_consumed_batch(message):
    logging.info(f"[Consumed] offset={message.offset()}")