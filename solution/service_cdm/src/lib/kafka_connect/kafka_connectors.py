import json
from typing import Dict, Optional, Union

from confluent_kafka import Consumer, Message, Producer, TopicPartition


def error_callback(err):
    print('Something went wrong: {}'.format(err))


class KafkaProducer:
    def __init__(self, host: str, port: int, user: str, password: str, topic: str, cert_path: str) -> None:
        params = {
            'bootstrap.servers': f'{host}:{port}',
            'security.protocol': 'SASL_SSL',
            'ssl.ca.location': cert_path,
            'sasl.mechanism': 'PLAIN',
            'sasl.username': user,
            'sasl.password': password,
            'error_cb': error_callback,
        }

        self.topic = topic
        self.p = Producer(params)

    def produce(self, payload: Dict) -> None:
        self.p.produce(self.topic, json.dumps(payload, default=str))
        self.p.flush(10)


class KafkaConsumer:
    def __init__(self,
                 host: str,
                 port: int,
                 user: str,
                 password: str,
                 topic: str,
                 group: str,
                 cert_path: str
                 ) -> None:
        params = {
            'bootstrap.servers': f'{host}:{port}',
            'security.protocol': 'SASL_SSL',
            'ssl.ca.location': cert_path,
            'sasl.mechanism': 'PLAIN',
            'sasl.username': user,
            'sasl.password': password,
            'group.id': group,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,
            'error_cb': error_callback,
            'client.id': 'someclientkey'
        }

        self.topic = topic
        self.c = Consumer(params)
        self.c.subscribe([topic])
        self._last_msg: Optional[Message] = None

    def consume(self, timeout: float = 3.0) -> Optional[Union[Dict, str]]:
        msg = self.c.poll(timeout=timeout)
        if not msg:
            return None
        if msg.error():
            raise Exception(msg.error())

        self._last_msg = msg
        raw = msg.value().decode('utf-8')
        try:
            val = json.loads(raw)
        except json.JSONDecodeError:
            return raw
        return val

    def commit(self) -> None:
        if self._last_msg is None:
            return
        self.c.commit(message=self._last_msg, asynchronous=False)
        self._last_msg = None

    def retry_last(self) -> None:
        if self._last_msg is None:
            return
        self.c.seek(TopicPartition(
            self._last_msg.topic(),
            self._last_msg.partition(),
            self._last_msg.offset(),
        ))
        self._last_msg = None
