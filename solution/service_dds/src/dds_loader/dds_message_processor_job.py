import uuid
from datetime import datetime
from logging import Logger
from typing import Any, Dict, List

from dds_loader.repository import DdsRepository
from lib.kafka_connect import KafkaConsumer, KafkaProducer

LOAD_SRC = 'orders-system-kafka'


def _uuid5(value: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, value))


class DdsMessageProcessor:
    def __init__(
        self,
        consumer: KafkaConsumer,
        producer: KafkaProducer,
        dds_repository: DdsRepository,
        logger: Logger,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._dds_repository = dds_repository
        self._logger = logger
        self._batch_size = 30

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if msg is None:
                break

            try:
                self._process_message(msg)
                self._consumer.commit()
            except Exception as err:
                self._logger.exception(f"{datetime.utcnow()}: failed to process DDS message: {err}")
                self._consumer.retry_last()
                break

        self._logger.info(f"{datetime.utcnow()}: FINISH")

    def _process_message(self, msg: Any) -> None:
        if not isinstance(msg, dict):
            self._logger.info(f"{datetime.utcnow()}: skip non-json message")
            return

        payload = msg.get('payload')
        if not isinstance(payload, dict):
            self._logger.info(f"{datetime.utcnow()}: skip message without payload")
            return

        if payload.get('status') != 'CLOSED':
            self._logger.info(f"{datetime.utcnow()}: skip order with status {payload.get('status')}")
            return

        load_dt = datetime.utcnow()
        order_id = int(payload['id'])
        order_dt = payload['date']
        user = payload['user']
        restaurant = payload['restaurant']
        products = payload['products']

        user_id = str(user['id'])
        username = str(user['name'])
        userlogin = str(user['login'])
        restaurant_id = str(restaurant['id'])
        restaurant_name = str(restaurant['name'])
        order_cost = payload['cost']
        order_payment = payload['payment']
        order_status = str(payload['status'])

        h_user_pk = _uuid5(user_id)
        h_restaurant_pk = _uuid5(restaurant_id)
        h_order_pk = _uuid5(str(order_id))

        product_ids: List[str] = []
        product_names: List[str] = []
        category_ids: List[str] = []
        category_names: List[str] = []
        order_cnts: List[int] = []
        product_rows = []

        for product in products:
            product_id = str(product['id'])
            product_name = str(product['name'])
            category_name = str(product['category'])
            quantity = int(product['quantity'])

            h_product_pk = _uuid5(product_id)
            h_category_pk = _uuid5(category_name)
            product_rows.append({
                'h_product': {
                    'h_product_pk': h_product_pk,
                    'product_id': product_id,
                    'load_dt': load_dt,
                    'load_src': LOAD_SRC,
                },
                'h_category': {
                    'h_category_pk': h_category_pk,
                    'category_name': category_name,
                    'load_dt': load_dt,
                    'load_src': LOAD_SRC,
                },
                'l_order_product': {
                    'hk_order_product_pk': _uuid5(h_order_pk + h_product_pk),
                    'h_order_pk': h_order_pk,
                    'h_product_pk': h_product_pk,
                    'load_dt': load_dt,
                    'load_src': LOAD_SRC,
                },
                'l_product_restaurant': {
                    'hk_product_restaurant_pk': _uuid5(h_product_pk + h_restaurant_pk),
                    'h_product_pk': h_product_pk,
                    'h_restaurant_pk': h_restaurant_pk,
                    'load_dt': load_dt,
                    'load_src': LOAD_SRC,
                },
                'l_product_category': {
                    'hk_product_category_pk': _uuid5(h_product_pk + h_category_pk),
                    'h_product_pk': h_product_pk,
                    'h_category_pk': h_category_pk,
                    'load_dt': load_dt,
                    'load_src': LOAD_SRC,
                },
                's_product_names': {
                    'h_product_pk': h_product_pk,
                    'name': product_name,
                    'load_dt': load_dt,
                    'load_src': LOAD_SRC,
                    'hk_product_names_hashdiff': _uuid5(h_product_pk + product_name),
                },
            })

            product_ids.append(h_product_pk)
            product_names.append(product_name)
            category_ids.append(h_category_pk)
            category_names.append(category_name)
            order_cnts.append(quantity)

        self._dds_repository.write_order({
            'h_user': {
                'h_user_pk': h_user_pk,
                'user_id': user_id,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
            },
            'h_restaurant': {
                'h_restaurant_pk': h_restaurant_pk,
                'restaurant_id': restaurant_id,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
            },
            'h_order': {
                'h_order_pk': h_order_pk,
                'order_id': order_id,
                'order_dt': order_dt,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
            },
            'l_order_user': {
                'hk_order_user_pk': _uuid5(h_order_pk + h_user_pk),
                'h_order_pk': h_order_pk,
                'h_user_pk': h_user_pk,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
            },
            's_user_names': {
                'h_user_pk': h_user_pk,
                'username': username,
                'userlogin': userlogin,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
                'hk_user_names_hashdiff': _uuid5(h_user_pk + username + userlogin),
            },
            's_restaurant_names': {
                'h_restaurant_pk': h_restaurant_pk,
                'name': restaurant_name,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
                'hk_restaurant_names_hashdiff': _uuid5(h_restaurant_pk + restaurant_name),
            },
            's_order_cost': {
                'h_order_pk': h_order_pk,
                'cost': order_cost,
                'payment': order_payment,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
                'hk_order_cost_hashdiff': _uuid5(h_order_pk + str(order_cost) + str(order_payment)),
            },
            's_order_status': {
                'h_order_pk': h_order_pk,
                'status': order_status,
                'load_dt': load_dt,
                'load_src': LOAD_SRC,
                'hk_order_status_hashdiff': _uuid5(h_order_pk + order_status),
            },
            'products': product_rows,
        })

        dst_msg: Dict[str, Any] = {
            'h_order_pk': h_order_pk,
            'user_id': h_user_pk,
            'product_id': product_ids,
            'product_name': product_names,
            'category_id': category_ids,
            'category_name': category_names,
            'order_cnt': order_cnts,
        }
        self._producer.produce(dst_msg)
        self._logger.info(f"{datetime.utcnow()}: order {order_id} saved to DDS")
