import json
from datetime import datetime
from logging import Logger
from typing import Any, Dict, List, Optional

from lib.kafka_connect import KafkaConsumer, KafkaProducer
from lib.redis import RedisClient
from stg_loader.repository import StgRepository


class StgMessageProcessor:
    def __init__(
        self,
        consumer: KafkaConsumer,
        producer: KafkaProducer,
        redis_client: RedisClient,
        stg_repository: StgRepository,
        logger: Logger,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._redis = redis_client
        self._stg_repository = stg_repository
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
                self._logger.exception(f"{datetime.utcnow()}: failed to process STG message: {err}")
                self._consumer.retry_last()
                break

        self._logger.info(f"{datetime.utcnow()}: FINISH")

    def _process_message(self, msg: Any) -> None:
        if not isinstance(msg, dict):
            self._logger.info(f"{datetime.utcnow()}: skip non-json message")
            return

        payload = msg.get('payload')
        if not isinstance(payload, dict) or 'object_id' not in msg:
            self._logger.info(f"{datetime.utcnow()}: skip message without order payload")
            return

        object_id = int(msg['object_id'])
        object_type = str(msg.get('object_type') or 'order')
        sent_dttm = msg.get('sent_dttm')

        self._stg_repository.order_events_upsert(
            object_id=object_id,
            object_type=object_type,
            sent_dttm=sent_dttm,
            payload=json.dumps(payload),
        )

        user_id = str(payload['user']['id'])
        restaurant_id = str(payload['restaurant']['id'])
        user = self._require_redis(user_id, 'user')
        restaurant = self._require_redis(restaurant_id, 'restaurant')

        dst_msg = {
            'object_id': object_id,
            'object_type': 'order',
            'payload': {
                'id': object_id,
                'date': payload['date'],
                'cost': payload['cost'],
                'payment': payload['payment'],
                'status': payload['final_status'],
                'restaurant': {
                    'id': restaurant_id,
                    'name': restaurant['name'],
                },
                'user': {
                    'id': user_id,
                    'name': user['name'],
                    'login': user['login'],
                },
                'products': self._enrich_products(payload.get('order_items') or [], restaurant),
            },
        }
        self._producer.produce(dst_msg)
        self._logger.info(f"{datetime.utcnow()}: order {object_id} saved to STG")

    def _require_redis(self, key: str, kind: str) -> Dict[str, Any]:
        value = self._redis.get(key)
        if not value:
            raise RuntimeError(f'{kind} {key} not found in Redis')
        return value

    def _enrich_products(self, order_items: List[Dict[str, Any]], restaurant: Dict[str, Any]) -> List[Dict[str, Any]]:
        menu = restaurant.get('menu') or []
        products = []
        for item in order_items:
            item_id = str(item['id'])
            menu_item = self._find_menu_item(menu, item_id)
            if menu_item is None:
                raise RuntimeError(f'product {item_id} not found in restaurant menu')
            products.append({
                'id': item_id,
                'name': menu_item.get('name') or item.get('name'),
                'price': item.get('price'),
                'quantity': item.get('quantity'),
                'category': menu_item['category'],
            })
        return products

    def _find_menu_item(self, menu: List[Dict[str, Any]], item_id: str) -> Optional[Dict[str, Any]]:
        for menu_item in menu:
            menu_id = menu_item.get('_id', menu_item.get('id'))
            if menu_id is not None and str(menu_id) == item_id:
                return menu_item
        return None
