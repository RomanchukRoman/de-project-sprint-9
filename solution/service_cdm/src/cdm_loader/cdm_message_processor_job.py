from datetime import datetime
from logging import Logger
from typing import Any, Dict, Set

from cdm_loader.repository import CdmRepository
from lib.kafka_connect import KafkaConsumer


class CdmMessageProcessor:
    def __init__(
        self,
        consumer: KafkaConsumer,
        cdm_repository: CdmRepository,
        logger: Logger,
    ) -> None:
        self._consumer = consumer
        self._cdm_repository = cdm_repository
        self._logger = logger
        self._batch_size = 100
        self._schema_ready = False

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        if not self._schema_ready:
            try:
                self._cdm_repository.init_schema()
                self._schema_ready = True
            except Exception as err:
                self._logger.exception(f"{datetime.utcnow()}: failed to init CDM schema: {err}")
                self._logger.info(f"{datetime.utcnow()}: FINISH")
                return

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if msg is None:
                break

            try:
                self._process_message(msg)
                self._consumer.commit()
            except Exception as err:
                self._logger.exception(f"{datetime.utcnow()}: failed to process CDM message: {err}")
                self._consumer.retry_last()
                break

        self._logger.info(f"{datetime.utcnow()}: FINISH")

    def _process_message(self, msg: Any) -> None:
        if not isinstance(msg, dict):
            self._logger.info(f"{datetime.utcnow()}: skip non-json message")
            return

        h_order_pk = msg.get('h_order_pk')
        user_id = msg.get('user_id')
        if not h_order_pk or not user_id:
            self._logger.info(f"{datetime.utcnow()}: skip message without order or user key")
            return

        products_info = list(zip(
            msg['product_id'],
            msg['product_name'],
            msg['category_id'],
            msg['category_name'],
            msg['order_cnt'],
        ))

        products = []
        categories = []
        seen_categories: Set[str] = set()
        for product_id, product_name, category_id, category_name, order_cnt in products_info:
            products.append((str(product_id), str(product_name), int(order_cnt)))
            if str(category_id) not in seen_categories:
                categories.append((str(category_id), str(category_name)))
                seen_categories.add(str(category_id))

        applied = self._cdm_repository.apply_order(str(h_order_pk), str(user_id), products, categories)
        if applied:
            self._logger.info(f"{datetime.utcnow()}: order {h_order_pk} saved to CDM")
        else:
            self._logger.info(f"{datetime.utcnow()}: skip already processed order {h_order_pk}")
