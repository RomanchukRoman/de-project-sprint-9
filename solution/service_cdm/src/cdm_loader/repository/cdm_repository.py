from typing import Sequence, Tuple

from lib.pg import PgConnect


class CdmRepository:
    def __init__(self, db: PgConnect) -> None:
        self._db = db

    def init_schema(self) -> None:
        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS cdm.processed_orders (
                        h_order_pk uuid PRIMARY KEY
                    );
                    """
                )

    def apply_order(
        self,
        h_order_pk: str,
        user_id: str,
        products: Sequence[Tuple[str, str, int]],
        categories: Sequence[Tuple[str, str]],
    ) -> bool:
        with self._db.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT 1
                    FROM cdm.processed_orders
                    WHERE h_order_pk = %(h_order_pk)s;
                    """,
                    {'h_order_pk': h_order_pk},
                )
                if cur.fetchone() is not None:
                    return False

                for product_id, product_name, order_cnt in products:
                    cur.execute(
                        """
                        INSERT INTO cdm.user_product_counters (user_id, product_id, product_name, order_cnt)
                        VALUES (%(user_id)s, %(product_id)s, %(product_name)s, %(order_cnt)s)
                        ON CONFLICT (user_id, product_id) DO UPDATE
                        SET order_cnt = cdm.user_product_counters.order_cnt + EXCLUDED.order_cnt,
                            product_name = EXCLUDED.product_name;
                        """,
                        {
                            'user_id': user_id,
                            'product_id': product_id,
                            'product_name': product_name,
                            'order_cnt': order_cnt,
                        },
                    )

                for category_id, category_name in categories:
                    cur.execute(
                        """
                        INSERT INTO cdm.user_category_counters (user_id, category_id, category_name, order_cnt)
                        VALUES (%(user_id)s, %(category_id)s, %(category_name)s, 1)
                        ON CONFLICT (user_id, category_id) DO UPDATE
                        SET order_cnt = cdm.user_category_counters.order_cnt + 1,
                            category_name = EXCLUDED.category_name;
                        """,
                        {
                            'user_id': user_id,
                            'category_id': category_id,
                            'category_name': category_name,
                        },
                    )

                cur.execute(
                    """
                    INSERT INTO cdm.processed_orders (h_order_pk)
                    VALUES (%(h_order_pk)s)
                    ON CONFLICT (h_order_pk) DO NOTHING;
                    """,
                    {'h_order_pk': h_order_pk},
                )
                return True
