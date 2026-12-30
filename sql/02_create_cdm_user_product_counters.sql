CREATE TABLE IF NOT EXISTS cdm.user_product_counters (
    id serial NOT NULL,
    user_id uuid NOT NULL,
    product_id uuid NOT NULL,
    product_name varchar NOT NULL,
    order_cnt integer NOT NULL,
    CONSTRAINT user_product_counters_pkey PRIMARY KEY (id),
    CONSTRAINT user_product_counters_user_product_key UNIQUE (user_id, product_id),
    CONSTRAINT user_product_counters_order_cnt_check CHECK (order_cnt >= 0)
);
