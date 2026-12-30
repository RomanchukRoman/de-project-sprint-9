CREATE TABLE IF NOT EXISTS cdm.user_category_counters (
    id serial NOT NULL,
    user_id uuid NOT NULL,
    category_id uuid NOT NULL,
    category_name varchar NOT NULL,
    order_cnt integer NOT NULL,
    CONSTRAINT user_category_counters_pkey PRIMARY KEY (id),
    CONSTRAINT user_category_counters_user_category_key UNIQUE (user_id, category_id),
    CONSTRAINT user_category_counters_order_cnt_check CHECK (order_cnt >= 0)
);
