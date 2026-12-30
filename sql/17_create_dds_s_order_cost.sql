CREATE TABLE IF NOT EXISTS dds.s_order_cost (
    h_order_pk uuid NOT NULL,
    cost decimal(19, 5) NOT NULL,
    payment decimal(19, 5) NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    hk_order_cost_hashdiff uuid NOT NULL,
    CONSTRAINT s_order_cost_pkey PRIMARY KEY (h_order_pk, load_dt),
    CONSTRAINT s_order_cost_hk_order_cost_hashdiff_key UNIQUE (hk_order_cost_hashdiff),
    CONSTRAINT s_order_cost_cost_check CHECK (cost >= 0),
    CONSTRAINT s_order_cost_payment_check CHECK (payment >= 0),
    CONSTRAINT s_order_cost_h_order_pk_fkey FOREIGN KEY (h_order_pk) REFERENCES dds.h_order (h_order_pk)
);
