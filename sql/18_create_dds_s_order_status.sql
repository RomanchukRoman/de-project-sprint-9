CREATE TABLE IF NOT EXISTS dds.s_order_status (
    h_order_pk uuid NOT NULL,
    status varchar NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    hk_order_status_hashdiff uuid NOT NULL,
    CONSTRAINT s_order_status_pkey PRIMARY KEY (h_order_pk, load_dt),
    CONSTRAINT s_order_status_hk_order_status_hashdiff_key UNIQUE (hk_order_status_hashdiff),
    CONSTRAINT s_order_status_h_order_pk_fkey FOREIGN KEY (h_order_pk) REFERENCES dds.h_order (h_order_pk)
);
