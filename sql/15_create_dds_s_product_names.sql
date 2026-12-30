CREATE TABLE IF NOT EXISTS dds.s_product_names (
    h_product_pk uuid NOT NULL,
    name varchar NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    hk_product_names_hashdiff uuid NOT NULL,
    CONSTRAINT s_product_names_pkey PRIMARY KEY (h_product_pk, load_dt),
    CONSTRAINT s_product_names_hk_product_names_hashdiff_key UNIQUE (hk_product_names_hashdiff),
    CONSTRAINT s_product_names_h_product_pk_fkey FOREIGN KEY (h_product_pk) REFERENCES dds.h_product (h_product_pk)
);
