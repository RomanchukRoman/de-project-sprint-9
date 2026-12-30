CREATE TABLE IF NOT EXISTS dds.s_restaurant_names (
    h_restaurant_pk uuid NOT NULL,
    name varchar NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    hk_restaurant_names_hashdiff uuid NOT NULL,
    CONSTRAINT s_restaurant_names_pkey PRIMARY KEY (h_restaurant_pk, load_dt),
    CONSTRAINT s_restaurant_names_hk_restaurant_names_hashdiff_key UNIQUE (hk_restaurant_names_hashdiff),
    CONSTRAINT s_restaurant_names_h_restaurant_pk_fkey FOREIGN KEY (h_restaurant_pk) REFERENCES dds.h_restaurant (h_restaurant_pk)
);
