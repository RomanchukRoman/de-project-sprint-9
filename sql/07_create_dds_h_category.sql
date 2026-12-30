CREATE TABLE IF NOT EXISTS dds.h_category (
    h_category_pk uuid NOT NULL,
    category_name varchar NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    CONSTRAINT h_category_pkey PRIMARY KEY (h_category_pk)
);
