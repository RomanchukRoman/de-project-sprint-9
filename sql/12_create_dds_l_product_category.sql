CREATE TABLE IF NOT EXISTS dds.l_product_category (
    hk_product_category_pk uuid NOT NULL,
    h_product_pk uuid NOT NULL,
    h_category_pk uuid NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    CONSTRAINT l_product_category_pkey PRIMARY KEY (hk_product_category_pk),
    CONSTRAINT l_product_category_h_product_pk_fkey FOREIGN KEY (h_product_pk) REFERENCES dds.h_product (h_product_pk),
    CONSTRAINT l_product_category_h_category_pk_fkey FOREIGN KEY (h_category_pk) REFERENCES dds.h_category (h_category_pk)
);
