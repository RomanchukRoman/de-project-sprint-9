CREATE TABLE IF NOT EXISTS dds.h_user (
    h_user_pk uuid NOT NULL,
    user_id varchar NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    CONSTRAINT h_user_pkey PRIMARY KEY (h_user_pk)
);
