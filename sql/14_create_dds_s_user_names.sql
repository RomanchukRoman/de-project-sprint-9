CREATE TABLE IF NOT EXISTS dds.s_user_names (
    h_user_pk uuid NOT NULL,
    username varchar NOT NULL,
    userlogin varchar NOT NULL,
    load_dt timestamp NOT NULL,
    load_src varchar NOT NULL,
    hk_user_names_hashdiff uuid NOT NULL,
    CONSTRAINT s_user_names_pkey PRIMARY KEY (h_user_pk, load_dt),
    CONSTRAINT s_user_names_hk_user_names_hashdiff_key UNIQUE (hk_user_names_hashdiff),
    CONSTRAINT s_user_names_h_user_pk_fkey FOREIGN KEY (h_user_pk) REFERENCES dds.h_user (h_user_pk)
);
