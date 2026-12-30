CREATE TABLE IF NOT EXISTS stg.order_events (
    id serial NOT NULL,
    object_id integer NOT NULL,
    object_type varchar NOT NULL,
    sent_dttm timestamp NOT NULL,
    payload json NOT NULL,
    CONSTRAINT order_events_pkey PRIMARY KEY (id),
    CONSTRAINT order_events_object_id_key UNIQUE (object_id)
);
