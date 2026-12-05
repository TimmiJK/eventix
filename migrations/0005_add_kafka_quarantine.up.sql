CREATE TABLE kafka_quarantine (
    consumer_group text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    message_offset bigint NOT NULL,
    message_key bytea,
    payload bytea,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, topic, partition_id, message_offset)
);