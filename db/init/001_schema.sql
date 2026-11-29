-- Applied automatically by the postgres image on the first start with an empty data volume.
CREATE TABLE IF NOT EXISTS surgery_queue (
    id             BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_code   VARCHAR(32)  NOT NULL,
    procedure_type VARCHAR(200) NOT NULL,
    priority       SMALLINT     NOT NULL,
    queued_on      DATE         NOT NULL,
    expected_on    DATE         NOT NULL,
    status         VARCHAR(20)  NOT NULL,
    CONSTRAINT surgery_queue_priority_chk CHECK (priority BETWEEN 1 AND 5),
    CONSTRAINT surgery_queue_dates_chk CHECK (expected_on >= queued_on),
    CONSTRAINT surgery_queue_status_chk CHECK (status IN ('waiting', 'scheduled', 'done', 'cancelled'))
);

-- Serves both the priority filter and the ORDER BY id used by pagination.
CREATE INDEX IF NOT EXISTS ix_surgery_queue_priority_id ON surgery_queue (priority, id);
