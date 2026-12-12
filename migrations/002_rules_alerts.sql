-- Rules, their firing state, alerts and the last tick of each symbol (docs/DESIGN.md "State and exactly once").

CREATE TABLE rules (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id    TEXT        NOT NULL,
    name       TEXT        NOT NULL,
    symbols    TEXT[]      NOT NULL,
    condition  JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX rules_user_idx ON rules (user_id, id);

-- One row per rule and symbol once the state has changed there: whether the
-- condition held at the last step and how many times it has fired.
CREATE TABLE rule_states (
    rule_id BIGINT  NOT NULL REFERENCES rules (id) ON DELETE CASCADE,
    symbol  TEXT    NOT NULL,
    active  BOOLEAN NOT NULL,
    firing  BIGINT  NOT NULL,
    PRIMARY KEY (rule_id, symbol)
);

-- (rule_id, symbol, firing) identifies a firing: a retry cannot insert it twice.
-- Alerts outlive their rule, so rule_id is not a foreign key.
CREATE TABLE alerts (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id      TEXT        NOT NULL,
    rule_id      BIGINT      NOT NULL,
    symbol       TEXT        NOT NULL,
    firing       BIGINT      NOT NULL,
    triggered_at TIMESTAMPTZ NOT NULL,
    detected_at  TIMESTAMPTZ NOT NULL,
    observed     JSONB       NOT NULL,
    UNIQUE (rule_id, symbol, firing)
);

CREATE INDEX alerts_user_detected_idx ON alerts (user_id, detected_at, id);

-- The last tick of a symbol: the previous step of its next tick.
CREATE TABLE symbol_states (
    symbol     TEXT PRIMARY KEY,
    last_time  TIMESTAMPTZ      NOT NULL,
    last_price DOUBLE PRECISION NOT NULL
);
