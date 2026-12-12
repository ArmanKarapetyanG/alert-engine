-- Closed candles of the live series (level 4 indicators) and the newest news item each symbol's rules have seen.

-- Bounded by the loop's prune: the latest candles of each series, only symbols some rule lists.
CREATE TABLE candles (
    symbol   TEXT             NOT NULL,
    interval TEXT             NOT NULL,
    time     TIMESTAMPTZ      NOT NULL,
    close    DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (symbol, interval, time)
);

CREATE TABLE news_states (
    symbol    TEXT PRIMARY KEY,
    last_id   TEXT        NOT NULL,
    last_time TIMESTAMPTZ NOT NULL
);
