CREATE CATALOG IF NOT EXISTS paygo;

CREATE SCHEMA IF NOT EXISTS paygo.landing;   -- raw files, as they arrive
CREATE SCHEMA IF NOT EXISTS paygo.bronze;    -- raw data loaded into Delta tables
CREATE SCHEMA IF NOT EXISTS paygo.silver;    -- cleaned and conformed
CREATE SCHEMA IF NOT EXISTS paygo.gold;      -- star schema: facts and dimensions

CREATE VOLUME IF NOT EXISTS paygo.landing.api_dumps;  -- where the generator writes