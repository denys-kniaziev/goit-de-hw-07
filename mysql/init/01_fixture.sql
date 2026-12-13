-- Local test fixture; these are not the full Olympic results.
CREATE DATABASE IF NOT EXISTS olympic_dataset;
CREATE TABLE IF NOT EXISTS olympic_dataset.athlete_event_results (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    medal VARCHAR(20) NULL
);
INSERT INTO olympic_dataset.athlete_event_results (medal) VALUES
    ('Bronze'), ('Bronze'), ('Bronze'),
    ('Silver'), ('Silver'), ('Silver'), ('Silver'),
    ('Gold'), ('Gold'), ('Gold'), ('Gold'), ('Gold'),
    ('No medal'), (NULL);
GRANT SELECT ON olympic_dataset.* TO 'airflow'@'%';
