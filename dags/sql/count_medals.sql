INSERT INTO medal_counts (medal_type, `count`, created_at)
SELECT %(medal)s, COUNT(*), UTC_TIMESTAMP(6)
FROM olympic_dataset.athlete_event_results
WHERE medal = %(medal)s;
