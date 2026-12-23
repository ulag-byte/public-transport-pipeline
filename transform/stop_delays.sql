-- One row per (trip, service date, stop): the last prediction seen for the stop,
-- its scheduled time, and the delay. Used by transform/compute_delays.py.
-- Parameters: $city, $timezone, $start, $end (service dates), $max_lead_seconds,
-- $max_delay_seconds.
-- Times are naive UTC TIMESTAMPs. See decisions.md, 2026-12-12.

WITH predictions AS (
    SELECT
        city, trip_id, route_id, direction_id, start_time,
        CAST(strptime(start_date, '%Y%m%d') AS DATE) AS service_date,
        trip_schedule_relationship, stop_sequence, stop_id, stop_schedule_relationship,
        coalesce(arrival_time, departure_time) AS predicted_time,
        departure_time,
        fetched_at
    FROM trip_update_stop_times
    WHERE city = $city
      AND CAST(strptime(start_date, '%Y%m%d') AS DATE) BETWEEN $start AND $end
),

-- A stop leaves the feed once the vehicle has passed it, so its last prediction
-- is our "actual" time.
last_seen AS (
    SELECT
        city, service_date, trip_id, start_time, stop_sequence,
        arg_max(stop_id, fetched_at) AS stop_id,
        arg_max(route_id, fetched_at) AS route_id,
        arg_max(direction_id, fetched_at) AS direction_id,
        arg_max(trip_schedule_relationship, fetched_at) AS trip_status,
        arg_max(stop_schedule_relationship, fetched_at) AS stop_status,
        arg_max(predicted_time, fetched_at) AS actual_time,
        -- _null: no departure in the last prediction stays NULL (e.g. a trip's last stop).
        arg_max_null(departure_time, fetched_at) AS actual_departure_time,
        max(fetched_at) AS last_seen_at,
        count(*) AS predictions
    FROM predictions
    GROUP BY city, service_date, trip_id, start_time, stop_sequence
),

-- Timetable version per service date: our own hourly copy if one covers the
-- date, else the agency's archive copy; the newest wins.
versions AS (
    SELECT d.service_date, v.feed_version
    FROM (SELECT DISTINCT service_date FROM last_seen) d
    JOIN gtfs_version_validity v
      ON v.city = $city
     AND v.valid_from <= d.service_date
     AND (v.valid_to IS NULL OR d.service_date <= v.valid_to)
    QUALIFY row_number() OVER (
        PARTITION BY d.service_date
        ORDER BY v.kind = 'capture' DESC, v.valid_from DESC, v.source_key DESC) = 1
),

joined AS (
    SELECT
        l.*,
        v.feed_version,
        t.trip_id IS NOT NULL AS trip_in_timetable,
        st.stop_id AS scheduled_stop_id,
        coalesce(st.arrival_seconds, st.departure_seconds) AS scheduled_seconds,
        st.departure_seconds AS scheduled_departure_seconds,
        st.pickup_type,
        -- GTFS times count from noon minus 12 h, local time (= midnight,
        -- except on daylight-saving days).
        timezone('UTC', timezone($timezone, l.service_date + INTERVAL 12 HOUR)) - INTERVAL 12 HOUR
            AS service_day_start
    FROM last_seen l
    LEFT JOIN versions v USING (service_date)
    LEFT JOIN gtfs_trips t
      ON t.city = l.city AND t.feed_version = v.feed_version AND t.trip_id = l.trip_id
    LEFT JOIN gtfs_stop_times st
      ON st.city = l.city AND st.feed_version = v.feed_version
     AND st.trip_id = l.trip_id AND st.stop_sequence = l.stop_sequence
),

classified AS (
    SELECT
        *,
        service_day_start + to_seconds(scheduled_seconds) AS scheduled_time,
        service_day_start + to_seconds(scheduled_departure_seconds) AS scheduled_departure_time,
        CASE
            WHEN trip_status = 'CANCELED' THEN 'cancelled'
            WHEN trip_status = 'ADDED' THEN 'added trip'
            WHEN feed_version IS NULL THEN 'no timetable for date'
            WHEN NOT trip_in_timetable THEN 'trip not in timetable'
            WHEN scheduled_seconds IS NULL THEN 'stop not in timetable'
            WHEN stop_status = 'SKIPPED' THEN 'skipped'
            WHEN actual_time IS NULL THEN 'no predicted time'
            -- Last prediction made long before the time it predicted: the stop
            -- left the feed for another reason (data ended, trip dropped).
            WHEN epoch(actual_time) - epoch(last_seen_at) > $max_lead_seconds THEN 'no observed arrival'
            -- Feed fault, not a late bus: a prediction stuck for days or a wrong service day.
            WHEN abs(epoch(actual_time) - epoch(scheduled_time)) > $max_delay_seconds THEN 'implausible time'
            ELSE 'observed'
        END AS match_status
    FROM joined
)

SELECT
    city, service_date, trip_id, start_time, route_id, direction_id,
    stop_sequence, stop_id, scheduled_stop_id, feed_version,
    scheduled_time, actual_time, scheduled_departure_time, actual_departure_time,
    last_seen_at, predictions,
    CASE WHEN match_status = 'observed'
         THEN CAST(epoch(actual_time) - epoch(scheduled_time) AS INTEGER) END AS delay_seconds,
    CASE WHEN match_status = 'observed'
         THEN CAST(epoch(actual_departure_time) - epoch(scheduled_departure_time) AS INTEGER)
    END AS departure_delay_seconds,
    pickup_type,  -- GTFS: '1' = no boarding at this stop
    match_status
FROM classified
