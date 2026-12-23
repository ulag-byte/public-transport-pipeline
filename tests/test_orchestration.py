import dagster as dg

from orchestration import definitions as d


def graph():
    return d.defs.resolve_asset_graph()


def parents(key):
    return {k.to_user_string() for k in graph().get(dg.AssetKey(key)).parent_keys}


def test_steps_depend_on_each_other_in_pipeline_order():
    assert {"decoded_feeds", "gtfs_stop_times", "gtfs_version_validity"} <= parents("stop_delays")
    assert parents("quality_results") == {"decoded_feeds", "stop_delays"}
    assert "stop_delays" in parents("stg_stop_delays")
    assert {"stop_delays", "gtfs_stops"} <= parents("weather_hourly")
    assert parents("stg_weather") == {"weather_hourly"}
    upstream = {k.to_user_string() for k in graph().upstream_key_iterator(dg.AssetKey("mart_route_passenger_impact"))}
    assert {"stop_delays", "decoded_feeds", "gtfs_routes", "cities"} <= upstream


def test_a_service_date_needs_the_decoded_days_around_it():
    mapping = d.stop_delays.get_partition_mapping(dg.AssetKey("decoded_feeds"))
    result = mapping.get_upstream_mapped_partitions_result_for_partitions(
        d.days.subset_with_partition_keys(["2026-11-02"]), d.days, d.days)
    assert sorted(result.partitions_subset.get_partition_keys()) == ["2026-11-01", "2026-11-02", "2026-11-03"]


def test_quality_check_fails_only_when_a_day_failed():
    rows = [("impossible speed", "2026-11-01", True, "fastest move 90 km/h"),
            ("impossible speed", "2026-11-02", False, "fastest move 3000 km/h"),
            ("archive coverage", "2026-11-01", True, "2880 files")]
    results = {r.check_name: r for r in d.check_results(rows)}
    assert set(results) == {d.check_name(label) for label in d.QUALITY_CHECKS}
    assert not results["impossible_speed"].passed
    assert "2026-11-02: fastest move 3000 km/h" in results["impossible_speed"].metadata["failed days"].value
    assert results["archive_coverage"].passed
    assert results["trips_not_in_timetable"].metadata["days checked"].value == 0


class FakeSNS:
    def __init__(self):
        self.sent = []

    def publish(self, **kwargs):
        self.sent.append(kwargs)


class FakeCloudFormation:
    def describe_stack_resource(self, StackName, LogicalResourceId):
        assert (StackName, LogicalResourceId) == ("transit-monitoring", "Alerts")
        return {"StackResourceDetail": {"PhysicalResourceId": "arn:aws:sns:eu-central-1:1:alerts"}}


def test_alert_goes_to_the_monitoring_topic():
    sns = FakeSNS()
    d.send_alert(sns, FakeCloudFormation(), "__ASSET_JOB", "abc123", "Steps failed: ['quality_results']")
    [message] = sns.sent
    assert message["TopicArn"] == "arn:aws:sns:eu-central-1:1:alerts"
    assert message["Subject"] == "Transit pipeline: run failed (__ASSET_JOB)"
    assert "abc123" in message["Message"] and "quality_results" in message["Message"]
    assert len(message["Subject"]) <= 100
