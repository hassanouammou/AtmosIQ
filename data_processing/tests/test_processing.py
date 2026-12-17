import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession

from data_processing.common import read_weather
from data_processing.quality_and_processing import (
    build_quality_metrics,
    build_weather_statistics,
    classify_measurements,
)
from data_processing.temperature_forecast import prepare_forecast_rows


class ProcessingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("AtmosIQ-processing-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_quality_flags_preserve_invalid_and_duplicate_rows(self):
        rows = [
            ("ST-OK", "2026-01-01T00:00:00Z", "20.0", "50.0", "1010.0"),
            ("ST-TEMP", "2026-01-01T00:00:00Z", "65.0", "50.0", "1010.0"),
            ("ST-HUM", "2026-01-01T00:00:00Z", "20.0", "145.0", "1010.0"),
            ("ST-MISS", "2026-01-01T00:00:00Z", None, "50.0", "1010.0"),
            ("ST-TYPE", "2026-01-01T00:00:00Z", "warm", "50.0", "1010.0"),
            ("ST-TIME", "not-a-timestamp", "20.0", "50.0", "1010.0"),
            ("ST-DUP", "2026-01-01T00:00:00Z", "20.0", "50.0", "1010.0"),
            ("ST-DUP", "2026-01-01T00:00:00Z", "20.0", "50.0", "1010.0"),
            ("ST-JUMP", "2026-01-01T00:00:00Z", "10.0", "50.0", "1010.0"),
            ("ST-JUMP", "2026-01-01T00:05:00Z", "30.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:00:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:05:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:10:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:15:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:20:00Z", "5.0", "50.0", "1010.0"),
        ]
        source = self.spark.createDataFrame(
            rows,
            ["station_id", "timestamp", "temperature", "humidity", "pressure"],
        )

        checked = classify_measurements(source)
        by_station = {
            row.station_id: row
            for row in checked.select(
                "station_id", "is_valid", "anomaly_types"
            ).collect()
            if row.station_id not in ("ST-DUP", "ST-JUMP", "ST-STUCK")
        }
        self.assertTrue(by_station["ST-OK"].is_valid)
        self.assertIn("temperature_out_of_range", by_station["ST-TEMP"].anomaly_types)
        self.assertIn("humidity_out_of_range", by_station["ST-HUM"].anomaly_types)
        self.assertIn("missing_temperature", by_station["ST-MISS"].anomaly_types)
        self.assertIn("invalid_temperature_type", by_station["ST-TYPE"].anomaly_types)
        self.assertIn("invalid_timestamp", by_station["ST-TIME"].anomaly_types)
        jump_rows = (
            checked.filter("station_id = 'ST-JUMP'")
            .orderBy("measurement_ts")
            .collect()
        )
        self.assertIn("temperature_jump", jump_rows[1].anomaly_types)
        stuck_rows = (
            checked.filter("station_id = 'ST-STUCK'")
            .orderBy("measurement_ts")
            .collect()
        )
        self.assertNotIn("temperature_stuck", stuck_rows[3].anomaly_types)
        self.assertIn("temperature_stuck", stuck_rows[4].anomaly_types)
        duplicate_rows = checked.filter("station_id = 'ST-DUP'").collect()
        self.assertEqual(len(duplicate_rows), 2)
        self.assertTrue(
            all(
                "duplicate_station_timestamp" in row.anomaly_types
                for row in duplicate_rows
            )
        )
        self.assertEqual(checked.count(), len(rows))

    def test_quality_metrics_and_hourly_statistics(self):
        source = self.spark.createDataFrame(
            [
                ("ST-1", "2026-01-01T10:00:00Z", "10.0", "40.0", None),
                ("ST-1", "2026-01-01T10:20:00Z", "14.0", "60.0", None),
                ("ST-1", "2026-01-01T11:00:00Z", "12.0", "50.0", None),
                ("ST-1", "2026-01-01T11:10:00Z", "70.0", "50.0", None),
            ],
            ["station_id", "timestamp", "temperature", "humidity", "pressure"],
        )
        checked = classify_measurements(source)

        quality = build_quality_metrics(checked).first()
        hourly, station = build_weather_statistics(checked)
        first_hour = hourly.filter("hour = TIMESTAMP '2026-01-01 10:00:00'").first()
        station_row = station.first()

        self.assertEqual(quality.total_measurements, 4)
        self.assertEqual(quality.invalid_measurements, 1)
        self.assertEqual(first_hour.avg_temperature, 12.0)
        self.assertEqual(first_hour.min_temperature, 10.0)
        self.assertEqual(first_hour.max_temperature, 14.0)
        self.assertEqual(station_row.valid_measurements, 3)

    def test_bronze_reader_loads_storage_json_batch_arrays(self):
        records = [
            {
                "station_id": "ST-1",
                "timestamp": "2004-02-28T00:58:46Z",
                "temperature": "20.0",
                "humidity": "50.0",
            },
            {
                "station_id": "ST-2",
                "timestamp": "2004-02-28T01:00:00Z",
                "temperature": "21.0",
                "humidity": "55.0",
            },
        ]
        with tempfile.TemporaryDirectory() as directory:
            batch_file = Path(directory) / "part-00000.json"
            batch_file.write_text(json.dumps(records), encoding="utf-8")

            bronze = read_weather(self.spark, "bronze", directory)

            rows = bronze.orderBy("station_id").collect()

        self.assertEqual(len(rows), 2)
        self.assertEqual([row.station_id for row in rows], ["ST-1", "ST-2"])

    def test_forecast_label_is_the_next_observation_for_each_station(self):
        source = self.spark.createDataFrame(
            [
                ("ST-1", "2026-01-01T10:00:00Z", "10.0", "40.0", None),
                ("ST-1", "2026-01-01T10:10:00Z", "12.0", "42.0", None),
                ("ST-1", "2026-01-01T10:20:00Z", "14.0", "44.0", None),
            ],
            ["station_id", "timestamp", "temperature", "humidity", "pressure"],
        )

        next_observation = prepare_forecast_rows(source).orderBy("measurement_ts").first()
        two_observations_ahead = (
            prepare_forecast_rows(source, horizon_steps=2)
            .orderBy("measurement_ts")
            .first()
        )

        self.assertEqual(next_observation.label, 12.0)
        self.assertEqual(
            next_observation.target_time,
            datetime(2026, 1, 1, 10, 10),
        )
        self.assertEqual(two_observations_ahead.label, 14.0)


if __name__ == "__main__":
    unittest.main()
