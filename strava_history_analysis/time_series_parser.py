"""
Docstring for time_series_parser

In this module, we parse fit files and strava time series streams into a common time series format.
The common format will be a polars DataFrame.
"""

import json
import os
import tempfile
from datetime import datetime, timedelta

import fitparse
import polars as pl

# Listing out fields from the fit file I want to ignore for now
FIT_FILE_FIELDS_TO_IGNORE = {
    "left_right_balance (None)",
}


def parse_fit_file(fit_file_path: str) -> pl.DataFrame:
    """
    - We first iterate through the messages in the fit file
    - Filter to the ones of record type
    - Each record is a time snapshot of measured values
    - We iterate through the fields in that record, and populate the appropriate column in the dataframe
    """
    parsed_fit_file = fitparse.FitFile(fit_file_path)

    dataframe = {}
    first_row_fields = next(parsed_fit_file.get_messages("record")).fields
    for f in first_row_fields:
        f = f.as_dict()
        combined_name = f"{f['name']} ({f['units']})"
        dataframe[combined_name] = []

    for index, record in enumerate(parsed_fit_file.get_messages("record")):
        for f in record.fields:
            f = f.as_dict()
            combined_name = f"{f['name']} ({f['units']})"
            value = f["value"]

            # If this field is something we've not seen before, we populate it with None values until this point
            if combined_name not in dataframe:
                dataframe[combined_name] = [None] * index
            dataframe[combined_name].append(value)
        for v in dataframe.values():
            # Checking if some field was missing values in this record
            # If so, we populate with None, and hope polars knows how to deal with it
            if len(v) < index + 1:
                v.append(None)

    # Some of the fields are recorded at 2x the frequency, but with null values for half the recordings
    # we filter those out. It's unclear if it's the even or odd values recordings with the true values.
    true_length = len(dataframe["timestamp (None)"])
    for k, v in dataframe.items():
        if len(v) == 2 * true_length:
            v_prime = [r for (i, r) in enumerate(v) if i % 2 == 0]
            v_prime_prime = [r for (i, r) in enumerate(v) if i % 2 == 1]
            if all(r is None for r in v_prime):
                dataframe[k] = v_prime_prime
            elif all(r is None for r in v_prime_prime):
                dataframe[k] = v_prime
            else:
                raise ValueError("Both even and odd substreams had values")

    fields_to_remove = FIT_FILE_FIELDS_TO_IGNORE.intersection(dataframe.keys())
    for f in fields_to_remove:
        del dataframe[f]

    return pl.DataFrame(dataframe)


def parse_strava_series(series_file_path: str) -> pl.DataFrame:
    """
    We iterate through the fields specified in the json, with the different json keys corresponding to the different
    columns in the dataframe.
    """
    with open(series_file_path) as f:
        parsed_json_file = json.load(f)

    dataframe = {}
    for f in parsed_json_file:
        dataframe[f] = parsed_json_file[f]["data"]

    return pl.DataFrame(dataframe)


# ---- TCX and GPX ------------------------------------------------------------------------------
#
# Older uploads in the bulk export are .tcx (gzipped) or .gpx rather than .fit. Rather than add a
# third and fourth raw column vocabulary, these parsers emit the same column names parse_fit_file
# does ("timestamp (None)" as naive UTC, "power (watts)", "heart_rate (bpm)", ...), so everything
# downstream treats them as fit-style frames. Two differences from a real fit frame:
#   - positions are in degrees ("position_lat (degrees)"), not semicircles;
#   - when the file has no speed (all GPX, some TCX), "speed (m/s)" is derived from distance over
#     time, and when it has no distance (GPX), "distance (m)" is derived from the GPS track.
# A column is only emitted if the file recorded at least one value for it, so "this activity has
# no power" still shows up as a missing column, as it does for fit files.

# Half-width, in samples, of the centred window used to derive speed from distance. Raw 1 s GPS
# differences jitter by about 1 m/s at a standstill, which would straddle MOVING_SPEED_THRESHOLD.
_DERIVED_SPEED_HALF_WINDOW = 2
_EARTH_RADIUS_M = 6_371_000.0


def _local_name(tag: str) -> str:
    """XML tag without its namespace: '{http://...}Watts' -> 'Watts'."""
    return tag.rsplit("}", 1)[-1]


def _read_xml(path: str):
    """Parse an XML file, gzipped or not. Strava's TCX exports start with stray whitespace before
    the XML declaration, which ElementTree rejects, so it's stripped first."""
    import gzip
    import xml.etree.ElementTree as ET

    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rb") as f:
        return ET.fromstring(f.read().lstrip())


def _children_by_name(element) -> dict:
    return {_local_name(child.tag): child for child in element}


def _float_or_none(element) -> float | None:
    if element is None or element.text is None or not element.text.strip():
        return None
    return float(element.text)


def parse_tcx_file(tcx_file_path: str) -> pl.DataFrame:
    """Parses a (optionally gzipped) Garmin TCX file into a fit-style frame; see the section note."""
    root = _read_xml(tcx_file_path)
    rows = []
    for trackpoint in root.iter():
        if _local_name(trackpoint.tag) != "Trackpoint":
            continue
        fields = _children_by_name(trackpoint)
        position = _children_by_name(fields["Position"]) if "Position" in fields else {}
        heart_rate = (
            _children_by_name(fields["HeartRateBpm"])
            if "HeartRateBpm" in fields
            else {}
        )
        # Power, speed and run cadence live in the ActivityExtension TPX block, whose namespace
        # prefix varies between exporters (ns3:TPX vs a default-namespace TPX).
        extension = {}
        for element in fields["Extensions"].iter() if "Extensions" in fields else []:
            extension.setdefault(_local_name(element.tag), element)
        cadence = fields.get("Cadence")
        if cadence is None:
            cadence = extension.get("RunCadence")
        rows.append(
            {
                "timestamp (None)": fields["Time"].text,
                "position_lat (degrees)": _float_or_none(
                    position.get("LatitudeDegrees")
                ),
                "position_long (degrees)": _float_or_none(
                    position.get("LongitudeDegrees")
                ),
                "altitude (m)": _float_or_none(fields.get("AltitudeMeters")),
                "distance (m)": _float_or_none(fields.get("DistanceMeters")),
                "heart_rate (bpm)": _float_or_none(heart_rate.get("Value")),
                "cadence (rpm)": _float_or_none(cadence),
                "power (watts)": _float_or_none(extension.get("Watts")),
                "speed (m/s)": _float_or_none(extension.get("Speed")),
            }
        )
    return _finish_xml_frame(rows)


def parse_gpx_file(gpx_file_path: str) -> pl.DataFrame:
    """Parses a GPX track into a fit-style frame; see the section note."""
    root = _read_xml(gpx_file_path)
    rows = []
    for trackpoint in root.iter():
        if _local_name(trackpoint.tag) != "trkpt":
            continue
        fields = _children_by_name(trackpoint)
        # Garmin's TrackPointExtension: hr, cad, atemp (and sometimes power) under <extensions>
        extension = {}
        for element in fields["extensions"].iter() if "extensions" in fields else []:
            extension.setdefault(_local_name(element.tag), element)
        rows.append(
            {
                "timestamp (None)": fields["time"].text if "time" in fields else None,
                "position_lat (degrees)": float(trackpoint.get("lat")),
                "position_long (degrees)": float(trackpoint.get("lon")),
                "altitude (m)": _float_or_none(fields.get("ele")),
                "heart_rate (bpm)": _float_or_none(extension.get("hr")),
                "cadence (rpm)": _float_or_none(extension.get("cad")),
                "temperature (C)": _float_or_none(extension.get("atemp")),
                "power (watts)": _float_or_none(
                    extension.get("power", fields.get("power"))
                ),
            }
        )
    return _finish_xml_frame(rows)


def _finish_xml_frame(rows: list[dict]) -> pl.DataFrame:
    df = pl.DataFrame(rows, infer_schema_length=None)
    if df.height == 0:
        return df
    df = (
        df.with_columns(
            pl.col("timestamp (None)")
            .str.to_datetime(time_zone="UTC")
            .dt.replace_time_zone(None)
        )
        .filter(pl.col("timestamp (None)").is_not_null())
        .sort("timestamp (None)", maintain_order=True)
    )
    # Drop fields the file never recorded, so they read as absent rather than all-null.
    df = df.select(c for c in df.columns if df[c].null_count() < df.height)

    has_position = "position_lat (degrees)" in df.columns
    if "distance (m)" not in df.columns and has_position:
        df = df.with_columns(_cumulative_gps_distance().alias("distance (m)"))
    if "speed (m/s)" not in df.columns and "distance (m)" in df.columns:
        df = df.with_columns(_speed_from_distance().alias("speed (m/s)"))
    return df


def _cumulative_gps_distance() -> pl.Expr:
    """Cumulative haversine distance (m) along the track; samples without a fix add nothing."""
    lat, lng = (
        pl.col(c).forward_fill().radians()
        for c in ("position_lat (degrees)", "position_long (degrees)")
    )
    a = ((lat - lat.shift(1)) / 2).sin() ** 2 + lat.cos() * lat.shift(1).cos() * (
        (lng - lng.shift(1)) / 2
    ).sin() ** 2
    step = 2 * _EARTH_RADIUS_M * a.sqrt().arcsin()
    return step.fill_null(0.0).cum_sum()


def _speed_from_distance() -> pl.Expr:
    """Speed (m/s) as distance over time across a centred window of samples."""
    k = _DERIVED_SPEED_HALF_WINDOW
    distance = pl.col("distance (m)").forward_fill()
    seconds = pl.col("timestamp (None)").dt.epoch("ms") / 1e3

    def ahead(e):
        return e.shift(-k).fill_null(e.last())

    def behind(e):
        return e.shift(k).fill_null(e.first())

    dt = ahead(seconds) - behind(seconds)
    return pl.when(dt > 0).then((ahead(distance) - behind(distance)) / dt)


# ---- Uniform time series -----------------------------------------------------------------------
#
# The two source formats name, encode and time-stamp their fields differently. Everything below
# turns either one into a single frame with the columns in UNIFORM_SCHEMA, so analysis code never
# has to know which format an activity came from.

# Speed (m/s) at or above which a sample counts as moving. Applied to both formats: Strava's own
# `moving` flag in the API streams is ignored so that moving time means the same thing everywhere.
MOVING_SPEED_THRESHOLD = 1.5

# Uniform field name -> (fit columns in order of preference, strava API column).
# A fit file can carry both a plain and an "enhanced" version of a field; the first non-null wins.
FIELD_NAME_MAPPINGS = {
    "power": (["power (watts)"], "watts"),
    "heartrate": (["heart_rate (bpm)"], "heartrate"),
    "cadence": (["cadence (rpm)"], "cadence"),
    "speed": (["enhanced_speed (m/s)", "speed (m/s)"], "velocity_smooth"),
    "distance": (["distance (m)"], "distance"),
    "altitude": (["enhanced_altitude (m)", "altitude (m)"], "altitude"),
    "temperature": (["temperature (C)"], "temp"),
}

UNIFORM_SCHEMA = {
    "timestamp": pl.Datetime("us", "UTC"),
    "elapsed": pl.Duration("us"),
    "moving_time": pl.Duration("us"),
    "fIsMoving": pl.Boolean,
    **{field: pl.Float64 for field in FIELD_NAME_MAPPINGS},
    "lat": pl.Float64,
    "lng": pl.Float64,
}

_SEMICIRCLES_TO_DEGREES = 180 / 2**31


def is_strava_api_series(raw: pl.DataFrame) -> bool:
    """Whether a raw time series came from a Strava API stream pull (as opposed to a fit file)."""
    return "moving" in raw.columns


def source_columns(raw: pl.DataFrame, field: str) -> list[str]:
    """The raw columns that hold `field` (a key of FIELD_NAME_MAPPINGS) in this time series."""
    fit_names, strava_name = FIELD_NAME_MAPPINGS[field]
    candidates = [strava_name] if is_strava_api_series(raw) else fit_names
    return [c for c in candidates if c in raw.columns]


def _field_expr(raw: pl.DataFrame, field: str) -> pl.Expr:
    columns = source_columns(raw, field)
    if not columns:
        return pl.lit(None, dtype=pl.Float64).alias(field)
    return pl.coalesce([pl.col(c).cast(pl.Float64) for c in columns]).alias(field)


def to_uniform_time_series(
    raw: pl.DataFrame,
    start_time: datetime | None = None,
    resample_1hz: bool = True,
    moving_speed_threshold: float = MOVING_SPEED_THRESHOLD,
) -> pl.DataFrame:
    """
    Converts a raw time series (from either source format) into the columns of UNIFORM_SCHEMA.

    - `timestamp` is absolute UTC. Fit files carry it per sample; Strava API streams only carry
      seconds since the activity start, so `start_time` is needed (otherwise it is null).
    - `elapsed` is the time since the first sample; `moving_time` is the cumulative time spent in
      samples flagged `fIsMoving` (speed >= moving_speed_threshold).
    - Fields the activity didn't record are present but entirely null. Missing samples are left
      null too, never zero-filled: a zero heart rate or altitude is wrong, not missing.
    - With resample_1hz, the series has exactly one row per second of elapsed time, with recording
      gaps (auto-pause, dropouts) filled by null rows that are not moving, so row-count windows such
      as rolling_mean(n) span n seconds.
    """
    if is_strava_api_series(raw):
        offset = pl.duration(seconds=pl.col("time"))
        timestamp = (
            (pl.lit(start_time).dt.convert_time_zone("UTC") + offset)
            if start_time is not None
            else pl.lit(None, dtype=UNIFORM_SCHEMA["timestamp"])
        )
        elapsed = pl.duration(seconds=pl.col("time") - pl.col("time").first())
        if "latlng" in raw.columns:
            lat = pl.col("latlng").list.get(0, null_on_oob=True)
            lng = pl.col("latlng").list.get(1, null_on_oob=True)
        else:
            lat = lng = pl.lit(None, dtype=pl.Float64)
    else:
        # fitparse returns naive datetimes that are UTC per the fit spec
        fit_timestamp = pl.col("timestamp (None)").dt.replace_time_zone("UTC")
        timestamp = fit_timestamp
        elapsed = fit_timestamp - fit_timestamp.first()
        # Real fit files store positions in semicircles; TCX/GPX frames store degrees.
        lat, lng = (
            pl.col(f"{c} (semicircles)").cast(pl.Float64) * _SEMICIRCLES_TO_DEGREES
            if f"{c} (semicircles)" in raw.columns
            else pl.col(f"{c} (degrees)")
            if f"{c} (degrees)" in raw.columns
            else pl.lit(None, dtype=pl.Float64)
            for c in ("position_lat", "position_long")
        )

    df = raw.select(
        timestamp.cast(UNIFORM_SCHEMA["timestamp"]).alias("timestamp"),
        elapsed.cast(UNIFORM_SCHEMA["elapsed"]).alias("elapsed"),
        *(_field_expr(raw, field) for field in FIELD_NAME_MAPPINGS),
        lat.cast(pl.Float64).alias("lat"),
        lng.cast(pl.Float64).alias("lng"),
    )

    if resample_1hz and df.height > 0:
        df = _resample_1hz(df)

    is_moving = (pl.col("speed") >= moving_speed_threshold).fill_null(False)
    step = pl.col("elapsed").diff().fill_null(timedelta(0))
    df = df.with_columns(is_moving.alias("fIsMoving")).with_columns(
        pl.when(pl.col("fIsMoving"))
        .then(step)
        .otherwise(timedelta(0))
        .cum_sum()
        .alias("moving_time")
    )

    return df.select(pl.col(name).cast(dtype) for name, dtype in UNIFORM_SCHEMA.items())


def _resample_1hz(df: pl.DataFrame) -> pl.DataFrame:
    """One row per whole second of elapsed time; duplicate samples keep the first, gaps are null."""
    seconds = pl.col("elapsed").dt.total_seconds()
    df = (
        df.with_columns(seconds.alias("_second"))
        .sort("_second")
        .unique(subset="_second", keep="first", maintain_order=True)
        .drop("elapsed")
    )
    grid = pl.DataFrame(
        {"_second": pl.int_range(0, df["_second"].max() + 1, eager=True)}
    )
    df = grid.join(df, on="_second", how="left").with_columns(
        pl.duration(seconds=pl.col("_second")).cast(pl.Duration("us")).alias("elapsed")
    )
    # Gap rows have no timestamp; recover it from the clock offset of the recorded rows.
    clock_start = (pl.col("timestamp") - pl.col("elapsed")).drop_nulls().first()
    return df.with_columns((clock_start + pl.col("elapsed")).alias("timestamp")).drop(
        "_second"
    )


def _spine_row(spine: pl.DataFrame, activity_id: int) -> dict:
    rows = spine.filter(pl.col("Activity ID") == activity_id)
    if rows.height != 1:
        raise KeyError(
            f"Expected one spine row for activity {activity_id}, found {rows.height}"
        )
    return rows.row(0, named=True)


def get_time_series_activity_id(
    spine: pl.DataFrame, activity_id: int, root_path: str = "./"
) -> pl.DataFrame:
    """The raw, format-specific time series for an activity. Prefer get_activity_time_series."""
    filename = _spine_row(spine, activity_id)["Filename"]
    return get_time_series(file_path=filename, root_path=root_path)


def get_activity_time_series(
    spine: pl.DataFrame,
    activity_id: int,
    root_path: str = "./",
    resample_1hz: bool = True,
    moving_speed_threshold: float = MOVING_SPEED_THRESHOLD,
) -> pl.DataFrame:
    """
    The time series for an activity in the uniform format (see to_uniform_time_series), whichever
    source it came from. This is the entry point analysis code should use.
    """
    row = _spine_row(spine, activity_id)
    raw = get_time_series(file_path=row["Filename"], root_path=root_path)
    return to_uniform_time_series(
        raw,
        start_time=row["Activity Date"],
        resample_1hz=resample_1hz,
        moving_speed_threshold=moving_speed_threshold,
    )


def get_time_series(file_path: str, root_path: str = "./") -> pl.DataFrame:
    """
    Returns the time series data for an activity, using a parquet cache to avoid re-parsing.

    :param file_path: Relative path to the source file (e.g., "fit_files/123.fit")
    :param root_path: Root directory of the project
    :return: Parsed time series as a DataFrame
    """
    full_source_path = os.path.join(root_path, file_path)

    # Derive cache path: fit_files/foo.fit    -> cache/foo_fit.parquet
    #                    fit_files/foo.json   -> cache/foo_json.parquet
    #                    fit_files/foo.tcx.gz -> cache/foo_tcx.parquet
    stem, extension = os.path.splitext(file_path.removesuffix(".gz"))
    parser = _PARSERS_BY_EXTENSION.get(extension)
    if parser is None:
        raise ValueError(f"Don't know how to parse time series file {file_path}")
    cache_relative = f"{stem}_{extension[1:]}.parquet".replace("fit_files/", "cache/")

    cache_path = os.path.join(root_path, cache_relative)

    if os.path.exists(cache_path):
        return pl.read_parquet(cache_path)

    df = parser(full_source_path)

    cache_dir = os.path.dirname(cache_path)
    os.makedirs(cache_dir, exist_ok=True)
    # Write to a temporary file and rename it into place, so the cache only ever contains
    # complete files. Writing directly to cache_path leaves a truncated file behind if the
    # write is interrupted, and every later read then trusts that stub. The temp name is
    # unique so that two processes caching the same activity (a marimo kernel and a script,
    # say) don't rename each other's half-written file.
    fd, temp_path = tempfile.mkstemp(dir=cache_dir, suffix=".parquet.tmp")
    os.close(fd)
    try:
        df.write_parquet(temp_path)
        os.replace(temp_path, cache_path)
    except BaseException:
        if os.path.exists(temp_path):
            os.remove(temp_path)
        raise
    return df


# Source file extension (after stripping any .gz) -> parser.
_PARSERS_BY_EXTENSION = {
    ".fit": parse_fit_file,
    ".json": parse_strava_series,
    ".tcx": parse_tcx_file,
    ".gpx": parse_gpx_file,
}
