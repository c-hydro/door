"""Quick direct-fetch example for the ECMWF Open Data source."""

import datetime as dt
from pathlib import Path

from d3tools.timestepping import TimeRange

from door import DOORDownloader
from door.core import AbsenceEvent, ProgressEvent, WarningEvent

# Pick a single conservative issue time from the rolling ECMWF archive. Replace this
# with an explicit 00/06/12/18 UTC datetime when testing a particular run.
candidate = dt.datetime.now(dt.UTC).replace(tzinfo=None) - dt.timedelta(hours=10)
issue_time = candidate.replace(
    hour=0,  # (candidate.hour // 6) * 6,
    minute=0,
    second=0,
    microsecond=0,
)

request = {
    "source": "ecmwf-opendata",
    "product": "ifs-control",
    "variables": [
        "precipitation",
        "temperature_2m",
        "windspeed_10m",
        "solar_radiation_downwards",
        "relative_humidity_2m",
    ],
    "bounds": [8.0, 38.5, 10.0, 41.5],
    "options": {"max_lead_hours": 120},
    "resolution": 0.1,
    "representation": "dataset"
}

output_dir = Path(__file__).parent.parent / "output" / "ecmwf-opendata"
output_dir.mkdir(parents=True, exist_ok=True)

downloader = DOORDownloader.from_options(request)
result = downloader.fetch(TimeRange(issue_time, issue_time))

with result:
    for item in result:
        output_file = output_dir / (
            f"ifs-control_{item.identity.issue_time:%Y%m%d%H}.nc"
        )
        item.payload.to_netcdf(output_file)
        print(f"Saved {output_file}")

for event in result.events:
    if isinstance(event, AbsenceEvent):
        print(f"Data unavailable [{event.reason.value}]: {event.message}")
    elif isinstance(event, WarningEvent):
        print(f"Warning [{event.code}]: {event.message}")
    elif isinstance(event, ProgressEvent):
        print(f"Progress [{event.code}]: {event.message}")
