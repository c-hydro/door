"""Quick direct-fetch example for the ECMWF Open Data source."""

import datetime as dt
from pathlib import Path

from d3tools.timestepping import TimeRange

from door import DOORDownloader

# Pick a single conservative issue time from the rolling ECMWF archive. Replace this
# with an explicit 00/06/12/18 UTC datetime when testing a particular run.
candidate = dt.datetime.now(dt.UTC).replace(tzinfo=None) - dt.timedelta(hours=10)
issue_time = candidate.replace(
    hour=(candidate.hour // 6) * 6,
    minute=0,
    second=0,
    microsecond=0,
)

request = {
    "source": "ecmwf-opendata",
    "product": "ifs-control",
    "variables": ["precipitation", "temperature_2m", "windspeed_10m"],
    "bounds": [8.0, 38.5, 10.0, 41.5],
    "options": {"max_lead_hours": 12},
    "resolution": 0.1,
}

output_dir = Path(__file__).parent.parent / "output" / "ecmwf-opendata"
output_dir.mkdir(parents=True, exist_ok=True)

downloader = DOORDownloader.from_options(request)
result = downloader.fetch(TimeRange(issue_time, issue_time))

with result:
    for item in result:
        variable = item.identity.variables[0]
        output_file = output_dir / (
            f"ifs-control_{item.identity.issue_time:%Y%m%d%H}_{variable}.nc"
        )
        item.payload.to_netcdf(output_file)
        print(f"Saved {output_file}")

for event in result.events:
    print(f"{event.code}: {event.message}")
