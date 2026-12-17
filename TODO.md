## Data sources
### JRA
- correct the data aquisition, something is off some files are not retrieved while others are, it might be an older vs new files issue I noticed that 2023-10 for example gives an error, while 2026-10 does not
- add support for retrieving multiple variables in a single result yield (see the gereneral architecture change)

### ECMWF-opendata
- expand to other variables (at least precipitation and temperature) - be careful with precipitation that probably will require transforming from cumulated to hourly
- add support for retrieving multiple variables in a single result yield (see the gereneral architecture change)
- add support for 0.1 degree product, selectable through the request

## Architecture changes
- add support for retrieving multiple variables in a single result yield - will not work with d3tools permanence yet, but it will in the future