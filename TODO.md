## Data sources
### JRA
- set up some sort of retry system for data retrieval because sometimes they fail for no reason...

### ECMWF-opendata
- passare da forecast triorario ad orario con e.g. precipitazione /3 e altre variabili dipende dal caso (solar radiation da pensare nel dettaglio)
- data mirrors for stability (AWS, etc)

### CDS
- check and fix persistence error with ERA5
- fix get_last_ts() ideally by looking up the actual last available date, or at least by fixing the transformation from date to timestep

## Architecture changes

