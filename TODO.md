## Data sources
### JRA
- correct the data aquisition, something is off some files are not retrieved while others are, it might be an older vs new files issue I noticed that 2023-10 for example gives an error, while 2026-10 does not
- add logging events as data is downloaded

### ECMWF-opendata
- add logging events as data is downloaded
- passare da forecast triorario ad orario con e.g. precipitazione /3 e altre variabili dipende dal caso (solar radiation da pensare nel dettaglio)
- data mirrors for stability (AWS, etc)

## Architecture changes

