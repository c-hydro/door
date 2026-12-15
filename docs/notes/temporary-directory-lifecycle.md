# Temporary-directory lifecycle

Status: legacy downloader behaviour. The provider-independent replacement is planned
in [Source fetch and temporary-resource lifecycle plan](source-fetch-lifecycle-plan.md).

The base downloader owns the temporary directories it creates while processing source
timesteps. Python's context-managed `TemporaryDirectory` is the single owner responsible
for cleanup; paths are not also registered in global process-exit state.

By default each timestep receives a distinct temporary directory. Downloaders declaring
`single_temp_folder = True` receive one shared directory for the complete timestep loop,
which supports sources that must stage or combine several timesteps together.

Both modes remove their directories after successful processing and after exceptions.
The temporary path must therefore not be retained or treated as a persistent output by
source adapters.
