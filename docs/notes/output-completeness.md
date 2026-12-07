# Output completeness

The current workflow convenience API reports both provider availability and destination
completeness through `get_last_ts()`.

Destination completeness is evaluated for every configured variable, aggregation method,
and spatial tile. Its last complete timestep is the earliest last timestep across those
cases. If any required case has no output, the destination is incomplete and its value is
`None`; data from a later case must not conceal the missing output.

The first returned value remains the result of the source adapter's
`get_last_published_ts()` implementation. Some existing adapters return a `TimeStep` and
others return a `TimeRange`; normalising that provider-facing contract is intentionally
deferred to the new core abstraction.
