# Product and variable selection

Product and variable catalogues are class-level metadata shared by every downloader
instance. Selection therefore copies nested metadata before exposing it as mutable
instance state.

`set_product()` accepts a case-insensitive string and validates it before changing the
active product or applying product metadata. A failed selection leaves existing state
unchanged.

`set_variables()` accepts one name, a sequence of names, or `None` to select every
variable available for the active product. Empty selections, non-string names, and
unavailable names raise explicit errors. Invalid selections do not partially replace an
existing valid selection.

The resulting `variables` attribute remains a mapping so existing source adapters can
attach instance-specific decoding or aggregation metadata without modifying their
class-level catalogues.
