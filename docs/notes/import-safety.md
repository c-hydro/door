# Import safety

Importing a source module must define its adapters and helpers without starting an
operational job. In particular, imports must not scan local datasets, inspect private
paths, authenticate, or contact a provider.

The experimental NASA/IMERG module previously contained a one-off historical filesystem
scan at module scope. That script and its private absolute path were removed, and the
NASA package now exports the correctly named `IMERGDownloader` class. This change makes
the module safe to inspect and test; it does not promote IMERG to supported status.
