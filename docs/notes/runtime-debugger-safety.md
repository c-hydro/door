# Runtime debugger safety

Package execution paths must not contain interactive debugger calls. They can suspend an
unattended workflow indefinitely after data has already been downloaded and temporary
resources have been allocated.

The experimental ICON implementation previously entered `breakpoint()` after every
successful forecast-step download. The call was removed without otherwise changing the
ICON workflow. A package-wide syntax-tree regression test now rejects both direct
`breakpoint()` and `builtins.breakpoint()` calls in runtime modules.
