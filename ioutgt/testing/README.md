# VM test runner

`common/runner.sh` (boots a kernel under virtme-ng and runs one guest script)
and `common/vt.sh` (the in-guest helper library) are copies of the
project-independent VM runner; the library has no VM tests yet, so nothing
here calls them. The real suites, and the runner's documentation, live in
the `ioutgt-nvme` package's `testing/` directory.
