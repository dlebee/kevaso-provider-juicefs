# Contributing

Apache 2.0, with the **Developer Certificate of Origin** (DCO) like [Kevaso core](https://github.com/dlebee/kevaso):
sign off every commit with `git commit -s`.

- `make vet test` before pushing. The `juicefs` command is faked (`juicefs/fakerunner_test.go`);
  everything the provider runs goes through the `Runner` interface (`juicefs/runner.go`), so a new
  command is a new method there and in the fake. The replicated driver's bucket calls go through
  `Store` (`juicefs/store.go`, faked in `fakestore_test.go`), and its keeper's commands through
  `Procs` (faked in `replicated_test.go`); its lease's clock is replaceable too.
- Credentials (the StorageClass's secret) only ever go in the `juicefs` command's environment,
  never its arguments, the config or a log line; `TestFormatsOnlyOnce` checks the arguments.
- The module builds on its own (`GOWORK=off`, which the Makefile sets), against core's `sdk`
  module as `go.mod` pins it.
