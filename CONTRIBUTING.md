# Contributing

Install .NET SDK 10 and 11 and Docker. Use the .NET 11 SDK version selected in [global.json](./global.json). The pinned tools use the standard .NET tool roll-forward configured in [.config/dotnet-tools.json](./.config/dotnet-tools.json) to run on an installed runtime. Cake collects coverage with dotnet-coverage and generates reports with ReportGenerator. Keep package versions in [Directory.Packages.props](./Directory.Packages.props).

```sh
dotnet tool restore
dotnet tool run dotnet-cake -- build.cake
```

The build runs xUnit/FluentAssertions tests with real PostgreSQL, MySQL, MongoDB replica set and Pub/Sub emulator containers. Docker is required; unavailable infrastructure fails the suite. Comments follow Arrange/Act/Assert. Use controlled clocks and synchronization signals instead of sleeps.

If an already loaded Visual Studio solution displays empty `TargetFrameworkMoniker`/`NuGetTargetMoniker` after restoring, reload the affected projects (SDKs 10 and 11 are required).

Keep 100% line and branch coverage in each of the eight library packages. The existing Cake build compiles the libraries for .NET 10 and .NET 11 and runs the test project on .NET 11. Integration tests exercise the Aspire playground, but playground applications, benchmark assemblies, tests and generated code are excluded from library coverage. There is no standalone schema executable; schema initialization belongs to each provider. Inspect `CoverageReport/index.html` after running Cake and do not change coverage filters to hide missing tests.

Use stable message IDs and aggregate aliases. Test transaction rollback, competing workers and unknown publication outcomes before changing storage or delivery behavior. See [architecture and delivery lifecycle](./README.md#architecture-overview).

Use `IOutboxPersistence` for database operations and `IOutboxExecutionPersistence` for providers that dispatch. All dispatchers share one execution pipeline; custom persistence-only providers are supported in `ProducerOnly`. Follow the [4.0.0 migration guide](./README.md#upgrading-to-400) when adapting external integrations. Use `Arg.Is` with scenario-specific predicates; reserve `Arg.Any` for `DidNotReceive` checks.

MinVer derives versions from `v*` Git tags. Tag publication requires the protected GitHub `release` environment, the NuGet account configured in the workflow and a matching NuGet trusted publishing policy. Validate the environment policy before the first release; local builds do not publish packages.
