# Contributing

Install .NET SDK 10 and 11 and Docker. Cake collects coverage with dotnet-coverage and generates reports with ReportGenerator. Keep package versions in [Directory.Packages.props](./Directory.Packages.props).

```sh
dotnet tool restore
dotnet tool run dotnet-cake -- build.cake
```

The build runs xUnit/FluentAssertions tests with real PostgreSQL, MySQL, MongoDB replica set and Pub/Sub emulator containers. Docker is required; unavailable infrastructure fails the suite. Comments follow Arrange/Act/Assert. Use controlled clocks and synchronization signals instead of sleeps.

If an already loaded Visual Studio solution displays empty `TargetFrameworkMoniker`/`NuGetTargetMoniker` after restoring, reload the affected projects (SDKs 10 and 11 are required).

Coverage must be 100% of lines and branches in every owned library, schema executable and playground on both frameworks. Only test assemblies, generated code and SDK build output are excluded. The Cake report includes the owned libraries, schema executable and playground; test assemblies are filtered out.

Use stable message IDs and aggregate aliases. Test transaction rollback, competing workers and unknown publication outcomes before changing storage or delivery behavior. See [architecture and delivery lifecycle](./README.md#architecture-overview).

MinVer derives versions from `v*` Git tags. Tag publication requires the protected GitHub `release` environment, the NuGet account configured in the workflow and a matching NuGet trusted publishing policy. Validate the environment policy before the first release; local builds do not publish packages.
