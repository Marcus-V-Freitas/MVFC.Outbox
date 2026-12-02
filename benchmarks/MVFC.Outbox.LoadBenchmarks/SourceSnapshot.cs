using System.Security.Cryptography;
using System.Text;

namespace MVFC.Outbox.LoadBenchmarks;

internal static class SourceSnapshot
{
    private static readonly string[] _directories = ["src", "benchmarks"];

    private static readonly string[] _buildFiles = ["Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props"];

    internal static string Compute()
    {
        var files = _directories
            .SelectMany(directory => Directory.EnumerateFiles(directory, "*", SearchOption.AllDirectories))
            .Where(path => Path.GetExtension(path) is ".cs" or ".csproj" &&
                !path.Split(Path.DirectorySeparatorChar).Any(segment => segment is "bin" or "obj" or "results"))
            .Concat(_buildFiles)
            .Order(StringComparer.Ordinal)
            .Select(path => $"{path.Replace(Path.DirectorySeparatorChar, '/')}:{Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path)))}");

        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', files))));
    }
}
