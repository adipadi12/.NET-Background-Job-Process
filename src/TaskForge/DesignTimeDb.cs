using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace TaskForge;

public sealed class DesignTimeDb : IDesignTimeDbContextFactory<ForgeDb>
{
    public ForgeDb CreateDbContext(string[] args)
        => new(new DbContextOptionsBuilder<ForgeDb>()
            .UseNpgsql(Environment.GetEnvironmentVariable("ConnectionStrings__Postgres")
                ?? "Host=localhost;Database=taskforge").Options);
}
