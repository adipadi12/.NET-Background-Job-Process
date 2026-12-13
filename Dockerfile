FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/TaskForge/TaskForge.csproj src/TaskForge/
RUN dotnet restore src/TaskForge/TaskForge.csproj
COPY src/TaskForge/ src/TaskForge/
RUN dotnet publish src/TaskForge/TaskForge.csproj -c Release --no-restore -o /app

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app/ ./
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["dotnet", "TaskForge.dll"]
