using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.VisualBasic.FileIO;
using SkiaSharp;

namespace TaskForge;

public sealed class JobInputException(string message) : Exception(message);

public static class JobHandlers
{
    private const int MaxFileBytes = 256 * 1024;

    public static void Validate(string type, JsonElement payload)
    {
        if (payload.ValueKind != JsonValueKind.Object)
            throw new JobInputException("Parameters must be an object.");
        var fields = type switch
        {
            "checksum" => new[] { "base64" },
            "image-resize" => ["base64", "width", "height"],
            "csv" => ["csv"],
            "cpu" => ["iterations"],
            "report" => ["title", "values"],
            _ => throw new JobInputException("Unknown job type.")
        };
        var names = payload.EnumerateObject().Select(property => property.Name).ToArray();
        if (names.Length != fields.Length || !fields.All(names.Contains))
            throw new JobInputException($"Expected parameters: {string.Join(", ", fields)}.");

        switch (type)
        {
            case "checksum":
                ReadBytes(payload);
                break;
            case "image-resize":
                ReadBytes(payload);
                Integer(payload, "width", 1, 512);
                Integer(payload, "height", 1, 512);
                break;
            case "csv":
                ReadText(payload, "csv", 128 * 1024);
                break;
            case "cpu":
                Integer(payload, "iterations", 1, 2_000_000_000);
                break;
            case "report":
                ReadText(payload, "title", 100);
                var values = payload.GetProperty("values");
                if (values.ValueKind != JsonValueKind.Array || values.GetArrayLength() is < 1 or > 1000 ||
                    values.EnumerateArray().Any(value => value.ValueKind != JsonValueKind.Number ||
                        !value.TryGetDecimal(out var number) || Math.Abs(number) > 1_000_000_000))
                    throw new JobInputException("Values must contain 1–1000 numbers between ±1 billion.");
                break;
        }
    }

    public static string Run(string type, string parameters, CancellationToken token)
    {
        using var document = JsonDocument.Parse(parameters);
        var payload = document.RootElement;
        object result = type switch
        {
            "checksum" => new { sha256 = Convert.ToHexStringLower(SHA256.HashData(ReadBytes(payload))) },
            "image-resize" => Resize(payload, token),
            "csv" => SummarizeCsv(payload.GetProperty("csv").GetString()!, token),
            "cpu" => Compute(payload.GetProperty("iterations").GetInt32(), token),
            "report" => Report(payload),
            _ => throw new JobInputException("Unknown job type.")
        };
        token.ThrowIfCancellationRequested();
        return JsonSerializer.Serialize(result);
    }

    private static object Resize(JsonElement payload, CancellationToken token)
    {
        var bytes = ReadBytes(payload);
        var png = bytes.AsSpan().StartsWith(new byte[] { 137, 80, 78, 71, 13, 10, 26, 10 });
        var jpeg = bytes.AsSpan().StartsWith(new byte[] { 255, 216, 255 });
        if (!png && !jpeg) throw new JobInputException("Expected a PNG or JPEG file.");

        using var stream = new MemoryStream(bytes);
        using var codec = SKCodec.Create(stream);
        if (codec is null || codec.EncodedFormat is not (SKEncodedImageFormat.Png or SKEncodedImageFormat.Jpeg) ||
            (long)codec.Info.Width * codec.Info.Height > 4_000_000 || codec.FrameCount > 1)
            throw new JobInputException("Expected a single PNG or JPEG with at most four million pixels.");
        token.ThrowIfCancellationRequested();
        using var bitmap = new SKBitmap(codec.Info.Width, codec.Info.Height);
        if (codec.GetPixels(bitmap.Info, bitmap.GetPixels()) != SKCodecResult.Success)
            throw new JobInputException("Image input could not be decoded.");
        token.ThrowIfCancellationRequested();

        var scale = Math.Min((double)payload.GetProperty("width").GetInt32() / bitmap.Width,
            (double)payload.GetProperty("height").GetInt32() / bitmap.Height);
        var size = new SKSizeI(Math.Max(1, (int)(bitmap.Width * scale)), Math.Max(1, (int)(bitmap.Height * scale)));
        using var resized = bitmap.Resize(size, new SKSamplingOptions(SKFilterMode.Linear))
            ?? throw new JobInputException("Image could not be resized.");
        using var output = resized.Encode(SKEncodedImageFormat.Jpeg, 85);
        return new { width = resized.Width, height = resized.Height, contentType = "image/jpeg",
            base64 = Convert.ToBase64String(output.AsSpan()) };
    }

    private static object SummarizeCsv(string input, CancellationToken token)
    {
        using var parser = new TextFieldParser(new StringReader(input));
        parser.SetDelimiters(",");
        try
        {
            var header = parser.ReadFields();
            if (header is null || header.Length != 1 || header[0] != "amount")
                throw new JobInputException("Expected a CSV with one column named amount.");
            var rows = 0;
            var total = 0m;
            while (!parser.EndOfData)
            {
                token.ThrowIfCancellationRequested();
                var fields = parser.ReadFields();
                if (fields is null || fields.Length != 1 ||
                    !decimal.TryParse(fields[0], NumberStyles.Number, CultureInfo.InvariantCulture, out var amount) ||
                    Math.Abs(amount) > 1_000_000_000)
                    throw new JobInputException("Each row must contain one numeric amount between ±1 billion.");
                rows++;
                total += amount;
            }
            return new { rows, total };
        }
        catch (MalformedLineException)
        {
            throw new JobInputException("Invalid CSV quoting.");
        }
    }

    private static object Compute(int iterations, CancellationToken token)
    {
        ulong checksum = 14695981039346656037UL;
        for (var index = 0; index < iterations; index++)
        {
            if ((index & 4095) == 0) token.ThrowIfCancellationRequested();
            checksum ^= (uint)index;
            checksum *= 1099511628211UL;
            checksum ^= checksum >> 27;
        }
        return new { iterations, checksum = checksum.ToString("x16", CultureInfo.InvariantCulture) };
    }

    private static object Report(JsonElement payload)
    {
        var values = payload.GetProperty("values").EnumerateArray().Select(value => value.GetDecimal()).ToArray();
        return new { title = payload.GetProperty("title").GetString(), count = values.Length,
            minimum = values.Min(), maximum = values.Max(), average = values.Average(), total = values.Sum() };
    }

    private static byte[] ReadBytes(JsonElement payload)
    {
        var encoded = ReadText(payload, "base64", 4 * ((MaxFileBytes + 2) / 3));
        var bytes = new byte[MaxFileBytes];
        if (!Convert.TryFromBase64String(encoded, bytes, out var count) || count == 0)
            throw new JobInputException("Expected a nonempty base64 file of at most 256 KiB.");
        return bytes[..count];
    }

    private static string ReadText(JsonElement payload, string name, int maxLength)
    {
        var value = payload.GetProperty(name);
        if (value.ValueKind != JsonValueKind.String || value.GetString() is not { Length: > 0 } content ||
            content.Length > maxLength || content.Contains('\0'))
            throw new JobInputException($"{name} must contain 1–{maxLength} characters and no NUL characters.");
        return content;
    }

    private static int Integer(JsonElement payload, string name, int min, int max)
    {
        var value = payload.GetProperty(name);
        if (value.ValueKind != JsonValueKind.Number || !value.TryGetInt32(out var number) || number < min || number > max)
            throw new JobInputException($"{name} must be an integer between {min} and {max}.");
        return number;
    }
}
