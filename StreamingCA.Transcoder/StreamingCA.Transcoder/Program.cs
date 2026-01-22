using Amazon.Runtime;
using Amazon.S3;
using StreamingCA.Transcoder;

var builder = Host.CreateDefaultBuilder(args)
    .ConfigureServices((hostContext, services) =>
    {
        // ==========================================================
        // ADICIONE ESTE BLOCO DE CÓDIGO
        // ==========================================================
        var r2Config = hostContext.Configuration.GetSection("CloudflareR2");
        var accountId = r2Config["AccountID"];
        var accessKeyId = r2Config["AccessKeyID"];
        var secretAccessKey = r2Config["SecretAccessKey"];

        var s3Config = new AmazonS3Config
        {
            ServiceURL = $"https://{accountId}.r2.cloudflarestorage.com",
        };
        var credentials = new BasicAWSCredentials(accessKeyId, secretAccessKey);

        services.AddSingleton<IAmazonS3>(new AmazonS3Client(credentials, s3Config));
        // ==========================================================

        services.AddHostedService<Worker>();
    });

var host = builder.Build();
await host.RunAsync();
