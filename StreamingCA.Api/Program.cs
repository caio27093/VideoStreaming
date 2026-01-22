using System.Net.Mime;
using System.Text;
using Amazon.Runtime;
using Amazon.S3;
using Microsoft.AspNetCore.Mvc;
using RabbitMQ.Client;

var builder = WebApplication.CreateBuilder(args);

var r2Config = builder.Configuration.GetSection("CloudflareR2");
var accountId = r2Config["AccountID"];
var accessKeyId = r2Config["AccessKeyID"];
var secretAccessKey = r2Config["SecretAccessKey"];

// 2. Configura o cliente do S3 para apontar para o R2
var s3Config = new AmazonS3Config
{
    ServiceURL = $"https://{accountId}.r2.cloudflarestorage.com",
};
var credentials = new BasicAWSCredentials(accessKeyId, secretAccessKey);

// 3. Registra o serviço na Injeção de Dependência
builder.Services.AddSingleton<IAmazonS3>(new AmazonS3Client(credentials, s3Config));
builder.Services.AddScoped<IVideoStorageService, CloudflareR2StorageService>();

#region RabbitMQ
var factory = new ConnectionFactory
{
    HostName = builder.Configuration["RabbitMQ:HostName"]
};

var connection = await factory.CreateConnectionAsync();

// registra a instância pronta no DI
builder.Services.AddSingleton<IConnection>(connection);

#endregion

// Adiciona serviços para a API (Swagger/OpenAPI)
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.WebHost.ConfigureKestrel(serverOptions =>
{
    // Define o limite global para 500 MB (ou o valor que desejar)
    // Se precisar de ilimitado, use null
    serverOptions.Limits.MaxRequestBodySize = 524_288_000;
});

var app = builder.Build();

// Configura o pipeline de requisições HTTP
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}
app.UseHttpsRedirection();

app.MapPost("/upload", UploadVideo) // <-- Muito mais limpo!
   .WithName("UploadVideo")
   .WithOpenApi()
   .DisableAntiforgery();

app.Run();

[RequestSizeLimit(524_288_000)]      // Limite do "Porteiro Externo" (Kestrel)
[RequestFormLimits(MultipartBodyLengthLimit = 524_288_000)] // Limite do "Porteiro Interno" (Form Reader)
static async Task<IResult> UploadVideo(IFormFile video, IVideoStorageService storageService, IConnection rabbitConnection)
{
    if (video is null || video.Length == 0)
    {
        return Results.BadRequest("Nenhum vídeo foi enviado.");
    }

    var videoUrl = await storageService.SaveVideoAsync(video);
    var fileNameInBucket = videoUrl.Split('/').Last();

    // ==========================================================
    // LÓGICA DO RABBITMQ (PARTE 2)
    // ==========================================================
    using (var channel = await rabbitConnection.CreateChannelAsync())
    {
        var queueName = "transcoding_queue";
        await channel.QueueDeclareAsync(queue: queueName,
                             durable: true,
                             exclusive: false,
                             autoDelete: false,
                             arguments: null);

        // Criamos a mensagem. Pode ser um JSON simples.
        // No futuro, podemos criar uma classe para isso.
        var messageBody = $"{{ \"OriginalFilePath\": \"{fileNameInBucket}\" }}";
        var body = Encoding.UTF8.GetBytes(messageBody);

        var properties = new BasicProperties
        {
            ContentType = "application/json",
            DeliveryMode = DeliveryModes.Persistent // substitui o Persistent = true
        };

        await channel.BasicPublishAsync(exchange: "",
                             routingKey: queueName, // Nome da fila
                             mandatory: false,
                             basicProperties: properties,
                             body: body);
    }

    return Results.Accepted(value: new { Message = "Vídeo recebido e está sendo processado." });
}