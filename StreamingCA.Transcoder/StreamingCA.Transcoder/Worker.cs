using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text.Json;
using CliWrap;
using System.Text;
using StreamingCA.Transcoder.Models;
using Amazon.S3;

namespace StreamingCA.Transcoder;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _configuration;
    private readonly IAmazonS3 _s3Client;
    private IConnection _connection;
    private IChannel _channel;
    private readonly string _queueName = "transcoding_queue";
    private readonly string _originalsBucket;
    private readonly string _publicBucket;
    public Worker(ILogger<Worker> logger, IConfiguration configuration, IAmazonS3 s3Client)
    {
        _logger = logger;
        _configuration = configuration;
        _s3Client = s3Client;
        _originalsBucket = configuration["CloudflareR2:OriginalsBucketName"]!;
        _publicBucket = configuration["CloudflareR2:PublicBucketName"]!;
    }
    private async Task DownloadFromR2Async(string key, string localFilePath)
    {
        _logger.LogInformation("Baixando {key} do bucket {bucket}...", key, _originalsBucket);
        using var response = await _s3Client.GetObjectAsync(_originalsBucket, key);
        await response.WriteResponseStreamToFileAsync(localFilePath, false, CancellationToken.None);
        _logger.LogInformation("Download concluído com sucesso.");
    }

    private async Task UploadToR2Async(string localDirectoryPath)
    {
        var filesToUpload = Directory.GetFiles(localDirectoryPath);
        _logger.LogInformation("Iniciando upload de {count} arquivos para o bucket {bucket}...", filesToUpload.Length, _publicBucket);

        foreach (var filePath in filesToUpload)
        {
            var fileName = Path.GetFileName(filePath);
            _logger.LogDebug("Fazendo upload de {file}...", fileName);

            await _s3Client.PutObjectAsync(new Amazon.S3.Model.PutObjectRequest
            {
                BucketName = _publicBucket,
                Key = fileName,
                FilePath = filePath,
                CannedACL = S3CannedACL.PublicRead,
                UseChunkEncoding = false
            });
        }
        _logger.LogInformation("Upload de todos os arquivos concluído.");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            var factory = new ConnectionFactory() { HostName = _configuration["RabbitMQ:HostName"] };
            _connection = await factory.CreateConnectionAsync();
            _channel = await _connection.CreateChannelAsync();
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "Não foi possível conectar ao RabbitMQ. O Worker não será iniciado.");
            throw;
        }

        await _channel.QueueDeclareAsync(queue: _queueName,
                             durable: true, // A fila sobrevive a reinícios do RabbitMQ
                             exclusive: false,
                             autoDelete: false,
                             arguments: null);

        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (model, ea) =>
        {
            var body = ea.Body.ToArray();
            var jsonMessage = Encoding.UTF8.GetString(body);
            _logger.LogInformation($"[!] Mensagem recebida: {jsonMessage}");

            TranscodingMessage? message = null;
            string jobTempDir = string.Empty;

            try
            {
                message = JsonSerializer.Deserialize<TranscodingMessage>(jsonMessage);
                if (message is null || string.IsNullOrEmpty(message.OriginalFilePath))
                {
                    _logger.LogWarning("Mensagem malformada ou sem caminho de arquivo. Descartando.");
                    await _channel.BasicAckAsync(ea.DeliveryTag, false);
                    return;
                }

                // 1. CRIAR AMBIENTE TEMPORÁRIO
                jobTempDir = Path.Combine(Path.GetTempPath(), "transcoder", Guid.NewGuid().ToString());
                var tempInputDir = Path.Combine(jobTempDir, "input");
                var tempOutputDir = Path.Combine(jobTempDir, "output");
                Directory.CreateDirectory(tempInputDir);
                Directory.CreateDirectory(tempOutputDir);
                var tempInputFile = Path.Combine(tempInputDir, message.OriginalFilePath);

                _logger.LogInformation("Pasta de trabalho temporária: {path}", jobTempDir);

                // ==========================================================
                // 2. BAIXAR O VÍDEO ORIGINAL DO R2
                // ==========================================================
                await DownloadFromR2Async(message.OriginalFilePath, tempInputFile);

                // 3. EXECUTAR O FFMPEG
                _logger.LogInformation("Iniciando transcodificação com FFmpeg...");
                var outputManifest = Path.Combine(tempOutputDir, "playlist.m3u8");

                var result = await Cli.Wrap("ffmpeg")
                    .WithArguments(args => args
                        .Add("-i").Add(tempInputFile)
                        .Add("-c:a").Add("aac").Add("-b:a").Add("128k")
                        .Add("-c:v").Add("h264").Add("-profile:v").Add("main").Add("-crf").Add("20")
                        .Add("-hls_time").Add("10").Add("-hls_playlist_type").Add("vod")
                        .Add("-hls_segment_filename").Add(Path.Combine(tempOutputDir, "segment%03d.ts"))
                        .Add(outputManifest)
                    )
                    .WithValidation(CommandResultValidation.None)
                    .ExecuteAsync();

                if (result.ExitCode != 0)
                {
                    throw new InvalidOperationException($"FFmpeg falhou com código {result.ExitCode}. Erro: {result}");
                }

                _logger.LogInformation("Transcodificação concluída com sucesso.");

                // ==========================================================
                // 4. UPLOAD DOS ARQUIVOS GERADOS PARA O R2
                // ==========================================================
                await UploadToR2Async(tempOutputDir);

                // 5. ATUALIZAR BANCO DE DADOS (FUTURO)
                // TODO: Salvar o caminho do 'playlist.m3u8' no BD.

                _logger.LogInformation("[x] Processamento do vídeo {file} finalizado com sucesso.", message.OriginalFilePath);
                await _channel.BasicAckAsync(ea.DeliveryTag, false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Erro fatal ao processar a mensagem: {message}", jsonMessage);
                await _channel.BasicNackAsync(ea.DeliveryTag, false, true);
            }
            finally
            {
                // 6. LIMPAR ARQUIVOS TEMPORÁRIOS
                if (Directory.Exists(jobTempDir))
                {
                    Directory.Delete(jobTempDir, true);
                    _logger.LogInformation("Pasta temporária limpa.");
                }
            }
        };


        await _channel.BasicConsumeAsync(queue: _queueName,
                             autoAck: false,
                             consumer: consumer);

        _logger.LogInformation("Aguardando por mensagens na fila: {queueName}", _queueName);
    }

    public override async void Dispose()
    {
        await _channel.CloseAsync();
        await _connection.CloseAsync();
        base.Dispose();
    }

}
