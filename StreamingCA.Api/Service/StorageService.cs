using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;

// A Interface (o "contrato" do que um serviço de armazenamento deve fazer)
public interface IVideoStorageService
{
    Task<string> SaveVideoAsync(IFormFile videoFile);
}

// A Implementação concreta para o Cloudflare R2
public class CloudflareR2StorageService : IVideoStorageService
{
    private readonly IAmazonS3 _s3Client;
    private readonly string _bucketName;
    private readonly string _publicUrlBase; // URL pública do seu bucket, se configurada

    public CloudflareR2StorageService(IAmazonS3 s3Client, IConfiguration configuration)
    {
        _s3Client = s3Client;
        _bucketName = configuration["CloudflareR2:BucketName"]!;
        // Adicione a URL pública do seu bucket no R2 aqui (ex: https://pub-xxxxx.r2.dev)
        // Isso é importante para construirmos a URL final do arquivo.
        _publicUrlBase = "https://pub-59d86471e97a4a77bf948454b4e022eb.r2.dev";
    }

    public async Task<string> SaveVideoAsync(IFormFile videoFile)
    {
        try
        {
            // Gera um nome de arquivo único para evitar colisões
            var fileName = $"{Guid.NewGuid()}-{videoFile.FileName}";

            var putRequest = new PutObjectRequest
            {
                BucketName = _bucketName,
                Key = fileName,
                InputStream = videoFile.OpenReadStream(),
                ContentType = videoFile.ContentType,
                // Acesso público de leitura é necessário para streaming direto
                CannedACL = S3CannedACL.PublicRead,
                UseChunkEncoding = false
            };

            await _s3Client.PutObjectAsync(putRequest);

            // Retorna a URL completa e pública do vídeo
            return $"{_publicUrlBase}/{fileName}";
        }
        catch (Exception ex)
        {
            return "";
        }
    }
}