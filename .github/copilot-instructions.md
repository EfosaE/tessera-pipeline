# Object Storage Instructions

This project uses MinIO as its object storage backend.
MinIO exposes an S3-compatible API.

## Architecture
- Object storage is accessed through an S3-compatible SDK.
- MinIO is the storage provider, not the application's business logic.
- Do not expose MinIO credentials to clients.
- Use environment variables for endpoint, access key, secret key and bucket.
- Use private buckets unless explicitly required otherwise.

## S3 Operations
- PutObject: upload objects.
- GetObject: retrieve objects.
- HeadObject: inspect metadata.
- ListObjectsV2: list objects.
- DeleteObject: delete objects.
- Presigned URLs: provide temporary access where appropriate.
- Multipart upload: handle large uploads.

## Implementation Rules
- Keep storage operations behind a storage interface/adapter. The rest of the application should not depend on MinIO or S3 or Local storage directly.
- Handle errors from the storage SDK.
- Avoid loading large files fully into memory unnecessarily.
- Consider context cancellation and timeouts.
- Do not assume MinIO supports every AWS S3 API.
- Consult the official MinIO S3 compatibility reference
  when implementing new operations.

## Documentation
https://minio.community/community/minio-object-store/reference/s3-api-compatibility.html
https://github.com/minio/minio-go