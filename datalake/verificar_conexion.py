import os, boto3
from botocore.client import Config
from dotenv import load_dotenv

load_dotenv()

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9002",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1"
)

buckets = s3.list_buckets()["Buckets"]
print("Buckets disponibles:", [b["Name"] for b in buckets])

s3.put_object(Bucket="datalake", Key="raw/test/hola.txt", Body=b"Data Lake P4 funcionando correctamente")
objeto = s3.get_object(Bucket="datalake", Key="raw/test/hola.txt")
print(objeto["Body"].read().decode())