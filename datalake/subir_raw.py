import os, boto3
from botocore.client import Config
from dotenv import load_dotenv

load_dotenv()

BUCKET = "datalake"
BASE_LOCAL = "data/raw"
PREFIJO_S3 = "raw/urbano"
CARPETAS = ["trafico", "calidad_aire", "meteo", "_registro"]

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9002",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1"
)

existentes = {}
for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"{PREFIJO_S3}/"):
    for obj in pagina.get("Contents", []):
        existentes[obj["Key"]] = obj["Size"]

subidos = omitidos = 0

for carpeta in CARPETAS:
    ruta_carpeta = os.path.join(BASE_LOCAL, carpeta)
    if not os.path.isdir(ruta_carpeta):
        continue

    for raiz, _, ficheros in os.walk(ruta_carpeta):
        for nombre in sorted(ficheros):
            ruta_local = os.path.join(raiz, nombre)
            relativa = os.path.relpath(ruta_local, BASE_LOCAL).replace(os.sep, "/")
            key = f"{PREFIJO_S3}/{relativa}"

            # Los datos en raw nunca se sobrescriben; solo se actualiza ejecuciones.csv si ha crecido
            if key in existentes:
                if relativa == "_registro/ejecuciones.csv" and os.path.getsize(ruta_local) != existentes[key]:
                    s3.upload_file(Filename=ruta_local, Bucket=BUCKET, Key=key)
                    subidos += 1
                    print("Actualizado registro:", key)
                else:
                    omitidos += 1
                continue

            s3.upload_file(Filename=ruta_local, Bucket=BUCKET, Key=key)
            subidos += 1

print(f"Subidos: {subidos} | Omitidos (ya existían): {omitidos}")