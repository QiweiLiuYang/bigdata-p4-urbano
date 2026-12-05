import io, os, boto3
import pandas as pd
from botocore.client import Config
from dotenv import load_dotenv

load_dotenv()

ESPERADAS = {
    "espiras": 24,
    "tramos": 96,
    "aire": 24,
    "meteo": 24,
    "estado": 144,
    "aemet": 1
}

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9002",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

cuerpo = s3.get_object(Bucket="datalake", Key="raw/urbano/_registro/ejecuciones.csv")["Body"].read()
df = pd.read_csv(io.BytesIO(cuerpo))

df = df[(df["ok"] == 1) & (df["fuente"].isin(ESPERADAS))].copy()
df["dia"] = pd.to_datetime(df["captura_utc"]).dt.strftime("%Y-%m-%d")

dias = pd.date_range(df["dia"].min(), df["dia"].max(), freq="D").strftime("%Y-%m-%d")
tabla = (
    df.groupby(["dia", "fuente"])
    .size()
    .unstack(fill_value=0)
    .reindex(index=dias, columns=ESPERADAS.keys(), fill_value=0)
)

print("Capturas correctas por día y fuente (esperadas:", ESPERADAS, ")\n")
print(tabla.to_string())

incompletos = tabla[(tabla < pd.Series(ESPERADAS)).any(axis=1)]
sin_datos = tabla[tabla.sum(axis=1) == 0]

print(f"\nTotal días en el periodo: {len(tabla)}")
print(f"Días incompletos: {len(incompletos)}")
print(f"Días sin ninguna captura ({len(sin_datos)}): {', '.join(sin_datos.index)}")