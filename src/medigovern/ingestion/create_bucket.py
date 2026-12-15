"""Creer le bucket S3 du Lakehouse s'il n'existe pas encore."""

from medigovern.ingestion.landing import BUCKET, s3_client


def main() -> None:
    s3 = s3_client()
    names = [bucket["Name"] for bucket in s3.list_buckets()["Buckets"]]
    if BUCKET in names:
        print(f"[OK] bucket deja present : {BUCKET}")
    else:
        s3.create_bucket(Bucket=BUCKET)
        print(f"[CREATED] bucket cree : {BUCKET}")
    s3.head_bucket(Bucket=BUCKET)


if __name__ == "__main__":
    main()
