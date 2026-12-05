
"""Transfer the complete Synthea dataset from AWS S3 to MinIO."""

from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import time

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

from datasets.s3 import s3_client_from_env


AWS_BUCKET = "synthea-open-data"
AWS_PREFIX = "coherent/unzipped/"
MINIO_BUCKET = "landing"

CATEGORIES = ["dicom"]
WORKERS = 1
MAX_ATTEMPTS = 5


def create_aws_client():
    return boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(
            signature_version=UNSIGNED,
            max_pool_connections=WORKERS,
            connect_timeout=30,
            read_timeout=300,
            retries={
                "max_attempts": 10,
                "mode": "standard",
            },
        ),
    )


def transfer_file_once(aws, minio, obj, category):
    source_key = obj["Key"]

    relative_key = source_key[len(AWS_PREFIX):]
    destination_key = f"synthea/{relative_key}"

    # Check whether the file already exists in MinIO.
    try:
        existing = minio.head_object(
            Bucket=MINIO_BUCKET,
            Key=destination_key,
        )

        if existing["ContentLength"] == obj["Size"]:
            return "SKIPPED", destination_key

    except ClientError as error:
        code = error.response.get("Error", {}).get("Code", "")

        if code not in ("404", "NoSuchKey", "NotFound"):
            raise

    # Download from AWS S3.
    response = aws.get_object(
        Bucket=AWS_BUCKET,
        Key=source_key,
    )

    body = response["Body"]

    try:
        # Upload directly to MinIO.
        minio.upload_fileobj(
            body,
            MINIO_BUCKET,
            destination_key,
        )
    finally:
        body.close()

    # Verify uploaded file size.
    uploaded = minio.head_object(
        Bucket=MINIO_BUCKET,
        Key=destination_key,
    )

    if uploaded["ContentLength"] != obj["Size"]:
        raise RuntimeError(
            f"Size mismatch: {destination_key}"
        )

    return "TRANSFERRED", destination_key


def transfer_file(aws, minio, obj, category):
    for attempt in range(1, MAX_ATTEMPTS + 1):

        try:
            return transfer_file_once(
                aws, minio, obj, category
            )

        except Exception as error:

            print(
                f"\nRetry {attempt}/{MAX_ATTEMPTS}: "
                f"{obj['Key']} - {error}",
                flush=True,
            )

            if attempt == MAX_ATTEMPTS:
                raise

            time.sleep(attempt * 5)


def main():
    print("Connecting to AWS S3...")
    aws = create_aws_client()
    print("AWS S3: OK")

    print("\nConnecting to MinIO...")
    minio = s3_client_from_env(Path("infra"))
    print("MinIO: OK")

    print("\nStarting complete Synthea transfer...")
    print("Destination: s3://landing/synthea/")
    print(f"Workers: {WORKERS}")
    print(f"Maximum attempts per file: {MAX_ATTEMPTS}")

    total_transferred = 0
    total_skipped = 0
    total_errors = 0

    for category in CATEGORIES:

        print(f"\n========== {category.upper()} ==========")

        paginator = aws.get_paginator("list_objects_v2")
        objects = []

        for page in paginator.paginate(
            Bucket=AWS_BUCKET,
            Prefix=f"{AWS_PREFIX}{category}/",
        ):
            objects.extend(
                obj for obj in page.get("Contents", [])
                if not obj["Key"].endswith("/")
            )

        transferred = 0
        skipped = 0
        errors = []

        print(f"Objects found: {len(objects)}")

        with ThreadPoolExecutor(
            max_workers=WORKERS
        ) as executor:

            futures = {
                executor.submit(
                    transfer_file,
                    aws,
                    minio,
                    obj,
                    category,
                ): obj["Key"]
                for obj in objects
            }

            for index, future in enumerate(
                as_completed(futures), 1
            ):

                try:
                    status, key = future.result()

                    if status == "TRANSFERRED":
                        transferred += 1
                    else:
                        skipped += 1

                except Exception as error:
                    errors.append(
                        (futures[future], str(error))
                    )

                print(
                    f"\rProgress: {index}/{len(objects)} | "
                    f"Transferred: {transferred} | "
                    f"Skipped: {skipped} | "
                    f"Errors: {len(errors)}",
                    end="",
                    flush=True,
                )

        print()
        print(f"Transferred: {transferred}")
        print(f"Already present: {skipped}")
        print(f"Errors: {len(errors)}")

        for key, error in errors[:10]:
            print(f"ERROR: {key}: {error}")

        total_transferred += transferred
        total_skipped += skipped
        total_errors += len(errors)

    print("\n========== FINAL SUMMARY ==========")
    print(f"New files transferred: {total_transferred}")
    print(f"Files already present: {total_skipped}")
    print(f"Errors: {total_errors}")
    print("\nTransfer process finished.")
    print("Run inventory verification before considering it complete.")


if __name__ == "__main__":
    main()
