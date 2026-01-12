import boto3

def s3_client(endpoint: str, access_key: str, secret_key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
    )

def put_text(client, bucket: str, key: str, body: str):
    client.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))
