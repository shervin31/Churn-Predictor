import boto3

s3 = boto3.client("s3")
glue = boto3.client("glue")

JOB_NAME = "churn-etl"
NEEDED_FILES = {"raw/customers.csv", "raw/accounts.csv"}


def lambda_handler(event, context):
    # 1. Get the bucket name from the S3 event
    bucket = event["Records"][0]["s3"]["bucket"]["name"]

    # 2. List what's in raw/ and stop if a file is missing
    response = s3.list_objects_v2(Bucket=bucket, Prefix="raw/")
    found = {item["Key"] for item in response.get("Contents", [])}
    missing = NEEDED_FILES - found
    if missing:
        raise FileNotFoundError(f"Missing files: {sorted(missing)}")

    # 3. Start the Glue job
    run = glue.start_job_run(JobName=JOB_NAME, Arguments={"--bucket": bucket})
    print(f"Started {JOB_NAME}: {run['JobRunId']}")
    return run["JobRunId"]