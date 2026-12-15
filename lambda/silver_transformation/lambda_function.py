"""
AWS Lambda entry point - replacement for the Glue job
``silver_transformation_job``.

Handler: lambda_function.lambda_handler

Event (same parameters the Glue job received; ``--KEY`` style also accepted):
{
  "BRONZE_BUCKET": "...", "SILVER_BUCKET": "...", "QUARANTINE_BUCKET": "...",
  "BATCH_ID": "...", "INGESTION_DATE": "YYYY-MM-DD"
}
"""

import logging

from silver_lambda.job import SilverJob, resolve_args

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def lambda_handler(event, context):
    try:
        args = resolve_args(event)
        return SilverJob(args).run()
    except Exception:
        logger.exception("Silver transformation job failed.")
        raise   # Step Functions marks the Task as failed, like a failed Glue run
