CREATE OR REPLACE STAGE crypto_stage
URL='s3://your-bucket-name/curated/'
DIRECTORY = (ENABLE = TRUE);