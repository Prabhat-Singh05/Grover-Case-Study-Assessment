-- Load the payload and recover original S3 metadata from each staged path and filename.
COPY INTO RAW_EVENTS (payload, source_file, source_etag, source_last_modified,
                      file_row_number, ingested_at)
FROM (SELECT $1,
             HEX_DECODE_STRING(SPLIT_PART(METADATA$FILENAME, '/', -2))
                 || HEX_DECODE_STRING(SPLIT_PART(SPLIT_PART(METADATA$FILENAME, '/', -1), '.', 1)),
             HEX_DECODE_STRING(SPLIT_PART(SPLIT_PART(METADATA$FILENAME, '/', -1), '.', 2)),
             TO_TIMESTAMP_TZ(SPLIT_PART(SPLIT_PART(METADATA$FILENAME, '/', -1), '.', 3)::INTEGER, 0),
             METADATA$FILE_ROW_NUMBER, METADATA$START_SCAN_TIME
      FROM @EVENTS_INTERNAL_STAGE)
FILES = (%(files)s) FILE_FORMAT = (TYPE = JSON)
ON_ERROR = 'SKIP_FILE' PURGE = TRUE FORCE = FALSE;
