-- Compare only the arrival prefixes being processed.
SELECT DISTINCT source_file, source_etag
FROM RAW_EVENTS
WHERE source_file LIKE ANY (%(patterns)s);
