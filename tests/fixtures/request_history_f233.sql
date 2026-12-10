BEGIN TRANSACTION;
CREATE TABLE calls (
                    request_key TEXT PRIMARY KEY,
                    request_json TEXT,
                    response_json TEXT,
                    error_json TEXT,
                    legacy_refs_json TEXT
                );
INSERT INTO "calls" VALUES('6edf9c00986de8ab5cafeab8e439d77f0c05326243300ae17d736505a4c0e1f5','{"body":{"input":"A","media":{"data_uri_chars":26,"data_uri_sha256":"8a37c75fc31bfff9652678f50164cf27b31c787b8a946f87f1cd3cbf61365db1","media_type":"image/png"}},"protocol":"chat"}','{"body":{"value":"old complete"},"status_code":200,"usage":{"total_tokens":7}}',NULL,NULL);
INSERT INTO "calls" VALUES('dd9fc758f53398bf67a04e38764f04907469da687244aac346b9a9cb1931088c','{"body":{"input":"B"},"protocol":"chat"}',NULL,'{"call":{"partial_body":"not a complete response","request_sent":true},"detail":"connection outcome unknown","type":"TimeoutError"}',NULL);
INSERT INTO "calls" VALUES('f5a303bb6b6bea2fca2ec8b47a416b2225b8a258de83b1c0cea6fe3bdedc4a90','{"body":{"input":"C"},"protocol":"chat"}','{"body":{"error":"capacity"},"status_code":429}',NULL,NULL);
CREATE TABLE journal_state (
                    name TEXT PRIMARY KEY, value TEXT NOT NULL
                );
INSERT INTO "journal_state" VALUES('request_count','4');
CREATE TABLE recovery_events (
                    operation_id TEXT NOT NULL, request_key TEXT NOT NULL,
                    actor TEXT NOT NULL, reason TEXT NOT NULL, recovered_at REAL NOT NULL,
                    request_json TEXT, error_json TEXT, attempt INTEGER NOT NULL, response_json TEXT,
                    PRIMARY KEY(operation_id, request_key)
                );
INSERT INTO "recovery_events" VALUES('http-retry:6edf9c00986de8ab5cafeab8e439d77f0c05326243300ae17d736505a4c0e1f5:1','6edf9c00986de8ab5cafeab8e439d77f0c05326243300ae17d736505a4c0e1f5','native-http-retry','Explicit HTTP 503 retry policy; max_attempts=3',1730000000.25,'{"body":{"input":"A","media":{"data_uri_chars":26,"data_uri_sha256":"8a37c75fc31bfff9652678f50164cf27b31c787b8a946f87f1cd3cbf61365db1","media_type":"image/png"}},"protocol":"chat"}',NULL,1,'{"body":{"error":"busy"},"status_code":503}');
CREATE INDEX recovery_request_attempt ON recovery_events(request_key,attempt);
COMMIT;
