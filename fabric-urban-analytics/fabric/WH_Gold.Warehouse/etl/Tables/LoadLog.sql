CREATE TABLE [etl].[LoadLog]
(
    [run_id]      VARCHAR(100) NOT NULL,
    [table_name]  VARCHAR(200) NOT NULL,
    [rows_loaded] BIGINT       NULL,
    [loaded_at]   DATETIME2(6) NOT NULL
);
GO
