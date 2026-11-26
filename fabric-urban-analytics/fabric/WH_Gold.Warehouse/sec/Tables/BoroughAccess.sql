-- Row-level security mapping: which user (UPN) may see which borough ('*' = all boroughs).
CREATE TABLE [sec].[BoroughAccess]
(
    [user_principal_name] VARCHAR(200) NOT NULL,
    [borough]             VARCHAR(100) NOT NULL
);
GO
