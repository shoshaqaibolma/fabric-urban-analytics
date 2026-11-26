-- RLS predicate: a row is visible when the caller is mapped to its borough (or to '*').
CREATE FUNCTION [sec].[fn_BoroughPredicate](@borough AS VARCHAR(400))
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN
    SELECT 1 AS [is_visible]
    FROM [sec].[BoroughAccess] AS a
    WHERE a.[user_principal_name] = USER_NAME()
      AND (a.[borough] = @borough OR a.[borough] = '*');
GO
