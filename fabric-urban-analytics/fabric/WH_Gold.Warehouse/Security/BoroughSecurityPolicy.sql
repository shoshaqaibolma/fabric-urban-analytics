-- Row-level security on borough-grained tables. Fabric Warehouse supports FILTER predicates only.
-- A FILTER predicate applies to SELECT, UPDATE and DELETE (not INSERT), so the identity that runs
-- etl.usp_load_star_schema (the pipeline owner / SP) MUST be mapped to '*' in sec.BoroughAccess,
-- otherwise its DELETE would miss hidden rows; the proc refuses to run in that case.
-- Applies to every caller, workspace admins included (verified 26 Nov 2026, see docs/governance.md).
CREATE SECURITY POLICY [sec].[BoroughFilter]
    ADD FILTER PREDICATE [sec].[fn_BoroughPredicate]([borough]) ON [dw].[MartMobilityAirQualityDaily],
    ADD FILTER PREDICATE [sec].[fn_BoroughPredicate]([borough]) ON [dw].[FactTaxiHourly],
    ADD FILTER PREDICATE [sec].[fn_BoroughPredicate]([borough]) ON [dw].[FactWeatherDaily],
    ADD FILTER PREDICATE [sec].[fn_BoroughPredicate]([borough]) ON [dw].[FactAirQualityDaily]
WITH (STATE = ON);
GO
