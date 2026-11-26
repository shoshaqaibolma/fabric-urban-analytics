[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared DaysBack = 10 meta [IsParameterQuery = true, IsParameterQueryRequired = true, Type = type number];
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "ECB_FX_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "key", DestinationColumnName = "key"], [SourceColumnName = "freq", DestinationColumnName = "freq"], [SourceColumnName = "currency", DestinationColumnName = "currency"], [SourceColumnName = "currency_denom", DestinationColumnName = "currency_denom"], [SourceColumnName = "exr_type", DestinationColumnName = "exr_type"], [SourceColumnName = "time_period", DestinationColumnName = "time_period"], [SourceColumnName = "obs_value", DestinationColumnName = "obs_value"], [SourceColumnName = "obs_status", DestinationColumnName = "obs_status"], [SourceColumnName = "title", DestinationColumnName = "title"], [SourceColumnName = "_source_file", DestinationColumnName = "_source_file"], [SourceColumnName = "_source", DestinationColumnName = "_source"], [SourceColumnName = "_batch_id", DestinationColumnName = "_batch_id"], [SourceColumnName = "_source_period", DestinationColumnName = "_source_period"], [SourceColumnName = "_ingested_at", DestinationColumnName = "_ingested_at"]}], DynamicSchema = false, UpdateMethod = [Kind = "Append"], TypeSettings = [Kind = "Table"]]]}]
shared ECB_FX = let
  SourceUrl = "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A",
  StartPeriod = Date.ToText(Date.AddDays(DateTime.Date(DateTime.LocalNow()), -DaysBack), "yyyy-MM-dd"),
  Csv = Csv.Document(Web.Contents(SourceUrl, [Query = [format = "csvdata", startPeriod = StartPeriod]]),
    [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
  Promoted = Table.PromoteHeaders(Csv, [PromoteAllScalars = true]),
  Lower = Table.TransformColumnNames(Promoted, Text.Lower),
  Shaped = Table.TransformColumns(Table.SelectColumns(Lower,
    {"key", "freq", "currency", "currency_denom", "exr_type", "time_period", "obs_value", "obs_status", "title"},
    MissingField.UseNull), {{"obs_value", each Number.FromText(_, "en-US"), type number}}),
  BatchId = "dataflow_" & DateTime.ToText(DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()), "yyyyMMddTHHmmss"),
  WithLineage = Table.AddColumn(Table.AddColumn(Table.AddColumn(Table.AddColumn(Table.AddColumn(Shaped,
      "_source_file", each SourceUrl, type text),
      "_source", each "ecb_fx", type text),
      "_batch_id", each BatchId, type text),
      "_source_period", each null, type text),
      "_ingested_at", each DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()), type datetime),
  Typed = Table.TransformColumnTypes(WithLineage, {{"key", type text}, {"freq", type text}, {"currency", type text}, {"currency_denom", type text}, {"exr_type", type text}, {"time_period", type text}, {"obs_value", type number}, {"obs_status", type text}, {"title", type text}, {"_source_file", type text}, {"_source", type text}, {"_batch_id", type text}, {"_source_period", type text}, {"_ingested_at", type datetime}}),
  Result = Table.SelectColumns(Typed, {"key", "freq", "currency", "currency_denom", "exr_type", "time_period", "obs_value", "obs_status", "title", "_source_file", "_source", "_batch_id", "_source_period", "_ingested_at"})
in
  Result;
shared ECB_FX_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "00000000-0000-0000-0000-000000000000"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "0952ccf9-ee65-5bf1-acbf-f2dfe289a856"]}[Data],
  TableNavigation = Navigation_2{[Id = "ecb_fx_raw", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
