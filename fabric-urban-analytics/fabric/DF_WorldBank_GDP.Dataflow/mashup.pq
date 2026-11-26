[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared Countries = "USA;EMU;GBR;JPN;CHN" meta [IsParameterQuery = true, IsParameterQueryRequired = true, Type = type text];
shared Indicators = "NY.GDP.MKTP.CD;NY.GDP.PCAP.CD" meta [IsParameterQuery = true, IsParameterQueryRequired = true, Type = type text];
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "WorldBank_GDP_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "indicator_id", DestinationColumnName = "indicator_id"], [SourceColumnName = "indicator_value", DestinationColumnName = "indicator_value"], [SourceColumnName = "country_id", DestinationColumnName = "country_id"], [SourceColumnName = "country_value", DestinationColumnName = "country_value"], [SourceColumnName = "countryiso3code", DestinationColumnName = "countryiso3code"], [SourceColumnName = "date", DestinationColumnName = "date"], [SourceColumnName = "value", DestinationColumnName = "value"], [SourceColumnName = "unit", DestinationColumnName = "unit"], [SourceColumnName = "obs_status", DestinationColumnName = "obs_status"], [SourceColumnName = "decimal", DestinationColumnName = "decimal"], [SourceColumnName = "_source_file", DestinationColumnName = "_source_file"], [SourceColumnName = "_source", DestinationColumnName = "_source"], [SourceColumnName = "_batch_id", DestinationColumnName = "_batch_id"], [SourceColumnName = "_source_period", DestinationColumnName = "_source_period"], [SourceColumnName = "_ingested_at", DestinationColumnName = "_ingested_at"]}], DynamicSchema = false, UpdateMethod = [Kind = "Append"], TypeSettings = [Kind = "Table"]]]}]
shared WorldBank_GDP = let
  SourceUrl = "https://api.worldbank.org/v2",
  DateRange = "2000:" & Text.From(Date.Year(DateTime.LocalNow())),
  Fetch = (country as text, indicator as text) as list =>
    let
      FirstPage = Json.Document(Web.Contents(SourceUrl, [RelativePath = "country/" & country & "/indicator/" & indicator,
        Query = [format = "json", per_page = "1000", date = DateRange, page = "1"]])),
      Pages = FirstPage{0}[pages],
      Others = List.Transform({2..Pages}, (p) => Json.Document(Web.Contents(SourceUrl,
        [RelativePath = "country/" & country & "/indicator/" & indicator,
         Query = [format = "json", per_page = "1000", date = DateRange, page = Text.From(p)]])){1})
    in
      List.Combine({FirstPage{1}} & Others),
  Records = List.Combine(List.Transform(Text.Split(Countries, ";"), (c) =>
    List.Combine(List.Transform(Text.Split(Indicators, ";"), (i) => Fetch(c, i))))),
  Shaped = Table.FromRecords(List.Transform(Records, (r) => [
    indicator_id = r[indicator][id], indicator_value = r[indicator][value],
    country_id = r[country][id], country_value = r[country][value],
    countryiso3code = r[countryiso3code], date = r[date], value = r[value],
    unit = r[unit], obs_status = r[obs_status], decimal = Text.From(r[decimal])])),
  BatchId = "dataflow_" & DateTime.ToText(DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()), "yyyyMMddTHHmmss"),
  WithLineage = Table.AddColumn(Table.AddColumn(Table.AddColumn(Table.AddColumn(Table.AddColumn(Shaped,
      "_source_file", each SourceUrl, type text),
      "_source", each "worldbank_gdp", type text),
      "_batch_id", each BatchId, type text),
      "_source_period", each null, type text),
      "_ingested_at", each DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()), type datetime),
  Typed = Table.TransformColumnTypes(WithLineage, {{"indicator_id", type text}, {"indicator_value", type text}, {"country_id", type text}, {"country_value", type text}, {"countryiso3code", type text}, {"date", type text}, {"value", type number}, {"unit", type text}, {"obs_status", type text}, {"decimal", type text}, {"_source_file", type text}, {"_source", type text}, {"_batch_id", type text}, {"_source_period", type text}, {"_ingested_at", type datetime}}),
  Result = Table.SelectColumns(Typed, {"indicator_id", "indicator_value", "country_id", "country_value", "countryiso3code", "date", "value", "unit", "obs_status", "decimal", "_source_file", "_source", "_batch_id", "_source_period", "_ingested_at"})
in
  Result;
shared WorldBank_GDP_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "00000000-0000-0000-0000-000000000000"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "0952ccf9-ee65-5bf1-acbf-f2dfe289a856"]}[Data],
  TableNavigation = Navigation_2{[Id = "worldbank_gdp_raw", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
