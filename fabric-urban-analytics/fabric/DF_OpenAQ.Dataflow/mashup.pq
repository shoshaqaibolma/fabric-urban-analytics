[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared OpenAQApiKey = "set-in-fabric" meta [IsParameterQuery = true, IsParameterQueryRequired = true, Type = type text];
shared DaysBack = 3 meta [IsParameterQuery = true, IsParameterQueryRequired = true, Type = type number];
shared Coordinates = "40.7128,-74.0060" meta [IsParameterQuery = true, IsParameterQueryRequired = true, Type = type text];
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "OpenAQ_Measurements_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "location_id", DestinationColumnName = "location_id"], [SourceColumnName = "location_name", DestinationColumnName = "location_name"], [SourceColumnName = "locality", DestinationColumnName = "locality"], [SourceColumnName = "country_code", DestinationColumnName = "country_code"], [SourceColumnName = "timezone", DestinationColumnName = "timezone"], [SourceColumnName = "latitude", DestinationColumnName = "latitude"], [SourceColumnName = "longitude", DestinationColumnName = "longitude"], [SourceColumnName = "sensor_id", DestinationColumnName = "sensor_id"], [SourceColumnName = "parameter", DestinationColumnName = "parameter"], [SourceColumnName = "units", DestinationColumnName = "units"], [SourceColumnName = "value", DestinationColumnName = "value"], [SourceColumnName = "period_label", DestinationColumnName = "period_label"], [SourceColumnName = "datetime_from_utc", DestinationColumnName = "datetime_from_utc"], [SourceColumnName = "datetime_from_local", DestinationColumnName = "datetime_from_local"], [SourceColumnName = "datetime_to_utc", DestinationColumnName = "datetime_to_utc"], [SourceColumnName = "summary_min", DestinationColumnName = "summary_min"], [SourceColumnName = "summary_max", DestinationColumnName = "summary_max"], [SourceColumnName = "summary_avg", DestinationColumnName = "summary_avg"], [SourceColumnName = "summary_sd", DestinationColumnName = "summary_sd"], [SourceColumnName = "coverage_percent", DestinationColumnName = "coverage_percent"], [SourceColumnName = "_source_file", DestinationColumnName = "_source_file"], [SourceColumnName = "_source", DestinationColumnName = "_source"], [SourceColumnName = "_batch_id", DestinationColumnName = "_batch_id"], [SourceColumnName = "_source_period", DestinationColumnName = "_source_period"], [SourceColumnName = "_ingested_at", DestinationColumnName = "_ingested_at"]}], DynamicSchema = false, UpdateMethod = [Kind = "Append"], TypeSettings = [Kind = "Table"]]]}]
shared OpenAQ_Measurements = let
  SourceUrl = "https://api.openaq.org/v3",
  Headers = [#"X-API-Key" = OpenAQApiKey, Accept = "application/json"],
  // one page of results (max 1000 per page)
  // OpenAQ v3 allows 60 requests/minute: space calls ~1.1 s apart to avoid HTTP 429 (throttled refresh)
  GetPage = (relativePath as text, query as record, page as number) as list =>
    Function.InvokeAfter(() => Json.Document(Web.Contents(SourceUrl, [RelativePath = relativePath,
      Query = query & [limit = "1000", page = Text.From(page)], Headers = Headers,
      ManualStatusHandling = {404}]))[results], #duration(0, 0, 0, 1.1)),
  // follow pagination until a page returns fewer than 1000 rows
  GetAll = (relativePath as text, query as record) as list =>
    List.Combine(List.Generate(
      () => [page = 1, rows = GetPage(relativePath, query, 1)],
      each [rows] <> null,
      each if List.Count([rows]) < 1000 then [page = [page] + 1, rows = null]
           else [page = [page] + 1, rows = GetPage(relativePath, query, [page] + 1)],
      each [rows])),
  DateFrom = Date.ToText(Date.AddDays(DateTime.Date(DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow())), -DaysBack), "yyyy-MM-dd") & "T00:00:00Z",
  DateTo = Date.ToText(Date.AddDays(DateTime.Date(DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow())), 1), "yyyy-MM-dd") & "T00:00:00Z",
  Locations = GetAll("locations", [coordinates = Coordinates, radius = "25000"]),
  Sensors = List.Combine(List.Transform(Locations, (loc) =>
    List.Transform(List.Select(loc[sensors], each List.Contains({"pm25", "no2", "o3"}, [parameter][name])),
      (s) => [loc = loc, sensor = s]))),
  Rows = List.Combine(List.Transform(Sensors, (x) =>
    List.Transform(GetAll("sensors/" & Text.From(x[sensor][id]) & "/hours", [datetime_from = DateFrom, datetime_to = DateTo]),
      (m) => [
        location_id = x[loc][id], location_name = x[loc][name], locality = x[loc][locality],
        country_code = x[loc][country][code], timezone = x[loc][timezone],
        latitude = x[loc][coordinates][latitude], longitude = x[loc][coordinates][longitude],
        sensor_id = x[sensor][id], parameter = x[sensor][parameter][name], units = x[sensor][parameter][units],
        value = m[value], period_label = m[period][label],
        datetime_from_utc = m[period][datetimeFrom][utc], datetime_from_local = m[period][datetimeFrom][local],
        datetime_to_utc = m[period][datetimeTo][utc],
        summary_min = m[summary]?[min]?, summary_max = m[summary]?[max]?, summary_avg = m[summary]?[avg]?,
        summary_sd = m[summary]?[sd]?, coverage_percent = m[coverage]?[percentComplete]?]))),
  Shaped = Table.FromRecords(Rows),
  BatchId = "dataflow_" & DateTime.ToText(DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()), "yyyyMMddTHHmmss"),
  WithLineage = Table.AddColumn(Table.AddColumn(Table.AddColumn(Table.AddColumn(Table.AddColumn(Shaped,
      "_source_file", each SourceUrl, type text),
      "_source", each "openaq_air_quality", type text),
      "_batch_id", each BatchId, type text),
      "_source_period", each null, type text),
      "_ingested_at", each DateTimeZone.RemoveZone(DateTimeZone.FixedUtcNow()), type datetime),
  Typed = Table.TransformColumnTypes(WithLineage, {{"location_id", Int64.Type}, {"location_name", type text}, {"locality", type text}, {"country_code", type text}, {"timezone", type text}, {"latitude", type number}, {"longitude", type number}, {"sensor_id", Int64.Type}, {"parameter", type text}, {"units", type text}, {"value", type number}, {"period_label", type text}, {"datetime_from_utc", type text}, {"datetime_from_local", type text}, {"datetime_to_utc", type text}, {"summary_min", type number}, {"summary_max", type number}, {"summary_avg", type number}, {"summary_sd", type number}, {"coverage_percent", type number}, {"_source_file", type text}, {"_source", type text}, {"_batch_id", type text}, {"_source_period", type text}, {"_ingested_at", type datetime}}),
  Result = Table.SelectColumns(Typed, {"location_id", "location_name", "locality", "country_code", "timezone", "latitude", "longitude", "sensor_id", "parameter", "units", "value", "period_label", "datetime_from_utc", "datetime_from_local", "datetime_to_utc", "summary_min", "summary_max", "summary_avg", "summary_sd", "coverage_percent", "_source_file", "_source", "_batch_id", "_source_period", "_ingested_at"})
in
  Result;
shared OpenAQ_Measurements_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "00000000-0000-0000-0000-000000000000"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "0952ccf9-ee65-5bf1-acbf-f2dfe289a856"]}[Data],
  TableNavigation = Navigation_2{[Id = "openaq_measurements_raw", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
