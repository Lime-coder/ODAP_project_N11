// =============================================================================
// ODAP Project N11 (TV3) — Power Query M Scripts for Power BI Desktop
// Usage: In Power BI Desktop -> Home -> Transform Data -> New Source -> Blank Query
//        -> Advanced Editor -> paste each query below.
//
// IMPORTANT:
//   1. Create a Text Parameter named `ProjectRoot` set to your local repo path, e.g.:
//      C:\Private\2026\HKI - 4th Year\PTXLDLTT\TH\ODAP_project_N11
//   2. `merchant_name` and `mcc` MUST remain `type text` so 19-digit merchant IDs
//      do not lose precision due to IEEE-754 floating-point rounding!
// =============================================================================


// -----------------------------------------------------------------------------
// QUERY 1: dim_mcc (94 MCC codes -> Vietnamese & English Category Names)
// -----------------------------------------------------------------------------
/*
let
    FilePath = ProjectRoot & "\src\tv3_airflow_powerbi\powerbi\mcc_mapping.csv",
    Source = Csv.Document(File.Contents(FilePath), [Delimiter=",", Columns=4, Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),
    Typed = Table.TransformColumnTypes(
        PromotedHeaders,
        {
            {"mcc", type text},
            {"category_vi", type text},
            {"category_group_vi", type text},
            {"category_en", type text}
        }
    ),
    AddedDisplay = Table.AddColumn(
        Typed,
        "mcc_display",
        each [mcc] & " - " & [category_vi],
        type text
    )
in
    AddedDisplay
*/


// -----------------------------------------------------------------------------
// QUERY 2: valid_transactions (Reads ./data/exports/valid_transactions.csv,
//          auto-falls back to ./data/exports/samples/sample_valid_transactions.csv)
// -----------------------------------------------------------------------------
/*
let
    LivePath = ProjectRoot & "\data\exports\valid_transactions.csv",
    SamplePath = ProjectRoot & "\data\exports\samples\sample_valid_transactions.csv",
    RawContent = try File.Contents(LivePath) otherwise File.Contents(SamplePath),
    Source = Csv.Document(RawContent, [Delimiter=",", Columns=8, Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),
    TypedDates = Table.TransformColumnTypes(
        PromotedHeaders,
        {
            {"transaction_date", type date},
            {"transaction_time", type time}
        },
        "vi-VN"
    ),
    TypedNumbers = Table.TransformColumnTypes(
        TypedDates,
        {
            {"credit_card", type text},
            {"merchant_name", type text},
            {"merchant_city", type text},
            {"amount_usd", type number},
            {"exchange_rate", type number},
            {"amount_vnd", type number}
        },
        "en-US"
    ),
    AddedMerchantShort = Table.AddColumn(
        TypedNumbers,
        "merchant_short_id",
        each "M#" & Text.End([merchant_name], 6),
        type text
    )
in
    AddedMerchantShort
*/


// -----------------------------------------------------------------------------
// QUERY 3: daily_merchant_summary (Pre-aggregated Gold table from Airflow Task 3)
// -----------------------------------------------------------------------------
/*
let
    LivePath = ProjectRoot & "\data\exports\daily_merchant_summary.csv",
    SummaryFromLive =
        let
            Source = Csv.Document(File.Contents(LivePath), [Delimiter=",", Columns=9, Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
            PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),
            TypedDates = Table.TransformColumnTypes(PromotedHeaders, {{"transaction_date", type date}}, "vi-VN"),
            TypedNumbers = Table.TransformColumnTypes(
                TypedDates,
                {
                    {"year", Int64.Type},
                    {"month", Int64.Type},
                    {"day", Int64.Type},
                    {"merchant_name", type text},
                    {"merchant_city", type text},
                    {"transaction_count", Int64.Type},
                    {"total_amount_usd", type number},
                    {"total_amount_vnd", type number}
                },
                "en-US"
            )
        in
            TypedNumbers,
    SummaryFallback =
        let
            Grouped = Table.Group(
                valid_transactions,
                {"transaction_date", "merchant_name", "merchant_city"},
                {
                    {"transaction_count", each Table.RowCount(_), Int64.Type},
                    {"total_amount_usd", each Number.Round(List.Sum([amount_usd]), 2), type number},
                    {"total_amount_vnd", each Number.Round(List.Sum([amount_vnd]), 2), type number}
                }
            ),
            WithYear = Table.AddColumn(Grouped, "year", each Date.Year([transaction_date]), Int64.Type),
            WithMonth = Table.AddColumn(WithYear, "month", each Date.Month([transaction_date]), Int64.Type),
            WithDay = Table.AddColumn(WithMonth, "day", each Date.Day([transaction_date]), Int64.Type),
            Reordered = Table.SelectColumns(
                WithDay,
                {"transaction_date", "year", "month", "day", "merchant_name", "merchant_city", "transaction_count", "total_amount_usd", "total_amount_vnd"}
            )
        in
            Reordered,
    BaseTable = try SummaryFromLive otherwise SummaryFallback,
    AddedMerchantShort = Table.AddColumn(
        BaseTable,
        "merchant_short_id",
        each "M#" & Text.End([merchant_name], 6),
        type text
    )
in
    AddedMerchantShort
*/


// -----------------------------------------------------------------------------
// QUERY 4: analytics_transactions (Full 22-column dataset for 10 Questions (*)
//          + Time-gap calculation per card_id for Question #5)
// -----------------------------------------------------------------------------
/*
let
    LivePath = ProjectRoot & "\data\exports\analytics_transactions.csv",
    SamplePath = ProjectRoot & "\data\exports\samples\sample_analytics_transactions.csv",
    RawContent = try File.Contents(LivePath) otherwise File.Contents(SamplePath),
    Source = Csv.Document(RawContent, [Delimiter=",", Columns=22, Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),
    TypedDates = Table.TransformColumnTypes(
        PromotedHeaders,
        {
            {"transaction_date", type date},
            {"transaction_time", type time}
        },
        "vi-VN"
    ),
    TypedNumbers = Table.TransformColumnTypes(
        TypedDates,
        {
            {"credit_card", type text},
            {"merchant_name", type text},
            {"merchant_city", type text},
            {"amount_usd", type number},
            {"exchange_rate", type number},
            {"amount_vnd", type number},
            {"user_id", Int64.Type},
            {"card_id", Int64.Type},
            {"year", Int64.Type},
            {"month", Int64.Type},
            {"day", Int64.Type},
            {"hour", Int64.Type},
            {"day_of_week", type text},
            {"is_weekend", Int64.Type},
            {"use_chip", type text},
            {"merchant_state", type text},
            {"mcc", type text},
            {"errors", type text},
            {"has_error", Int64.Type},
            {"is_fraud", type text}
        },
        "en-US"
    ),
    AddedDateTime = Table.AddColumn(
        TypedNumbers,
        "transaction_datetime",
        each #datetime(
            Date.Year([transaction_date]),
            Date.Month([transaction_date]),
            Date.Day([transaction_date]),
            Time.Hour([transaction_time]),
            Time.Minute([transaction_time]),
            Time.Second([transaction_time])
        ),
        type datetime
    ),
    AddedDayType = Table.AddColumn(
        AddedDateTime,
        "day_type_vi",
        each if [is_weekend] = 1 then "Cuối tuần (T7-CN)" else "Ngày thường (T2-T6)",
        type text
    ),
    AddedValueBand = Table.AddColumn(
        AddedDayType,
        "value_band",
        each
            if [amount_usd] < 0 then "Hoàn tiền (< $0)"
            else if [amount_usd] < 50 then "Nhỏ ($0 - $49)"
            else if [amount_usd] < 200 then "Trung bình ($50 - $199)"
            else if [amount_usd] < 500 then "Khá lớn ($200 - $499)"
            else "Giá trị lớn (>= $500)",
        type text
    ),
    // Sort by (user_id, card_id, transaction_datetime) to compute consecutive time gap (Question #5)
    Sorted = Table.Sort(
        AddedValueBand,
        {{"user_id", Order.Ascending}, {"card_id", Order.Ascending}, {"transaction_datetime", Order.Ascending}}
    ),
    GroupedByCard = Table.Group(
        Sorted,
        {"user_id", "card_id"},
        {
            {
                "RowsWithGap",
                (tbl as table) as table =>
                    let
                        SortedGroup = Table.Sort(tbl, {{"transaction_datetime", Order.Ascending}}),
                        Indexed = Table.AddIndexColumn(SortedGroup, "_idx", 0, 1, Int64.Type),
                        ShiftedDT = {null} & List.RemoveLastN(Indexed[transaction_datetime], 1),
                        ShiftedCity = {null} & List.RemoveLastN(Indexed[merchant_city], 1),
                        ColumnsList = Table.ToColumns(Indexed) & {ShiftedDT, ShiftedCity},
                        ColumnNames = Table.ColumnNames(Indexed) & {"prev_datetime", "prev_city"},
                        Combined = Table.FromColumns(ColumnsList, ColumnNames),
                        WithDiff = Table.AddColumn(
                            Combined,
                            "minutes_since_prev_tx",
                            each if [prev_datetime] = null then null else Duration.TotalMinutes([transaction_datetime] - [prev_datetime]),
                            type number
                        ),
                        Cleaned = Table.RemoveColumns(WithDiff, {"_idx", "prev_datetime"})
                    in
                        Cleaned,
                type table
            }
        }
    ),
    Expanded = Table.ExpandTableColumn(
        GroupedByCard,
        "RowsWithGap",
        List.RemoveItems(Table.ColumnNames(Sorted), {"user_id", "card_id"}) & {"prev_city", "minutes_since_prev_tx"}
    ),
    AddedMerchantShort = Table.AddColumn(
        Expanded,
        "merchant_short_id",
        each "M#" & Text.End([merchant_name], 6),
        type text
    ),
    // CRITICAL: Re-apply explicit column types after Table.Group / Table.ExpandTableColumn
    // because Table.FromColumns + Table.ExpandTableColumn resets expanded columns to `type any` (ABC123),
    // which otherwise causes Power BI Data Model to load Dates & Numbers as Text!
    FinalTyped = Table.TransformColumnTypes(
        AddedMerchantShort,
        {
            {"credit_card", type text},
            {"transaction_date", type date},
            {"transaction_time", type time},
            {"merchant_name", type text},
            {"merchant_short_id", type text},
            {"merchant_city", type text},
            {"amount_usd", type number},
            {"exchange_rate", type number},
            {"amount_vnd", type number},
            {"user_id", Int64.Type},
            {"card_id", Int64.Type},
            {"year", Int64.Type},
            {"month", Int64.Type},
            {"day", Int64.Type},
            {"hour", Int64.Type},
            {"day_of_week", type text},
            {"is_weekend", Int64.Type},
            {"use_chip", type text},
            {"merchant_state", type text},
            {"mcc", type text},
            {"errors", type text},
            {"has_error", Int64.Type},
            {"is_fraud", type text},
            {"transaction_datetime", type datetime},
            {"day_type_vi", type text},
            {"value_band", type text},
            {"prev_city", type text},
            {"minutes_since_prev_tx", type number}
        }
    )
in
    FinalTyped
*/
