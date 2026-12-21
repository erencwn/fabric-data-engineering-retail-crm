[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "bronze_DimPaymentMethod_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared bronze_DimPaymentMethod = let
  Source = Lakehouse.Contents([HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "ad00ed1f-0c19-4eeb-906e-1aed8ef70df5"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "2a81d452-6814-4448-b3fe-fa2dfe0b68cc"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "Files", ItemKind = "Folder"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "DimPaymentMethod.csv"]}[Content],
  #"Imported CSV" = Csv.Document(#"Navigation 4", [Delimiter = ",", Columns = 5, Encoding = 65001, QuoteStyle = QuoteStyle.None]),
  #"Promoted headers" = Table.PromoteHeaders(#"Imported CSV", [PromoteAllScalars = true]),
  #"Changed column type" = Table.TransformColumnTypes(#"Promoted headers", {{"PaymentMethodID", Int64.Type}, {"PaymentCode", type text}, {"PaymentMethodName", type text}, {"PaymentGroup", type text}, {"IsElectronic", Int64.Type}})
in
  #"Changed column type";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Bronze_DimSalesChannel_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared bronze_DimSalesChannel = let
  Source = Lakehouse.Contents([HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "ad00ed1f-0c19-4eeb-906e-1aed8ef70df5"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "2a81d452-6814-4448-b3fe-fa2dfe0b68cc"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "Files", ItemKind = "Folder"]}[Data],
  #"Navigation 4" = #"Navigation 3"{[Name = "DimSalesChannel.xlsx"]}[Content],
  #"Imported Excel workbook" = Excel.Workbook(#"Navigation 4", null, true),
  Navigation = #"Imported Excel workbook"{[Item = "DimSalesChannelTable", Kind = "Table"]}[Data],
  #"Changed column type" = Table.TransformColumnTypes(Navigation, {{"SalesChannelID", Int64.Type}, {"ChannelCode", type text}, {"ChannelName", type text}, {"ChannelGroup", type text}, {"IsDigital", Int64.Type}})
in
  #"Changed column type";
shared Bronze_DimSalesChannel_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "ad00ed1f-0c19-4eeb-906e-1aed8ef70df5"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "2a81d452-6814-4448-b3fe-fa2dfe0b68cc"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "Bronze_DimSalesChannel", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
shared bronze_DimPaymentMethod_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "ad00ed1f-0c19-4eeb-906e-1aed8ef70df5"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "2a81d452-6814-4448-b3fe-fa2dfe0b68cc"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "bronze_DimPaymentMethod", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
