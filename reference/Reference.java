import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.*;
import org.apache.seatunnel.api.table.type.*;
import org.apache.seatunnel.api.transform.*;
import org.apache.seatunnel.transform.sql.SQLTransform;
import org.apache.seatunnel.transform.copy.*;
import org.apache.seatunnel.transform.fieldmapper.*;
import org.apache.seatunnel.transform.filter.FilterFieldTransform;
import org.apache.seatunnel.transform.filterrowkind.FilterRowKindTransform;
import org.apache.seatunnel.transform.jsonpath.*;
import org.apache.seatunnel.transform.regexextract.*;
import org.apache.seatunnel.transform.rename.*;
import org.apache.seatunnel.transform.replace.ReplaceTransform;
import org.apache.seatunnel.transform.rowkind.RowKindExtractorTransform;
import org.apache.seatunnel.transform.split.*;
import org.apache.seatunnel.transform.validator.DataValidatorTransform;

class Reference {
    record Step(String name, Map<String, Object> options) {}
    record Input(RowKind kind, Object[] values) {}
    record Fixture(List<Step> steps, List<Input> rows) {}

    static SeaTunnelTransform<SeaTunnelRow> create(Step step, CatalogTable table) {
        var config = ReadonlyConfig.fromMap(step.options());
        return switch (step.name()) {
            case "Sql" -> new SQLTransform(config, table);
            case "Copy" -> new CopyFieldTransform(CopyTransformConfig.of(config), table);
            case "FieldMapper" -> new FieldMapperTransform(FieldMapperTransformConfig.of(config), table);
            case "FieldRename" -> new FieldRenameTransform(FieldRenameConfig.of(config), table);
            case "Filter" -> new FilterFieldTransform(config, table);
            case "Replace" -> new ReplaceTransform(config, table);
            case "Split" -> new SplitTransform(SplitTransformConfig.of(config), table);
            case "RegexExtract" -> new RegexExtractTransform(RegexExtractTransformConfig.of(config), table);
            case "FilterRowKind" -> new FilterRowKindTransform(config, table);
            case "RowKindExtractor" -> new RowKindExtractorTransform(config, table);
            case "JsonPath" -> new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
            case "DataValidator" -> new DataValidatorTransform(config, table);
            default -> throw new IllegalArgumentException(step.name());
        };
    }

    static SeaTunnelRow apply(SeaTunnelTransform<SeaTunnelRow> transform, SeaTunnelRow row) {
        if (transform instanceof SeaTunnelFlatMapTransform<SeaTunnelRow> flat) {
            var rows = flat.flatMap(row);
            if (rows == null || rows.isEmpty()) return null;
            if (rows.size() != 1) throw new IllegalStateException("Expected a scalar query");
            return rows.get(0);
        }
        return ((SeaTunnelMapTransform<SeaTunnelRow>) transform).map(row);
    }

    public static void main(String[] args) throws Exception {
        var json = new ObjectMapper();
        var fixture = json.readValue(System.in, Fixture.class);
        var schema = TableSchema.builder()
            .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 10L, false, null, ""))
            .column(PhysicalColumn.of("name", BasicType.STRING_TYPE, 100L, true, null, ""))
            .column(PhysicalColumn.of("data", BasicType.STRING_TYPE, 200L, true, null, ""))
            .build();
        var table = CatalogTable.of(TableIdentifier.of("local", "demo", "contacts"), schema, Map.of(), List.of(), "");
        for (var step : fixture.steps()) {
            var transform = create(step, table);
            transform.open();
            try {
                var columns = transform.getProducedCatalogTable().getTableSchema().getFieldNames();
                var output = new ArrayList<Object>();
                for (var input : fixture.rows()) {
                    var row = new SeaTunnelRow(input.values().clone());
                    row.setRowKind(input.kind());
                    row.setTableId(table.getTablePath().toString());
                    var result = apply(transform, row);
                    output.add(result == null ? null : List.of(result.getRowKind(), columns, result.getFields()));
                }
                System.out.println("TRACE " + json.writeValueAsString(output));
            } finally {
                transform.close();
            }
        }
    }
}
