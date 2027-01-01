# SQL transform

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `Sql` for a projection and optional predicate over each incoming row. The engine compiles the expression
once and forwards the original change kind with every matching row.

```hocon
source {
  FakeSource {
    plugin_output = items
    schema.fields { item = string, price = "decimal(12,2)", quantity = int }
    rows = [
      { fields = ["notebook", "4.25", 3] }
      { fields = ["pencil", "1.50", 0] }
    ]
  }
}
transform {
  Sql {
    plugin_input = items
    query = """
      SELECT UPPER(item) AS product, price * quantity AS total
      FROM items
      WHERE quantity > 0
    """
  }
}
sink { Console {} }
```

The result is `{"product":"NOTEBOOK","total":"12.75"}`. Match the table in `FROM` to the upstream dataset.
For implicit unnamed inputs, choose a table identifier in the query. Qualify a column with the table or its
alias. Use dot notation for nested fields. Quote identifiers with double quotes or backticks, and use single
quotes for string literals. Double an embedded single quote.

## Expressions

| Purpose                  | Operations                                                                                                                             |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- |
| Projection               | `*`, column names, aliases, literals, nested fields, parentheses, simple and searched `CASE`                                           |
| Predicates               | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `IS [NOT] NULL`, `IS [NOT] TRUE`, `IS [NOT] FALSE`, `IN`, `LIKE`, `BETWEEN`, `AND`, `OR`, `NOT` |
| Arithmetic               | `+`, `-`, `*`, `/`, `%`, `ABS`, `CEIL`, `CEILING`, `FLOOR`, `ROUND`                                                                    |
| Text                     | `                                                                                                                                      |     | `, `CONCAT`, `UPPER`, `LOWER`, `TRIM`, `LTRIM`, `RTRIM`, `LENGTH`, `CHAR_LENGTH`, `SUBSTR`, `SUBSTRING`, `REPLACE` |
| Conversion and selection | `CAST`, `IF`, `IFNULL`, `NULLIF`, `COALESCE`                                                                                           |

The predicate keeps rows evaluating to true. Comparisons involving null yield unknown. Use `IS NULL` to
select missing values. `CONCAT` treats a null argument as empty text. Length counts UTF-16 units.

Integer division truncates toward zero. For fractional results, declare a floating column or use
`CAST(quantity AS DOUBLE) / 2`. Quote large decimal constants before casting them, as in
`CAST('123456789012345678.99' AS DECIMAL(38,2))`. Decimal arithmetic keeps fixed scale. Casting text to a
smaller scale rounds toward positive infinity, and casting a floating value rounds half up.

`COALESCE`, `IFNULL`, `IF` and `CASE` choose a common numeric type across their result branches. For
example, with an integer `quantity` and a double `estimate`, `COALESCE(quantity, estimate) / 2` returns
`2.5` when either column supplies `5`. Later SQL transforms use the same type, and each row evaluates only
the branches needed to choose its value.

Decimal and integer branches retain the largest declared scale. The selected value must fit 38 digits
including that scale. When a choice combines floating and decimal values, it keeps floating numbers and
exact decimal strings in their original forms and compares both numerically.

Apache SeaTunnel 3.1.0 uses the first argument's type for these mixed numeric `COALESCE` and `IFNULL`
expressions. To choose a specific result type in TypeScript, use an explicit cast such as
`CAST(COALESCE(quantity, estimate) AS INT) / 2`.

The runner uses a single local evaluator for the `ZETA` and `INTERNAL` option names. It accepts one
row-level `SELECT` per transform. Use a [Jdbc source query](jdbc.md) for SQLite joins, grouping and
ordering. See the [Apache SeaTunnel SQL transform](https://seatunnel.apache.org/docs/3.1.0/transforms/sql/)
for the upstream model.
