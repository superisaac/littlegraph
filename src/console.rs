use std::collections::BTreeMap;

use rustyline::error::ReadlineError;
use rustyline::DefaultEditor;

use crate::{Error, Graph, Params, QueryResult, Result, Value};

pub fn is_complete_statement(input: &str) -> bool {
    input.trim_end().ends_with(';')
}

pub fn strip_statement_terminator(input: &str) -> &str {
    input
        .trim_end()
        .strip_suffix(';')
        .unwrap_or(input.trim_end())
        .trim_end()
}

pub fn format_query_result(result: &QueryResult) -> String {
    let rows = result
        .rows
        .iter()
        .map(|record| record.values.iter().map(format_value).collect::<Vec<_>>())
        .collect::<Vec<_>>();

    let mut widths = result
        .columns
        .iter()
        .map(|column| column.len())
        .collect::<Vec<_>>();
    for row in &rows {
        for (index, value) in row.iter().enumerate() {
            if let Some(width) = widths.get_mut(index) {
                *width = (*width).max(value.len());
            }
        }
    }

    let separator = table_separator(&widths);
    let mut output = String::new();
    output.push_str(&separator);
    output.push('\n');
    output.push_str(&table_row(&result.columns, &widths));
    output.push('\n');
    output.push_str(&separator);
    for row in &rows {
        output.push('\n');
        output.push_str(&table_row(row, &widths));
    }
    output.push('\n');
    output.push_str(&separator);
    output.push('\n');
    output.push_str(&format!("({} rows)", result.rows.len()));
    output
}

pub fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Boolean(value) => value.to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::String(value) => serde_json::to_string(value).expect("serialize string"),
        Value::List(values) => {
            let values = values
                .iter()
                .map(format_value)
                .collect::<Vec<_>>()
                .join(", ");
            format!("[{values}]")
        }
        Value::Map(values) => format_map(values),
        Value::Node(node) => {
            let mut properties = node.properties.clone();
            properties.insert("id".to_string(), Value::String(node.id.clone()));
            let labels = node
                .labels
                .iter()
                .map(|label| format!(":{label}"))
                .collect::<String>();
            format!("({labels} {})", format_map(&properties))
        }
        Value::Relationship(relationship) => {
            let mut properties = relationship.properties.clone();
            properties.insert("end".to_string(), Value::String(relationship.end.clone()));
            properties.insert("id".to_string(), Value::String(relationship.id.clone()));
            properties.insert(
                "start".to_string(),
                Value::String(relationship.start.clone()),
            );
            format!("[:{} {}]", relationship.r#type, format_map(&properties))
        }
        Value::Path(path) => {
            let mut parts = Vec::new();
            for index in 0..path.nodes.len() {
                parts.push(format_value(&Value::Node(path.nodes[index].clone())));
                if let Some(relationship) = path.relationships.get(index) {
                    parts.push(format_value(&Value::Relationship(relationship.clone())));
                }
            }
            parts.join("-")
        }
    }
}

pub fn run_repl(graph: &mut Graph) -> Result<()> {
    let mut editor = DefaultEditor::new().map_err(|error| Error::Console(error.to_string()))?;
    let mut buffer = String::new();

    loop {
        let prompt = if buffer.is_empty() {
            "littlegraph> "
        } else {
            "        -> "
        };

        match editor.readline(prompt) {
            Ok(line) => {
                let trimmed = line.trim();
                if buffer.is_empty() && matches!(trimmed, ".quit" | ".exit") {
                    break;
                }
                if trimmed.is_empty() && buffer.is_empty() {
                    continue;
                }

                if !buffer.is_empty() {
                    buffer.push('\n');
                }
                buffer.push_str(&line);

                if is_complete_statement(&buffer) {
                    let statement = strip_statement_terminator(&buffer);
                    let _ = editor.add_history_entry(statement);
                    match graph.query(statement, Params::new()) {
                        Ok(result) => println!("{}", format_query_result(&result)),
                        Err(error) => eprintln!("error: {error}"),
                    }
                    buffer.clear();
                }
            }
            Err(ReadlineError::Interrupted) | Err(ReadlineError::Eof) => break,
            Err(error) => return Err(Error::Console(error.to_string())),
        }
    }

    Ok(())
}

fn table_separator(widths: &[usize]) -> String {
    let mut separator = String::new();
    separator.push('+');
    for width in widths {
        separator.push_str(&"-".repeat(*width + 2));
        separator.push('+');
    }
    separator
}

fn table_row(values: &[String], widths: &[usize]) -> String {
    let mut row = String::new();
    row.push('|');
    for (value, width) in values.iter().zip(widths) {
        row.push(' ');
        row.push_str(value);
        row.push_str(&" ".repeat(width - value.len() + 1));
        row.push('|');
    }
    row
}

fn format_map(values: &BTreeMap<String, Value>) -> String {
    let values = values
        .iter()
        .map(|(key, value)| format!("{key}: {}", format_value(value)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{{{values}}}")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::{NodeValue, QueryResult, Record, RelationshipValue, Value};

    #[test]
    fn detects_semicolon_terminated_statements() {
        assert!(!super::is_complete_statement(""));
        assert!(!super::is_complete_statement("MATCH (n) RETURN n"));
        assert!(super::is_complete_statement("MATCH (n) RETURN n;"));
        assert!(super::is_complete_statement("MATCH (n)\nRETURN n;  "));
    }

    #[test]
    fn strips_trailing_statement_terminator() {
        assert_eq!(
            super::strip_statement_terminator("MATCH (n) RETURN n;  "),
            "MATCH (n) RETURN n"
        );
        assert_eq!(
            super::strip_statement_terminator("MATCH (n)\nRETURN n;"),
            "MATCH (n)\nRETURN n"
        );
    }

    #[test]
    fn formats_query_results_as_table() {
        let result = QueryResult {
            columns: vec!["name".to_string(), "age".to_string()],
            rows: vec![
                Record {
                    values: vec![Value::String("Alice".to_string()), Value::Integer(30)],
                },
                Record {
                    values: vec![Value::String("Bob".to_string()), Value::Null],
                },
            ],
        };

        assert_eq!(
            super::format_query_result(&result),
            concat!(
                "+---------+------+\n",
                "| name    | age  |\n",
                "+---------+------+\n",
                "| \"Alice\" | 30   |\n",
                "| \"Bob\"   | null |\n",
                "+---------+------+\n",
                "(2 rows)"
            )
        );
    }

    #[test]
    fn formats_graph_values_compactly() {
        let node = Value::Node(NodeValue::new(
            "alice".to_string(),
            vec!["Person".to_string()],
            BTreeMap::from([
                ("active".to_string(), Value::Boolean(true)),
                ("name".to_string(), Value::String("Alice".to_string())),
            ]),
        ));
        let relationship = Value::Relationship(RelationshipValue::new(
            "knows-1".to_string(),
            "alice".to_string(),
            "bob".to_string(),
            "KNOWS".to_string(),
            BTreeMap::from([("since".to_string(), Value::Integer(2020))]),
        ));

        assert_eq!(
            super::format_value(&node),
            "(:Person {active: true, id: \"alice\", name: \"Alice\"})"
        );
        assert_eq!(
            super::format_value(&relationship),
            "[:KNOWS {end: \"bob\", id: \"knows-1\", since: 2020, start: \"alice\"}]"
        );
    }
}
