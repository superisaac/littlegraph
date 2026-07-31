use std::env;
use std::fs;
use std::io::{self, Read};
use std::path::PathBuf;
use std::process::ExitCode;

use littlegraph_core::{Error, Graph, Neo4jStorage, Params, Result, TransactionErrorKind};

use crate::shell::{parse_shell_command, ShellCommand};

mod console;
mod shell;

const USAGE: &str = "usage:\n  littlegraph repl <neo4j-database-dir>\n  littlegraph load <neo4j-database-dir> [<cypher-file|->]";

#[derive(Clone, Debug, PartialEq, Eq)]
enum CliCommand {
    Repl {
        database_path: PathBuf,
    },
    Load {
        database_path: PathBuf,
        cypher_path: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ScriptItem {
    line: usize,
    kind: ScriptItemKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScriptItemKind {
    Query(String),
    Command(ShellCommand),
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<ExitCode> {
    let args = env::args().collect::<Vec<_>>();
    let Some(command) = cli_args(&args) else {
        eprintln!("{USAGE}");
        return Ok(ExitCode::FAILURE);
    };

    let database_path = match &command {
        CliCommand::Repl { database_path } | CliCommand::Load { database_path, .. } => {
            database_path
        }
    };
    if Neo4jStorage::initialize_if_empty(&database_path)? {
        eprintln!(
            "initialized empty Neo4j store at {}",
            database_path.display()
        );
    }
    let mut graph = Graph::open_neo4j_writable(&database_path)?;
    match command {
        CliCommand::Repl { .. } => console::run_repl(&mut graph)?,
        CliCommand::Load { cypher_path, .. } => {
            let (source, input) = read_cypher(cypher_path.as_ref())?;
            execute_cypher_script(&mut graph, &source, &input)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn cli_args(args: &[String]) -> Option<CliCommand> {
    match args {
        [_, command, database] if command == "repl" => Some(CliCommand::Repl {
            database_path: PathBuf::from(database),
        }),
        [_, command, database] if command == "load" => Some(CliCommand::Load {
            database_path: PathBuf::from(database),
            cypher_path: None,
        }),
        [_, command, database, cypher] if command == "load" => Some(CliCommand::Load {
            database_path: PathBuf::from(database),
            cypher_path: Some(PathBuf::from(cypher)),
        }),
        _ => None,
    }
}

fn read_cypher(path: Option<&PathBuf>) -> Result<(String, String)> {
    match path {
        Some(path) if path.as_os_str() != "-" => {
            Ok((path.display().to_string(), fs::read_to_string(path)?))
        }
        _ => {
            let mut input = String::new();
            io::stdin().lock().read_to_string(&mut input)?;
            Ok(("stdin".to_owned(), input))
        }
    }
}

fn execute_cypher_script(graph: &mut Graph, source: &str, input: &str) -> Result<()> {
    let items = parse_cypher_script(input);
    let mut item_index = 0;
    let mut query_number = 0;
    while item_index < items.len() {
        let item = &items[item_index];
        match &item.kind {
            ScriptItemKind::Query(query) => {
                query_number += 1;
                graph
                    .query(query, Params::new())
                    .map_err(|error| script_query_error(source, query_number, item.line, error))?;
                item_index += 1;
            }
            ScriptItemKind::Command(ShellCommand::Begin) => {
                item_index = execute_transaction_block(
                    graph,
                    source,
                    &items,
                    item_index,
                    &mut query_number,
                )?;
            }
            ScriptItemKind::Command(ShellCommand::Commit | ShellCommand::Rollback) => {
                return Err(script_command_error(
                    source,
                    item.line,
                    Error::Transaction(TransactionErrorKind::NotActive),
                ));
            }
            ScriptItemKind::Command(ShellCommand::Exit) => {
                return Err(Error::Execution(format!(
                    "{source} line {}: exit commands are not supported in scripts",
                    item.line
                )));
            }
        }
    }
    Ok(())
}

fn execute_transaction_block(
    graph: &mut Graph,
    source: &str,
    items: &[ScriptItem],
    begin_index: usize,
    query_number: &mut usize,
) -> Result<usize> {
    let begin_line = items[begin_index].line;
    let mut transaction = graph
        .transaction()
        .map_err(|error| script_command_error(source, begin_line, error))?;
    let mut item_index = begin_index + 1;
    while let Some(item) = items.get(item_index) {
        match &item.kind {
            ScriptItemKind::Query(query) => {
                *query_number += 1;
                transaction
                    .query(query, Params::new())
                    .map_err(|error| script_query_error(source, *query_number, item.line, error))?;
                item_index += 1;
            }
            ScriptItemKind::Command(ShellCommand::Begin) => {
                return Err(script_command_error(
                    source,
                    item.line,
                    Error::Transaction(TransactionErrorKind::AlreadyActive),
                ));
            }
            ScriptItemKind::Command(ShellCommand::Commit) => {
                transaction
                    .commit()
                    .map_err(|error| script_command_error(source, item.line, error))?;
                return Ok(item_index + 1);
            }
            ScriptItemKind::Command(ShellCommand::Rollback) => {
                transaction
                    .rollback()
                    .map_err(|error| script_command_error(source, item.line, error))?;
                return Ok(item_index + 1);
            }
            ScriptItemKind::Command(ShellCommand::Exit) => {
                return Err(Error::Execution(format!(
                    "{source} line {}: exit commands are not supported in scripts",
                    item.line
                )));
            }
        }
    }

    transaction
        .rollback()
        .map_err(|error| script_command_error(source, begin_line, error))?;
    Err(Error::Execution(format!(
        "{source} line {begin_line}: transaction reaches end of script without :commit or :rollback"
    )))
}

fn script_query_error(source: &str, number: usize, line: usize, error: Error) -> Error {
    Error::Execution(format!(
        "{source} statement {number} (line {line}): {error}"
    ))
}

fn script_command_error(source: &str, line: usize, error: Error) -> Error {
    Error::Execution(format!("{source} line {line}: {error}"))
}

fn parse_cypher_script(input: &str) -> Vec<ScriptItem> {
    let mut items = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut block_comment = false;
    let mut statement_line = 1;
    let mut has_query_content = false;

    for (line_index, line) in input.split_inclusive('\n').enumerate() {
        let line_number = line_index + 1;
        let directive = line.trim_end_matches(['\r', '\n']).trim();
        if quote.is_none() && !block_comment && !has_query_content {
            if let Some(command) = parse_shell_command(directive) {
                current.clear();
                items.push(ScriptItem {
                    line: line_number,
                    kind: ScriptItemKind::Command(command),
                });
                statement_line = line_number + 1;
                continue;
            }
        }

        let mut line_comment = false;
        let mut characters = line.chars().peekable();
        while let Some(character) = characters.next() {
            if line_comment {
                current.push(character);
                continue;
            }
            if block_comment {
                current.push(character);
                if character == '*' && characters.peek() == Some(&'/') {
                    current.push(characters.next().expect("peeked block comment terminator"));
                    block_comment = false;
                }
                continue;
            }
            if let Some(delimiter) = quote {
                current.push(character);
                if escaped {
                    escaped = false;
                } else if character == '\\' {
                    escaped = true;
                } else if character == delimiter {
                    if characters.peek() == Some(&delimiter) {
                        current.push(characters.next().expect("peeked escaped quote"));
                    } else {
                        quote = None;
                    }
                }
                continue;
            }

            match character {
                '\'' | '"' | '`' => {
                    if !has_query_content {
                        statement_line = line_number;
                        has_query_content = true;
                    }
                    quote = Some(character);
                    current.push(character);
                }
                '/' if characters.peek() == Some(&'/') => {
                    current.push(character);
                    current.push(characters.next().expect("peeked line comment marker"));
                    line_comment = true;
                }
                '/' if characters.peek() == Some(&'*') => {
                    current.push(character);
                    current.push(characters.next().expect("peeked block comment marker"));
                    block_comment = true;
                }
                ';' => {
                    if has_query_content {
                        items.push(ScriptItem {
                            line: statement_line,
                            kind: ScriptItemKind::Query(current.trim().to_owned()),
                        });
                    }
                    current.clear();
                    statement_line = line_number;
                    has_query_content = false;
                }
                _ if !character.is_whitespace() => {
                    if !has_query_content {
                        statement_line = line_number;
                        has_query_content = true;
                    }
                    current.push(character);
                }
                _ => current.push(character),
            }
        }
    }
    if has_query_content {
        items.push(ScriptItem {
            line: statement_line,
            kind: ScriptItemKind::Query(current.trim().to_owned()),
        });
    }
    items
}

#[cfg(test)]
mod tests {
    use littlegraph_core::{Graph, Neo4jStorage, Params, Value};

    fn query_texts(input: &str) -> Vec<String> {
        super::parse_cypher_script(input)
            .into_iter()
            .filter_map(|item| match item.kind {
                super::ScriptItemKind::Query(query) => Some(query),
                super::ScriptItemKind::Command(_) => None,
            })
            .collect()
    }

    #[test]
    fn resolves_repl_database_directory() {
        let args = super::cli_args(&[
            "littlegraph".to_string(),
            "repl".to_string(),
            "/data/graph".to_string(),
        ]);

        assert_eq!(
            args,
            Some(super::CliCommand::Repl {
                database_path: std::path::PathBuf::from("/data/graph")
            })
        );
    }

    #[test]
    fn resolves_load_from_stdin_or_file() {
        let stdin = super::cli_args(&[
            "littlegraph".to_string(),
            "load".to_string(),
            "/data/graph".to_string(),
        ]);
        assert_eq!(
            stdin,
            Some(super::CliCommand::Load {
                database_path: std::path::PathBuf::from("/data/graph"),
                cypher_path: None,
            })
        );

        let file = super::cli_args(&[
            "littlegraph".to_string(),
            "load".to_string(),
            "/data/graph".to_string(),
            "fixture.cypher".to_string(),
        ]);
        assert_eq!(
            file,
            Some(super::CliCommand::Load {
                database_path: std::path::PathBuf::from("/data/graph"),
                cypher_path: Some(std::path::PathBuf::from("fixture.cypher")),
            })
        );
    }

    #[test]
    fn rejects_invalid_arguments() {
        assert!(super::cli_args(&["littlegraph".to_string()]).is_none());
        assert!(super::cli_args(&[
            "littlegraph".to_string(),
            "repl".to_string(),
            "database-dir".to_string(),
            "extra".to_string(),
        ])
        .is_none());
    }

    #[test]
    fn splits_statements_without_splitting_quoted_semicolons() {
        assert_eq!(
            query_texts("CREATE ({text: 'a;b''c'}); CREATE ({name: `semi;colon`});"),
            ["CREATE ({text: 'a;b''c'})", "CREATE ({name: `semi;colon`})"]
        );
    }

    #[test]
    fn ignores_semicolons_inside_cypher_comments() {
        assert_eq!(
            query_texts("// first; node\nCREATE (a); /* second; node */ CREATE (b);"),
            [
                "// first; node\nCREATE (a)",
                "/* second; node */ CREATE (b)"
            ]
        );
    }

    #[test]
    fn executes_cypher_scripts_against_writable_storage() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        super::execute_cypher_script(
            &mut graph,
            "fixture.cyp",
            "CREATE (:Person {name: 'Alice;A'}); CREATE (:Person {name: 'Bob'});",
        )
        .unwrap();
        let result = graph
            .query(
                "MATCH (n:Person) RETURN n.name ORDER BY n.name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result
                .rows
                .into_iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::String("Alice;A".to_owned()),
                Value::String("Bob".to_owned())
            ]
        );

        let error = super::execute_cypher_script(
            &mut graph,
            "broken.cyp",
            "CREATE (:Person); definitely not Cypher;",
        )
        .unwrap_err();
        assert!(error.to_string().contains("broken.cyp statement 2"));
    }

    #[test]
    fn parses_line_transaction_directives_outside_queries_and_comments() {
        let items = super::parse_cypher_script(concat!(
            ":begin\r\n",
            "CREATE ({text: ':commit;'});\n",
            "// :rollback\n",
            "CREATE ({name: `:begin`});\n",
            ":commit\n",
        ));

        assert_eq!(items[0].line, 1);
        assert_eq!(
            items[0].kind,
            super::ScriptItemKind::Command(crate::shell::ShellCommand::Begin)
        );
        assert_eq!(items[1].line, 2);
        assert_eq!(
            items[1].kind,
            super::ScriptItemKind::Query("CREATE ({text: ':commit;'})".to_owned())
        );
        assert_eq!(items[2].line, 4);
        assert!(matches!(items[2].kind, super::ScriptItemKind::Query(_)));
        assert_eq!(items[3].line, 5);
        assert_eq!(
            items[3].kind,
            super::ScriptItemKind::Command(crate::shell::ShellCommand::Commit)
        );
    }

    #[test]
    fn recognizes_transaction_directive_after_comment_only_lines() {
        let items = super::parse_cypher_script(concat!(
            "// import users atomically\n",
            "/* the directive starts on the next line */\n",
            ":begin\n",
            "CREATE (:CommentedScript);\n",
            ":commit\n",
        ));

        assert_eq!(items.len(), 3);
        assert_eq!(items[0].line, 3);
        assert_eq!(
            items[0].kind,
            super::ScriptItemKind::Command(crate::shell::ShellCommand::Begin)
        );
        assert_eq!(items[1].line, 4);
        assert_eq!(items[2].line, 5);
        assert_eq!(
            items[2].kind,
            super::ScriptItemKind::Command(crate::shell::ShellCommand::Commit)
        );
    }

    #[test]
    fn script_transactions_commit_and_roll_back() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        super::execute_cypher_script(
            &mut graph,
            "transactions.cyp",
            concat!(
                ":begin\n",
                "CREATE (:ScriptNode {name: 'kept'});\n",
                ":commit\n",
                ":begin\n",
                "CREATE (:ScriptNode {name: 'discarded'});\n",
                ":rollback\n",
            ),
        )
        .unwrap();

        let result = graph
            .query("MATCH (n:ScriptNode) RETURN n.name", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::String("kept".to_owned())]);
    }

    #[test]
    fn script_transaction_errors_and_eof_roll_back() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let error = super::execute_cypher_script(
            &mut graph,
            "failed.cyp",
            ":begin\nCREATE (:FailedScript);\ndefinitely not Cypher;\n:commit\n",
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("failed.cyp statement 2 (line 3)"));
        assert!(graph
            .query("MATCH (n:FailedScript) RETURN n", Params::new())
            .unwrap()
            .rows
            .is_empty());

        let error =
            super::execute_cypher_script(&mut graph, "eof.cyp", ":begin\nCREATE (:EofScript);")
                .unwrap_err();
        assert!(error.to_string().contains("eof.cyp line 1"));
        assert!(error.to_string().contains("without :commit or :rollback"));
        assert!(graph
            .query("MATCH (n:EofScript) RETURN n", Params::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn script_rejects_invalid_transaction_command_order() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let error =
            super::execute_cypher_script(&mut graph, "commit.cyp", ":commit\n").unwrap_err();
        assert!(error.to_string().contains("no transaction is active"));

        let error =
            super::execute_cypher_script(&mut graph, "nested.cyp", ":begin\n:begin\n:rollback\n")
                .unwrap_err();
        assert!(error.to_string().contains("nested.cyp line 2"));
        assert!(error.to_string().contains("already active"));
    }
}
