use std::env;
use std::io::{self, IsTerminal, Read};
use std::path::PathBuf;
use std::process::ExitCode;

use littlegraph::{Error, Graph, Neo4jStorage, Params};

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> littlegraph::Result<ExitCode> {
    let args = env::args().collect::<Vec<_>>();
    let Some(database_path) = cli_args(&args) else {
        eprintln!("usage: littlegraph <neo4j-database-dir>");
        return Ok(ExitCode::FAILURE);
    };

    if Neo4jStorage::initialize_if_empty(&database_path)? {
        eprintln!(
            "initialized empty Neo4j store at {}",
            database_path.display()
        );
    }
    let mut graph = Graph::open_neo4j_writable(&database_path)?;
    let stdin = io::stdin();
    if stdin.is_terminal() {
        littlegraph::console::run_repl(&mut graph)?;
    } else {
        let mut input = String::new();
        stdin.lock().read_to_string(&mut input)?;
        if input.is_empty() {
            littlegraph::console::run_repl(&mut graph)?;
        } else {
            execute_cypher_script(&mut graph, "stdin", &input)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn cli_args(args: &[String]) -> Option<PathBuf> {
    match args {
        [_, database] => Some(PathBuf::from(database)),
        _ => None,
    }
}

fn execute_cypher_script(graph: &mut Graph, source: &str, input: &str) -> littlegraph::Result<()> {
    for (index, statement) in split_cypher_statements(input).into_iter().enumerate() {
        graph.query(&statement, Params::new()).map_err(|error| {
            Error::Execution(format!("{source} statement {}: {error}", index + 1))
        })?;
    }
    Ok(())
}

fn split_cypher_statements(input: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut line_comment = false;
    let mut block_comment = false;
    let mut characters = input.chars().peekable();

    while let Some(character) = characters.next() {
        if line_comment {
            current.push(character);
            if character == '\n' {
                line_comment = false;
            }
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
                if !current.trim().is_empty() {
                    statements.push(current.trim().to_owned());
                }
                current.clear();
            }
            _ => current.push(character),
        }
    }
    if !current.trim().is_empty() {
        statements.push(current.trim().to_owned());
    }
    statements
}

#[cfg(test)]
mod tests {
    use littlegraph::{Graph, Neo4jStorage, Params, Value};

    #[test]
    fn resolves_database_directory_argument() {
        let args = super::cli_args(&["littlegraph".to_string(), "/data/graph".to_string()])
            .expect("graph directory argument");

        assert_eq!(args, std::path::PathBuf::from("/data/graph"));
    }

    #[test]
    fn rejects_removed_cypher_options() {
        for flag in ["--cypher", "-c"] {
            assert!(super::cli_args(&[
                "littlegraph".to_string(),
                "/data/graph".to_string(),
                flag.to_string(),
                "-".to_string(),
            ])
            .is_none());
        }
    }

    #[test]
    fn rejects_invalid_arguments() {
        assert!(super::cli_args(&["littlegraph".to_string()]).is_none());
        assert!(super::cli_args(&[
            "littlegraph".to_string(),
            "database-dir".to_string(),
            "extra".to_string(),
        ])
        .is_none());
    }

    #[test]
    fn splits_statements_without_splitting_quoted_semicolons() {
        assert_eq!(
            super::split_cypher_statements(
                "CREATE ({text: 'a;b''c'}); CREATE ({name: `semi;colon`});"
            ),
            ["CREATE ({text: 'a;b''c'})", "CREATE ({name: `semi;colon`})"]
        );
    }

    #[test]
    fn ignores_semicolons_inside_cypher_comments() {
        assert_eq!(
            super::split_cypher_statements(
                "// first; node\nCREATE (a); /* second; node */ CREATE (b);"
            ),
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
}
