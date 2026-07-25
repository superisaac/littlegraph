use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use littlegraph::Graph;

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
    let Some(paths) = graph_paths_from_args(&args) else {
        eprintln!("usage: littlegraph <graph-dir>");
        return Ok(ExitCode::FAILURE);
    };

    let mut graph = Graph::load(&paths.nodes_path, &paths.relationships_path)?;
    littlegraph::console::run_repl(&mut graph)?;
    Ok(ExitCode::SUCCESS)
}

struct GraphPaths {
    nodes_path: PathBuf,
    relationships_path: PathBuf,
}

fn graph_paths_from_args(args: &[String]) -> Option<GraphPaths> {
    if args.len() != 2 {
        return None;
    }

    let graph_dir = PathBuf::from(&args[1]);
    Some(GraphPaths {
        nodes_path: graph_dir.join("nodes.jsonl"),
        relationships_path: graph_dir.join("relationships.jsonl"),
    })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    #[test]
    fn resolves_fixed_jsonl_filenames_from_graph_directory() {
        let paths =
            super::graph_paths_from_args(&["littlegraph".to_string(), "/data/graph".to_string()])
                .expect("graph directory argument");

        assert_eq!(paths.nodes_path, PathBuf::from("/data/graph/nodes.jsonl"));
        assert_eq!(
            paths.relationships_path,
            PathBuf::from("/data/graph/relationships.jsonl")
        );
    }

    #[test]
    fn rejects_argument_counts_other_than_one_graph_directory() {
        assert!(super::graph_paths_from_args(&["littlegraph".to_string()]).is_none());
        assert!(super::graph_paths_from_args(&[
            "littlegraph".to_string(),
            "nodes.jsonl".to_string(),
            "relationships.jsonl".to_string(),
        ])
        .is_none());
    }
}
