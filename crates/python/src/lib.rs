mod database;
mod error;
mod options;
mod result;
mod value;
mod worker;

use pyo3::prelude::*;

use crate::database::{open_database, Database};
use crate::options::Limits;
use crate::result::{Node, Path, QueryResult, Record, Relationship};

#[pymodule(gil_used = true)]
fn _littlegraph(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Database>()?;
    module.add_class::<Limits>()?;
    module.add_class::<QueryResult>()?;
    module.add_class::<Record>()?;
    module.add_class::<Node>()?;
    module.add_class::<Relationship>()?;
    module.add_class::<Path>()?;
    module.add_function(wrap_pyfunction!(open_database, module)?)?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    error::register(module)?;
    Ok(())
}
