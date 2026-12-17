//! `PyO3` bindings. Scenarios, reports and bindings cross the boundary as JSON.

use pyo3::{
    exceptions::PyValueError,
    prelude::*,
    types::{PyBytes, PyModule},
    wrap_pyfunction,
};

use crate::KineticError;

/// The report of a scenario.
#[pyfunction]
fn simulate_action<'py>(py: Python<'py>, scenario: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let report = py.detach(|| {
        let scenario = serde_json::from_slice(scenario)?;
        Ok(serde_json::to_vec(&crate::simulate(&scenario)?)?)
    });
    report.map(|report| PyBytes::new(py, &report)).map_err(invalid)
}

/// Whether a guard allows something, and what went wrong when it could not be evaluated.
#[pyfunction]
fn cel_decide(py: Python<'_>, source: &str, bindings: &[u8]) -> (bool, Option<String>) {
    let verdict = py.detach(|| crate::decide(source, bindings));
    (verdict.allowed, verdict.error)
}

/// The value of an expression.
#[pyfunction]
fn cel_evaluate<'py>(py: Python<'py>, source: &str, bindings: &[u8]) -> PyResult<Bound<'py, PyBytes>> {
    let value = py.detach(|| Ok(serde_json::to_vec(&crate::evaluate(source, bindings)?)?));
    value.map(|value| PyBytes::new(py, &value)).map_err(invalid)
}

/// What an expression reads, as paths from a name down to a field.
#[pyfunction]
fn cel_reads(source: &str) -> PyResult<Vec<Vec<String>>> {
    crate::reads(source).map_err(invalid)
}

/// Adds the bindings to an extension module.
pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(simulate_action, module)?)?;
    module.add_function(wrap_pyfunction!(cel_decide, module)?)?;
    module.add_function(wrap_pyfunction!(cel_evaluate, module)?)?;
    module.add_function(wrap_pyfunction!(cel_reads, module)?)
}

#[allow(clippy::needless_pass_by_value)]
fn invalid(error: KineticError) -> PyErr {
    PyValueError::new_err(error.to_string())
}
