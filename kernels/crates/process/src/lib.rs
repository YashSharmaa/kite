//! Reads and writes the OCEL 2.0 exchange formats.

use process_mining::{Exportable, Importable, OCEL, core::event_data::object_centric::io::OCELIOError as OcelError};

/// Rewrites an object-centric event log from one format to another: `json`, `sqlite`, `xml`, `ocel.csv`, or the
/// text formats with `.gz`.
pub fn convert_ocel(data: &[u8], from: &str, to: &str) -> Result<Vec<u8>, OcelError> {
    OCEL::import_from_bytes(data, from)?.export_to_bytes(to)
}

#[cfg(feature = "python")]
mod python {
    use pyo3::{exceptions::PyValueError, prelude::*, types::PyBytes};

    /// Rewrites an OCEL 2.0 log from one format to another: "json", "sqlite", "xml" or "ocel.csv".
    #[pyfunction]
    fn convert_ocel<'py>(
        py: Python<'py>,
        data: &[u8],
        from_format: &str,
        to_format: &str,
    ) -> PyResult<Bound<'py, PyBytes>> {
        py.detach(|| super::convert_ocel(data, from_format, to_format))
            .map(|log| PyBytes::new(py, &log))
            .map_err(|error| PyValueError::new_err(error.to_string()))
    }

    /// Adds the bindings to an extension module.
    pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
        module.add_function(wrap_pyfunction!(convert_ocel, module)?)
    }
}

#[cfg(feature = "python")]
pub use python::register;
